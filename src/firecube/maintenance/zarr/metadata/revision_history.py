# Copyright 2025-2026 EUMETSAT
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Decide which Zarr metadata revisions a snapshot restore undid, and what an interrupted restore left.

A revision run records a digest of the value it wrote for each key. A restore journals the
keys it rewrites to a different value, with the digest it writes, before its first write.
Only completed runs decide the undone state. The latest write per key decides, in wall-clock
order of run start.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Final

import numpy as np

from firecube.core.controlplane._run_state import RunState
from firecube.core.zarr.migration import AttributePatch
from firecube.maintenance.zarr._journal import (
    JOURNAL_SCHEMA_VERSION,
    _journal_content,
    journaled_runs,
)
from firecube.maintenance.zarr.metadata.errors import MigrationRefusedError

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.maintenance.zarr._journal import JournaledRun
    from firecube.maintenance.zarr.metadata.journal import _Journal


RESTORE_RUN_PREFIX: Final = "snapshot-restore-"

# The digest of a key a write removed. It is no sha256 text, so no value shares it.
REMOVED_DIGEST: Final = "removed"

KeyDigest = tuple[str, str, str]
"""A `(node path, key, digest)` triple: the digest of the value a run wrote for the key."""


def _plain(value: Any) -> Any:
    if isinstance(value, np.generic | np.ndarray):
        return value.tolist()
    raise TypeError(f"{type(value).__name__} is not JSON serialisable")


def value_digest(value: Any) -> str:
    """Return the digest of the canonical JSON of an attribute value.

    Keys are sorted and separators fixed, so an object in another key order has the same
    digest. A NaN equals a NaN. A bool differs from an int. A numpy value counts as its
    plain Python value.
    """
    plain = json.loads(json.dumps(value, default=_plain, allow_nan=True))
    text = json.dumps(plain, sort_keys=True, separators=(",", ":"), allow_nan=True)
    return f"sha256:{hashlib.sha256(text.encode()).hexdigest()}"


def written_digests(patches: Sequence[AttributePatch]) -> dict[tuple[str, str], str]:
    """Return the digest each `(node path, key)` of the patches ends with; a removal is `REMOVED_DIGEST`."""
    digests: dict[tuple[str, str], str] = {}
    for patch in patches:
        for key, value in patch.set.items():
            digests[(patch.node_path, key)] = value_digest(value)
        for key in patch.remove:
            digests[(patch.node_path, key)] = REMOVED_DIGEST
    return digests


def restore_journal(rewritten: Sequence[KeyDigest]) -> dict[str, Any]:
    """Return the journal payload of a snapshot restore: the schema version and the keys it rewrites.

    The payload names no plan kind and no run id; the journal's path names the run.
    """
    from firecube.maintenance.zarr.metadata.journal import _changed_keys_payload

    return {
        "schema_version": JOURNAL_SCHEMA_VERSION,
        "rewritten_keys": _changed_keys_payload(rewritten),
    }


def _restore_digests(run_id: str, data: bytes) -> dict[tuple[str, str], str]:
    """Parse the journal of a restore run into (node path, key) to digest.

    Raises:
        MigrationRefusedError: The journal cannot be read; one without a schema version
            gets the unreleased-version text. The refusal names the run.
    """
    from firecube.maintenance.zarr.metadata.journal import _changed_keys_from

    try:
        content = _journal_content(run_id, data)
        items = content["rewritten_keys"]
        if not isinstance(items, list):
            raise TypeError("rewritten_keys is not a list")
        return {(node_path, key): digest for node_path, key, digest in _changed_keys_from(items)}
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise MigrationRefusedError(
            f"the journal of restore run {run_id} cannot be read: {exc}"
        ) from exc


def _journaled_restores(manager: ChunkManager, product: str) -> list[JournaledRun]:
    """Return every restore run that holds a journal and whose start was recorded, by run id.

    A journaled restore run whose record cannot be read, or is damaged, is refused, never dropped.
    """
    journaled = manager.list_run_journals(product, prefix=RESTORE_RUN_PREFIX)
    if not journaled:
        return []
    runs, unreadable = manager.scan_runs(product=product)
    journaled_ids = set(journaled)
    recorded, damaged = journaled_runs(runs, journaled_ids)
    broken = sorted([item for item in unreadable if item[0] in journaled_ids] + damaged)
    if broken:
        run_id, why = broken[0]
        raise MigrationRefusedError(f"the record of restore run {run_id} cannot be read: {why}")
    return [recorded[run_id] for run_id in journaled if run_id in recorded]


def _completed_restores(
    manager: ChunkManager, product: str
) -> list[tuple[tuple[float, str], dict[tuple[str, str], str]]]:
    """Read the journal of every completed snapshot restore, with the run's order key.

    A journal counts only when the run's recorded state is complete.
    """
    restores = []
    for run in _journaled_restores(manager, product):
        if run.state is not RunState.COMPLETE:
            continue
        data = manager.read_run_journal(product, run.run_id)
        if data is not None:
            restores.append(((run.started_at, run.run_id), _restore_digests(run.run_id, data)))
    return restores


def interrupted_restore_writes(manager: ChunkManager, product: str) -> dict[tuple[str, str], str]:
    """Return (node path, key) to the digest an interrupted restore journaled and none recorded since.

    An interrupted restore failed or was abandoned, so it may have written its keys
    without recording them. A key counts when no completed restore that started later
    journaled it. Reads restore journals only, never a revision journal.

    Raises:
        MigrationRefusedError: A journaled restore run's record or journal cannot be read.
    """
    interrupted = {RunState.FAILED, RunState.ABANDONED}
    latest: dict[tuple[str, str], tuple[tuple[float, str], str, bool]] = {}
    for run in _journaled_restores(manager, product):
        if run.state is not RunState.COMPLETE and run.state not in interrupted:
            continue
        data = manager.read_run_journal(product, run.run_id)
        if data is None:
            continue
        order = (run.started_at, run.run_id)
        for key, digest in _restore_digests(run.run_id, data).items():
            if key not in latest or latest[key][0] < order:
                latest[key] = (order, digest, run.state in interrupted)
    return {key: digest for key, (_order, digest, open_) in latest.items() if open_}


def undone_revisions(
    manager: ChunkManager, product: str, history: Sequence[tuple[JournaledRun, _Journal]]
) -> dict[str, tuple[tuple[str, str], ...]]:
    """Return run id to the sorted keys a restore rewrote, for each completed revision run it undid.

    The latest write of a key decides, ordered by run start. A run is undone when, for any
    of its keys, the latest write is a restore with another digest than the run wrote. A
    restore that writes the run's digest back leaves the run applied. Only completed runs
    count as writes.

    Raises:
        MigrationRefusedError: A completed restore's journal or a journaled restore run's record cannot be read.
    """
    restores = _completed_restores(manager, product)
    if not restores:
        return {}
    latest: dict[tuple[str, str], tuple[tuple[float, str], str, bool]] = {}

    def write(order: tuple[float, str], key: tuple[str, str], digest: str, restore: bool) -> None:
        if key not in latest or latest[key][0] < order:
            latest[key] = (order, digest, restore)

    completed = [(run, journal) for run, journal in history if run.state is RunState.COMPLETE]
    for run, journal in completed:
        for node_path, key, digest in journal.changed_keys:
            write((run.started_at, run.run_id), (node_path, key), digest, False)
    for order, digests in restores:
        for key, digest in digests.items():
            write(order, key, digest, True)
    undone: dict[str, tuple[tuple[str, str], ...]] = {}
    for run, journal in completed:
        rewritten = tuple(
            (node_path, key)
            for node_path, key, digest in journal.changed_keys
            if latest[(node_path, key)][2] and latest[(node_path, key)][1] != digest
        )
        if rewritten:
            undone[run.run_id] = rewritten
    return undone
