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
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Final

import numpy as np

from firecube.core.controlplane._run_state import RunState
from firecube.core.errors import Message
from firecube.core.zarr.migration import AttributePatch
from firecube.maintenance.zarr._journal import JOURNAL_SCHEMA_VERSION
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


def _asked[T](product: str, ask: Callable[[], T]) -> T:
    """Return the answer of a journal question of the control plane; refuse what it cannot read.

    Raises:
        MigrationRefusedError: A journaled run's record, or a journal the question reads,
            cannot be read. The refusal names the run.
    """
    from firecube.core.controlplane.manager import (
        JournaledRunsUnreadableError,
        RunJournalUnreadableError,
    )

    try:
        return ask()
    except JournaledRunsUnreadableError as exc:
        run_id, why = exc.runs[0]
        if run_id.startswith(RESTORE_RUN_PREFIX):
            raise MigrationRefusedError(
                f"the record of restore run {run_id} cannot be read: {why}"
            ) from None
        # A revision run: the text the revision history refuses it with.
        raise MigrationRefusedError(
            Message(
                "Journaled runs of product {product} cannot be read: {runs}",
                product=product,
                runs=", ".join(f"{item} ({reason})" for item, reason in exc.runs),
            )
        ) from None
    except RunJournalUnreadableError as exc:
        raise MigrationRefusedError(exc.args[0]) from exc.__cause__


def interrupted_restore_writes(manager: ChunkManager, product: str) -> dict[tuple[str, str], str]:
    """Return (node path, key) to the digest an interrupted restore journaled and none recorded since.

    An interrupted restore failed or was abandoned, so it may have written its keys
    without recording them. A key counts when no completed restore that started later
    journaled it. Reads restore journals only, never a revision journal.

    Raises:
        MigrationRefusedError: A journaled restore run's record or journal cannot be read.
    """
    return _asked(product, lambda: manager.interrupted_restore_writes(product=product))


def undone_revisions(
    manager: ChunkManager, product: str, history: Sequence[tuple[JournaledRun, _Journal]]
) -> dict[str, tuple[tuple[str, str], ...]]:
    """Return run id to the sorted keys a restore rewrote, for each completed revision run it undid.

    The latest write of a key decides, ordered by run start. A run is undone when, for any
    of its keys, the latest write is a restore with another digest than the run wrote. A
    restore that writes the run's digest back leaves the run applied. Only completed runs
    count as writes. Without a restore journal, no run is read.

    Raises:
        MigrationRefusedError: A completed restore's journal or a journaled restore run's record cannot be read.
    """
    if not manager._list_run_journals(product, prefix=RESTORE_RUN_PREFIX):
        return {}
    completed = [(run, journal) for run, journal in history if run.state is RunState.COMPLETE]
    keys = {
        (node_path, key)
        for _run, journal in completed
        for node_path, key, _ in journal.changed_keys
    }
    latest = _asked(product, lambda: manager.latest_key_writes(product=product, keys=keys))
    undone: dict[str, tuple[tuple[str, str], ...]] = {}
    for run, journal in completed:
        rewritten = tuple(
            (node_path, key)
            for node_path, key, digest in journal.changed_keys
            if (write := latest.get((node_path, key))) is not None
            and write.restore
            and write.digest != digest
        )
        if rewritten:
            undone[run.run_id] = rewritten
    return undone
