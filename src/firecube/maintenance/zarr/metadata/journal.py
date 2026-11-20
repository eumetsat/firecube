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

"""Read, write and list the journals of Zarr metadata revision runs, with the snapshots
and blobs they name.
"""

from __future__ import annotations

import json
import posixpath
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    RUN_JOURNAL_FILENAME,
    RUNS_DIRNAME,
    canonical_json_bytes,
)
from firecube.core.zarr.metadata_documents import MetadataDocument
from firecube.maintenance.zarr.metadata.errors import MigrationRefusedError
from firecube.maintenance.zarr.metadata.revision_history import KeyDigest, undone_revisions
from firecube.maintenance.zarr.metadata.types import PlannedDocument, ZarrMetadataRevisionRun

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.product.open import Product


JOURNAL_SCHEMA_VERSION: Final = "v1"


_RUN_PREFIX: Final = "zarr-metadata-revision-"


_DIGEST_PREFIX: Final = "sha256:"


_JOURNALED: Final = "journaled"

_ORPHANED: Final = "orphaned"


@dataclass(frozen=True)
class _JournalEntry:
    path: str
    before: str | None
    after: str
    image: bool


@dataclass(frozen=True)
class _Journal:
    run_id: str
    step_id: str
    distribution: str
    version: str
    # None marks a legacy journal, written before runs recorded their options.
    options_digest: str | None
    outcome: str
    before_snapshot: str
    ad_hoc: bool
    note: str | None
    # Sorted (node path, key, value digest) triples the plan sets or removes; the engine's
    # stamps are not listed.
    changed_keys: tuple[KeyDigest, ...]
    resumed_from: str | None
    overrides: tuple[dict[str, str], ...]
    entries: tuple[_JournalEntry, ...]

    def payload(self) -> dict[str, Any]:
        return {
            "schema_version": JOURNAL_SCHEMA_VERSION,
            "plan_kind": "metadata",
            "run_id": self.run_id,
            "step": {
                "id": self.step_id,
                "distribution": self.distribution,
                "version": self.version,
                "options_digest": self.options_digest,
            },
            "outcome": self.outcome,
            "before_snapshot": self.before_snapshot,
            "ad_hoc": self.ad_hoc,
            "note": self.note,
            "changed_keys": _changed_keys_payload(self.changed_keys),
            "resumed_from": self.resumed_from,
            "overrides": list(self.overrides),
            "documents": [
                {"path": e.path, "before": e.before, "after": e.after, "image": e.image}
                for e in self.entries
            ],
        }

    def record(self) -> dict[str, Any]:
        """Return the record a run of this journal adds to its scope meta.

        The keys are `step_id` (the metadata revision id), `distribution`, `version`,
        `ad_hoc` (a bool), `note` (a string or `None`) and `changed_keys`: one
        `{"node_path", "key", "digest"}` object for each attribute the plan sets or
        removes, sorted, adopted runs included. The digest is that of the canonical JSON of
        the written value, or `"removed"`. The engine's own stamps are not listed.
        """
        return {
            "step_id": self.step_id,
            "distribution": self.distribution,
            "version": self.version,
            "ad_hoc": self.ad_hoc,
            "note": self.note,
            "changed_keys": _changed_keys_payload(self.changed_keys),
        }


def _changed_keys_payload(keys: Sequence[KeyDigest]) -> list[dict[str, str]]:
    return [
        {"node_path": node_path, "key": key, "digest": digest} for node_path, key, digest in keys
    ]


def _changed_keys_from(items: Any) -> tuple[KeyDigest, ...]:
    """Parse journaled `changed_keys`; refuse anything but `{"node_path", "key", "digest"}` strings."""
    keys = tuple((item["node_path"], item["key"], item["digest"]) for item in items)
    if not all(isinstance(part, str) for key in keys for part in key):
        raise TypeError("changed_keys holds a node path, key or digest that is not a string")
    return keys


def _journal_from_bytes(run_id: str, data: bytes) -> _Journal:
    try:
        content = json.loads(data)
        if content.get("schema_version") != JOURNAL_SCHEMA_VERSION or content["run_id"] != run_id:
            raise ValueError("schema version or run id does not match")
        step = content["step"]
        digest = step.get("options_digest")
        ad_hoc, note = content["ad_hoc"], content["note"]
        if not isinstance(ad_hoc, bool) or not isinstance(note, str | None):
            raise TypeError("ad_hoc is not a bool, or note is not a string or null")
        return _Journal(
            run_id=run_id,
            step_id=str(step["id"]),
            distribution=str(step["distribution"]),
            version=str(step["version"]),
            options_digest=None if digest is None else str(digest),
            outcome=str(content["outcome"]),
            before_snapshot=str(content["before_snapshot"]),
            ad_hoc=ad_hoc,
            note=note,
            changed_keys=_changed_keys_from(content["changed_keys"]),
            resumed_from=content["resumed_from"],
            overrides=tuple(dict(item) for item in content["overrides"]),
            entries=tuple(
                _JournalEntry(
                    path=str(item["path"]),
                    before=item["before"],
                    after=str(item["after"]),
                    image=bool(item["image"]),
                )
                for item in content["documents"]
            ),
        )
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise MigrationRefusedError(f"the journal of run {run_id} cannot be read: {exc}") from exc


def _blob_id(digest: str) -> str:
    return digest.removeprefix(_DIGEST_PREFIX)


@dataclass(frozen=True)
class _JournaledRun:
    """A run whose journal exists and whose start was never recorded, so it wrote nothing."""

    run_id: str
    started_at: float
    status: str = _JOURNALED
    is_terminal: bool = False


def _history(manager: ChunkManager, product: str) -> list[tuple[Any, _Journal]]:
    """Read every migration run that has a journal, oldest first; refuse an unreadable one.

    A journal whose start was never recorded is dated by its before snapshot.
    """
    runs, unreadable = manager.scan_runs(product=product)
    journaled = manager.list_run_journals(product, prefix=_RUN_PREFIX)
    broken = [run_id for run_id, _error in unreadable if run_id.startswith(_RUN_PREFIX)]
    journaled_ids = set(journaled)
    broken += [
        run.run_id for run in runs if run.status == _ORPHANED and run.run_id in journaled_ids
    ]
    if broken:
        raise MigrationRefusedError(
            f"migration runs of product {product} cannot be read: {', '.join(sorted(broken))}"
        )
    recorded = {run.run_id: run for run in runs}
    history: list[tuple[Any, _Journal]] = []
    for run_id in journaled:
        data = manager.read_run_journal(product, run_id)
        if data is None:
            continue
        journal = _journal_from_bytes(run_id, data)
        run = recorded.get(run_id)
        if run is None:
            taken = manager.read_snapshot(product, journal.before_snapshot).record.taken_at
            run = _JournaledRun(run_id=run_id, started_at=taken)
        history.append((run, journal))
    return sorted(history, key=lambda item: (item[0].started_at, item[0].run_id))


def list_applied_zarr_metadata_revisions(
    product: Product, *, mark_undone: bool = False
) -> tuple[ZarrMetadataRevisionRun, ...]:
    """Return every recorded Zarr metadata revision run of the product, oldest first.

    A run is listed when it has a journal and a recorded start, whatever its status;
    `status` tells a completed run from a started, failed or abandoned one. Each row
    carries the record the run's journal holds and its scope meta repeats.

    Args:
        product: The open product, from `open_product`.
        mark_undone: Replay the completed snapshot restores and mark each completed run
            whose keys a restore rewrote to other values. Off, no restore is read.

    Raises:
        MigrationRefusedError: A metadata revision run, its journal or a snapshot restore
            record cannot be read.
    """
    history = _history(product.manager, product.label)
    undone = undone_revisions(product.manager, product.label, history) if mark_undone else {}
    return tuple(
        ZarrMetadataRevisionRun(
            run_id=run.run_id,
            status=run.status,
            step_id=journal.step_id,
            distribution=journal.distribution,
            version=journal.version,
            outcome=journal.outcome,
            started_at=run.started_at,
            ad_hoc=journal.ad_hoc,
            note=journal.note,
            changed_keys=tuple(
                (node_path, key) for node_path, key, _digest in journal.changed_keys
            ),
            undone=run.run_id in undone,
            rewritten_keys=undone.get(run.run_id, ()),
        )
        for run, journal in history
        if not isinstance(run, _JournaledRun)
    )


def _snapshot_documents(
    manager: ChunkManager, product: str, snapshot_id: str
) -> list[MetadataDocument]:
    snapshot = manager.read_snapshot(product, snapshot_id)
    return [
        MetadataDocument(
            path=entry.path,
            kind=entry.kind,
            raw=manager.read_metadata_blob(product, _blob_id(entry.digest)),
            digest=entry.digest,
        )
        for entry in snapshot.documents
    ]


def _journal_path(run_id: str) -> str:
    return posixpath.join(CONTROL_DIRNAME, RUNS_DIRNAME, run_id, RUN_JOURNAL_FILENAME)


def _journal_entries(
    journal: _Journal, manager: ChunkManager, product: str, *, with_data: bool = True
) -> list[PlannedDocument]:
    """Load the journaled after bytes from their blobs, each checked against its digest."""
    return [
        PlannedDocument(
            path=entry.path,
            before=entry.before,
            after=entry.after,
            data=None
            if entry.before == entry.after or not with_data
            else manager.read_metadata_blob(product, _blob_id(entry.after)),
            image=entry.image,
        )
        for entry in journal.entries
    ]


def _baseline(manager: ChunkManager, product: str, journal: _Journal) -> dict[str, str]:
    """Return path to digest of every document the journal's before snapshot captured."""
    snapshot = manager.read_snapshot(product, journal.before_snapshot)
    return {entry.path: entry.digest for entry in snapshot.documents}


def _write_journal(
    manager: ChunkManager, product: str, journal: _Journal, planned: Sequence[PlannedDocument]
) -> None:
    """Store every after document as a blob, read each back, then create the journal."""
    for item in planned:
        if item.before == item.after:
            continue
        assert item.data is not None
        blob_id = manager.write_metadata_blob(product, item.data)
        if f"{_DIGEST_PREFIX}{blob_id}" != item.after:
            raise MigrationRefusedError(f"the blob of {item.path} does not match its digest")
        # An existing blob is trusted on create; reading it back checks its bytes.
        manager.read_metadata_blob(product, blob_id)
    manager.write_run_journal(product, journal.run_id, canonical_json_bytes(journal.payload()))
