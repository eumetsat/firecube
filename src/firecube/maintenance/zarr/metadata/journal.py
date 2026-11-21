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

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Final

from firecube.core.zarr.metadata_documents import MetadataDocument
from firecube.maintenance.zarr._journal import (  # noqa: F401  (re-exported to the metadata modules)
    _DIGEST_PREFIX,
    JOURNAL_SCHEMA_VERSION,
    JournaledRun,
    _blob_id,
    _journal_content,
    _unreleased,
)
from firecube.maintenance.zarr._journal import _history as _journal_history
from firecube.maintenance.zarr._journal import _Journal as _PlanJournal
from firecube.maintenance.zarr.metadata.errors import MigrationRefusedError
from firecube.maintenance.zarr.metadata.revision_history import KeyDigest, undone_revisions
from firecube.maintenance.zarr.metadata.types import PlannedDocument, ZarrMetadataRevisionRun

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.product.open import Product


_RUN_PREFIX: Final = "zarr-metadata-revision-"


@dataclass(frozen=True)
class _JournalEntry:
    path: str
    before: str | None
    after: str
    image: bool


@dataclass(frozen=True, kw_only=True)
class _Journal(_PlanJournal):
    """The journal of one metadata revision run: the step, its plan and the documents."""

    plan_kind: ClassVar[str] = "metadata"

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
    overrides: tuple[dict[str, str], ...]
    entries: tuple[_JournalEntry, ...]

    def body(self) -> dict[str, Any]:
        """Return the fields of the plan that the shared envelope does not hold."""
        return {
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
    """Parse journaled `changed_keys`; refuse anything but `{"node_path", "key", "digest"}` strings.

    Raises:
        ValueError: An item holds no digest, so an unreleased version of Firecube wrote it.
        TypeError: A part is not a string.
    """
    keys: list[KeyDigest] = []
    for item in items:
        if isinstance(item, dict) and "digest" not in item:
            raise _unreleased("digest")
        keys.append((item["node_path"], item["key"], item["digest"]))
    if not all(isinstance(part, str) for key in keys for part in key):
        raise TypeError("changed_keys holds a node path, key or digest that is not a string")
    return tuple(keys)


def _journal_from_bytes(run_id: str, data: bytes) -> _Journal:
    try:
        content = _journal_content(run_id, data, plan_kind=_Journal.plan_kind)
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


def _history(manager: ChunkManager, product: str) -> list[tuple[JournaledRun, _Journal]]:
    """Read every migration run that has a journal, oldest first; refuse an unreadable one.

    A journaled run whose run record is damaged is unreadable. A journal whose start was
    never recorded is dated by its before snapshot.
    """

    def taken_at(journal: _Journal) -> float:
        return manager.read_snapshot(product, journal.before_snapshot).record.taken_at

    return _journal_history(
        manager,
        product,
        prefix=_RUN_PREFIX,
        parse=_journal_from_bytes,
        refuse=MigrationRefusedError,
        unrecorded_at=taken_at,
    )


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
            record cannot be read. A damaged run record cannot be read.
    """
    history = _history(product.manager, product.label)
    undone = undone_revisions(product.manager, product.label, history) if mark_undone else {}
    return tuple(
        ZarrMetadataRevisionRun(
            run_id=run.run_id,
            status=run.state.value,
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
        if run.state is not None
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


def _journal_blobs(planned: Sequence[PlannedDocument]) -> list[tuple[str, str, bytes]]:
    """Return `(path, after digest, bytes)` of each planned document that changes."""
    blobs: list[tuple[str, str, bytes]] = []
    for item in planned:
        if item.before == item.after:
            continue
        assert item.data is not None
        blobs.append((item.path, item.after, item.data))
    return blobs
