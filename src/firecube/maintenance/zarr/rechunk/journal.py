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

"""Write and read rechunk journals and completeness records; decide the target's state."""

from __future__ import annotations

import json
import posixpath
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Final, Literal

from firecube.core.controlplane._run_state import RunState
from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    RUN_JOURNAL_FILENAME,
    RUNS_DIRNAME,
    canonical_json_bytes,
)
from firecube.core.errors import ControlPlaneCorruptionError, ManifestError, Message, Param
from firecube.core.storage.uri import StorageUri
from firecube.maintenance.zarr._journal import JournaledRun, journaled_runs
from firecube.maintenance.zarr.rechunk.errors import RechunkRefusedError
from firecube.maintenance.zarr.rechunk.places import _refuse_scratch
from firecube.maintenance.zarr.rechunk.plan import _Document
from firecube.maintenance.zarr.rechunk.source import (
    _V2_ARRAY,
    _V2_GROUP,
    _is_control,
    _zarr_documents,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.product.open import Product
    from firecube.maintenance.zarr.rechunk.guarantee import _Guarantee
    from firecube.maintenance.zarr.rechunk.plan import _Planned

__all__ = [
    "COMPLETENESS_PREFIX",
    "RECHUNK_RUN_PREFIX",
]

RECHUNK_RUN_PREFIX: Final = "rechunk-"
"""The prefix of every rechunk run id; metadata revision runs and release bindings use others."""

COMPLETENESS_PREFIX: Final = "rechunked-"
"""The prefix of the journal slot that holds a target's completeness record."""

JOURNAL_SCHEMA_VERSION: Final = "v1"
_PLAN_KIND: Final = "zarr-rechunk"
_COMPLETE_KIND: Final = "zarr-rechunk-complete"
_AFTER_TRIGGER: Final = "rechunk-after"
_DIGEST_PREFIX: Final = "sha256:"


def _pin_text(release: str, snapshot: str) -> str:
    """Name what pins a source: its pinned release, else its inventoried snapshot.

    An empty *release* means the source is pinned by a snapshot.
    """
    return f"release {release!r}" if release else f"snapshot {snapshot}"


def _read_completeness(manager: ChunkManager, label: str, record_id: str) -> dict[str, Any] | None:
    """Return completeness record *record_id* when it is whole and matches its run's journal.

    Every field must hold what the run that wrote it journaled: schema version, kind,
    record and run ids, layout digest, source, and the digest of each planned document.
    A v2 export's record holds ``zarr_format`` 2; a v3 copy's holds none, or 3.
    The after snapshot must exist and name the run and the after-snapshot trigger.
    """
    data = manager.read_run_journal(label, record_id)
    try:
        content = json.loads(data) if data is not None else None
    except ValueError:
        return None
    if not isinstance(content, dict):
        return None
    run_id = content.get("run_id")
    after = content.get("after_snapshot")
    if (
        content.get("schema_version") != JOURNAL_SCHEMA_VERSION
        or content.get("kind") != _COMPLETE_KIND
        or content.get("record_id") != record_id
        or not isinstance(run_id, str)
        or not run_id.startswith(RECHUNK_RUN_PREFIX)
        or _completeness_id(run_id) != record_id
        or not isinstance(after, str)
        or not after
    ):
        return None
    journal_data = manager.read_run_journal(label, run_id)
    if journal_data is None:
        return None
    try:
        journal = _journal_from_bytes(run_id, journal_data)
    except RechunkRefusedError:
        return None
    source = {
        "uri": journal.source_uri,
        "label": journal.source_label,
        "release": journal.release,
        "snapshot": journal.snapshot,
        "guarantee": journal.guarantee,
    }
    documents = {item.path: item.digest for item in journal.documents}
    if (
        content.get("layout_digest") != journal.layout_digest
        or content.get("source") != source
        or content.get("documents") != documents
        or content.get("zarr_format", 3) != _journal_format(journal)
    ):
        return None
    try:
        snapshot = manager.read_snapshot(label, after).record
    except (ManifestError, ControlPlaneCorruptionError):
        return None
    if (snapshot.snapshot_id, snapshot.run_id, snapshot.trigger) != (after, run_id, _AFTER_TRIGGER):
        return None
    return content


@dataclass(frozen=True)
class _Journal:
    run_id: str
    resumed_from: str | None
    source_uri: str
    source_label: str
    source_format: int
    release: str
    snapshot: str
    guarantee: str
    inventory: str
    target_uri: str
    target_label: str
    layout: Mapping[str, Any]
    layout_digest: str
    plan: Mapping[str, Any]
    workers: int
    memory_budget: int
    scratch_uri: str
    documents: tuple[_Document, ...]

    def payload(self) -> dict[str, Any]:
        return {
            "schema_version": JOURNAL_SCHEMA_VERSION,
            "plan_kind": _PLAN_KIND,
            "run_id": self.run_id,
            "resumed_from": self.resumed_from,
            "source": {
                "uri": self.source_uri,
                "label": self.source_label,
                "zarr_format": self.source_format,
                "release": self.release,
                "snapshot": self.snapshot,
                "guarantee": self.guarantee,
                "inventory": self.inventory,
            },
            "target": {"uri": self.target_uri, "label": self.target_label},
            "layout_digest": self.layout_digest,
            "layout": dict(self.layout),
            "assignment": {"rule": "unit k of an array is written by worker k mod workers"},
            "workers": self.workers,
            "memory_budget": self.memory_budget,
            "plan": dict(self.plan),
            "scratch": self.scratch_uri,
            "documents": [{"path": item.path, "digest": item.digest} for item in self.documents],
        }

    def identity(self) -> tuple[Any, ...]:
        return (
            self.source_uri,
            self.source_label,
            self.release,
            self.snapshot,
            self.layout_digest,
            self.target_label,
        )


def _journal_from_bytes(run_id: str, data: bytes) -> _Journal:
    try:
        content = json.loads(data)
        if (
            content.get("schema_version") != JOURNAL_SCHEMA_VERSION
            or content.get("plan_kind") != _PLAN_KIND
            or content["run_id"] != run_id
        ):
            raise ValueError("schema version, plan kind or run id does not match")
        source, target = content["source"], content["target"]
        return _Journal(
            run_id=run_id,
            resumed_from=content["resumed_from"],
            source_uri=str(source["uri"]),
            source_label=str(source["label"]),
            source_format=int(source["zarr_format"]),
            release=str(source["release"]),
            snapshot=str(source["snapshot"]),
            guarantee=str(source["guarantee"]),
            inventory=str(source["inventory"]),
            target_uri=str(target["uri"]),
            target_label=str(target["label"]),
            layout=content["layout"],
            layout_digest=str(content["layout_digest"]),
            plan=content["plan"],
            workers=int(content["workers"]),
            memory_budget=int(content["memory_budget"]),
            scratch_uri=str(content["scratch"]),
            documents=tuple(
                _Document(path=str(item["path"]), digest=str(item["digest"]))
                for item in content["documents"]
            ),
        )
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise RechunkRefusedError(
            Message(
                "The journal of rechunk run {run_id} cannot be read: {error}",
                run_id=run_id,
                error=str(exc),
            )
        ) from exc


def _journal_path(run_id: str) -> str:
    return posixpath.join(CONTROL_DIRNAME, RUNS_DIRNAME, run_id, RUN_JOURNAL_FILENAME)


def _completeness_id(run_id: str) -> str:
    return f"{COMPLETENESS_PREFIX}{run_id.removeprefix(RECHUNK_RUN_PREFIX)}"


def _journal_format(journal: _Journal) -> int:
    """Return the target format the journal planned: 2 when it plans a v2 node document."""
    v2 = any(posixpath.basename(item.path) in (_V2_GROUP, _V2_ARRAY) for item in journal.documents)
    return 2 if v2 else 3


def _history(manager: ChunkManager, label: str) -> list[tuple[JournaledRun, _Journal]]:
    """Read every journaled rechunk run of the target, oldest first; refuse an unreadable one.

    A journaled run whose run record is damaged is unreadable.
    """
    runs, unreadable = manager.scan_runs(product=label)
    journaled = manager.list_run_journals(label, prefix=RECHUNK_RUN_PREFIX)
    recorded, damaged = journaled_runs(runs, set(journaled))
    broken = [item for item in unreadable if item[0].startswith(RECHUNK_RUN_PREFIX)] + damaged
    if broken:
        raise RechunkRefusedError(
            Message(
                "Rechunk runs of product {product} cannot be read: {runs}",
                product=label,
                runs=", ".join(f"{run_id} ({why})" for run_id, why in sorted(broken)),
            )
        )
    history: list[tuple[JournaledRun, _Journal]] = []
    for order, run_id in enumerate(journaled):
        data = manager.read_run_journal(label, run_id)
        if data is None:
            continue
        journal = _journal_from_bytes(run_id, data)
        run = recorded.get(run_id) or JournaledRun(
            run_id=run_id, started_at=float(order), state=None
        )
        history.append((run, journal))
    return sorted(history, key=lambda item: (_chain_depth(item[1], history), item[0].run_id))


def _chain_depth(journal: _Journal, history: Sequence[tuple[JournaledRun, _Journal]]) -> int:
    """Count the runs a journal carries on, so a resumed journal sorts after its origin."""
    by_id = {item.run_id: item for _, item in history}
    depth, current, seen = 0, journal, set()
    while current.resumed_from is not None and current.resumed_from in by_id:
        if current.run_id in seen:
            break
        seen.add(current.run_id)
        current = by_id[current.resumed_from]
        depth += 1
    return depth


def _write_journal(manager: ChunkManager, label: str, journal: _Journal) -> None:
    """Store every planned document as a blob, read each back, then create the journal."""
    for item in journal.documents:
        assert item.data is not None
        blob_id = manager.write_metadata_blob(label, item.data)
        if f"{_DIGEST_PREFIX}{blob_id}" != item.digest:
            raise RechunkRefusedError(
                Message("The blob of {document} does not match its digest.", document=item.path)
            )
        manager.read_metadata_blob(label, blob_id)
    manager.write_run_journal(label, journal.run_id, canonical_json_bytes(journal.payload()))


def _with_data(manager: ChunkManager, label: str, journal: _Journal) -> _Journal:
    documents = tuple(
        replace(
            item,
            data=manager.read_metadata_blob(label, item.digest.removeprefix(_DIGEST_PREFIX)),
        )
        for item in journal.documents
    )
    return replace(journal, documents=documents)


@dataclass(frozen=True)
class _TargetState:
    kind: Literal["fresh", "resume", "complete"]
    pending: tuple[JournaledRun, _Journal] | None = None

    def describe(self) -> str:
        if self.kind == "fresh":
            return "would create the output"
        assert self.pending is not None
        if self.kind == "complete":
            return f"the output already holds this copy, from run {self.pending[1].run_id}"
        return f"would resume rechunk run {self.pending[1].run_id}"


def _recorded_pin(target: Product, source: Product, planned: _Planned) -> tuple[str, str] | None:
    """Return the release and snapshot the output's latest journal pinned, or `None`.

    `None` when the output holds no rechunk journal of this source, layout and label.
    An empty release means an inventoried snapshot pinned the source.
    """
    fs = target.session.fs()
    if not fs.exists(target.identity.product_uri):
        return None
    history = _history(target.manager, target.label)
    if not history:
        return None
    journal = history[-1][1]
    same = (journal.source_uri, journal.source_label, journal.layout_digest, journal.target_label)
    if same != (
        source.identity.product_uri.to_str(),
        source.label,
        planned.layout.digest,
        target.label,
    ):
        return None
    return journal.release, journal.snapshot


def _target_state(
    target: Product,
    source: Product,
    guarantee: _Guarantee,
    planned: _Planned,
    warn: Callable[[str], None],
) -> _TargetState:
    """Decide whether the target is fresh, resumable or complete; refuse anything else.

    Reads only: a fresh target is not created here.

    Raises:
        RechunkRefusedError: The target holds objects and no rechunk journal of this
            source and layout, or several, or its journal names other workers or budget.
        ConfigurationError: The scratch location of a resumable journal is not admitted now.
    """
    target_uri = target.identity.product_uri
    fs = target.session.fs()
    if not fs.exists(target_uri):
        return _TargetState("fresh")
    prefix = target_uri.path.rstrip("/") + "/"
    keys = [uri.path.removeprefix(prefix) for uri in fs.find(target_uri)]
    if not keys:
        return _TargetState("fresh")
    manager = target.manager
    history = _history(manager, target.label)
    if not history:
        # A run stopped before its journal leaves its claims and the label stamp only.
        runs, unreadable = manager.scan_runs(product=target.label)
        if runs or unreadable or any(not _is_control(key) for key in keys):
            raise _refuse_existing(target_uri.to_str(), "it holds objects and no rechunk journal")
        return _TargetState("fresh")
    run, journal = history[-1]
    expected = (
        source.identity.product_uri.to_str(),
        source.label,
        guarantee.release,
        guarantee.snapshot,
        planned.layout.digest,
        target.label,
    )
    if journal.identity() != expected:
        raise _refuse_existing(
            target_uri.to_str(),
            Message(
                "its rechunk run {run_id} copies {uri} at {pin} into layout "
                "{layout}, not this source, pin and layout",
                run_id=journal.run_id,
                uri=journal.source_uri,
                pin=_pin_text(journal.release, journal.snapshot),
                layout=journal.layout_digest,
            ),
        )
    if (journal.workers, journal.memory_budget) != (
        planned.plan.workers,
        planned.plan.memory_budget,
    ):
        raise _refuse_existing(
            target_uri.to_str(),
            Message(
                "its rechunk run {run_id} was planned with {workers} {count} and "
                "{memory_budget} {budget}; resume it with the same values",
                run_id=journal.run_id,
                workers=Param("workers"),
                count=journal.workers,
                memory_budget=Param("memory_budget"),
                budget=journal.memory_budget,
            ),
        )
    planned_digests = [(item.path, item.digest) for item in planned.documents]
    if [(item.path, item.digest) for item in journal.documents] != planned_digests:
        raise _refuse_existing(
            target_uri.to_str(),
            Message(
                "the documents its rechunk run {run_id} planned differ from the documents "
                "this run plans",
                run_id=journal.run_id,
            ),
        )
    if run.state is RunState.COMPLETE:
        return _TargetState("complete", (run, journal))
    # A resume writes its scratch where the journal says, so admit that location again.
    _refuse_scratch(
        StorageUri.parse(journal.scratch_uri),
        source.identity.product_uri,
        target_uri,
        source.session.driver,
    )
    return _TargetState("resume", (run, journal))


def _refuse_existing(target_uri: str, detail: str | Message) -> RechunkRefusedError:
    return RechunkRefusedError(
        Message(
            "The output {target} exists and {detail}; a rechunk writes a new product, or "
            "resumes its own unfinished copy of the same source and layout.",
            target=target_uri,
            detail=detail,
        )
    )


def _live_documents(manager: ChunkManager, label: str) -> dict[str, str]:
    return {
        document.path: document.digest
        for document in _zarr_documents(manager.enumerate_metadata_documents(label))
    }


def _find_record(
    manager: ChunkManager, label: str, layout_digest: str
) -> tuple[str, dict[str, Any]] | None:
    """Return the completeness record of this layout that a run of the target wrote, or `None`.

    A failed run may have written it before its completion was recorded, so the
    record of any run in the target counts, the latest first.
    """
    for record_id in reversed(manager.list_run_journals(label, prefix=COMPLETENESS_PREFIX)):
        record = _read_completeness(manager, label, record_id)
        if record is not None and record.get("layout_digest") == layout_digest:
            return record_id, record
    return None


def _verified_record(
    manager: ChunkManager, label: str, layout_digest: str
) -> tuple[str, dict[str, Any]] | None:
    found = _find_record(manager, label, layout_digest)
    if found is None or found[1]["documents"] != _live_documents(manager, label):
        return None
    return found
