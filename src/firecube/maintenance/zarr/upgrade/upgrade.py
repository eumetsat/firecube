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

"""Upgrade a Zarr v2 product to Zarr v3 in place, as one recorded maintenance run.

`upgrade_product` writes the v3 document that the crosswalk gives each v2 node. It
compares the v2 view with the v3 view bit for bit, then deletes every v2 document.
It writes metadata documents only, never a chunk. A journal written before the first
store write lets an interrupted run resume.
"""

from __future__ import annotations

import itertools
import json
import math
import posixpath
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Final, Literal

from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    MAINTENANCE_OP_ZARR_UPGRADE,
    RUN_JOURNAL_FILENAME,
    RUNS_DIRNAME,
    canonical_json_bytes,
    exclusive_maintenance_domain,
)
from firecube.core.errors import (
    ConfigurationError,
    FirecubeError,
    Message,
    Operation,
    Param,
    Placeholder,
    ProductLabelMissingError,
)
from firecube.core.zarr.crosswalk import CrosswalkRefusal, CrosswalkRefusedError, to_v3
from firecube.core.zarr.metadata_documents import (
    ABSENT,
    MetadataDocument,
    MetadataDocumentKind,
    NodeView,
    build_consolidated_image,
    metadata_document_digest,
    parse_node_document,
)
from firecube.maintenance.zarr.metadata import MetadataStateError, open_metadata_target

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.filesystem.protocol import StorageFilesystem
    from firecube.core.product.open import Product
    from firecube.core.storage.uri import StorageUri
    from firecube.core.zarr.strict_compare import StrictCompareReport
    from firecube.ingestor.types.context import ExecutionParams
    from firecube.maintenance.zarr.metadata import MetadataTarget

__all__ = [
    "UPGRADE_RUN_PREFIX",
    "MissingChunkError",
    "UpgradeMap",
    "UpgradeRefusedError",
    "UpgradeResult",
    "UpgradeVerificationError",
    "completed_upgrades",
    "upgrade_product",
]

UPGRADE_RUN_PREFIX: Final = "upgrade-"
"""The prefix of every upgrade run id; metadata revision runs and release bindings use others."""

JOURNAL_SCHEMA_VERSION: Final = "v1"
_PLAN_KIND: Final = "zarr-upgrade"
_RUN_KIND: Final = MAINTENANCE_OP_ZARR_UPGRADE
_DIGEST_PREFIX: Final = "sha256:"
_V3_NODE: Final = "zarr.json"
_V2_GROUP: Final = ".zgroup"
_V2_ARRAY: Final = ".zarray"
_V2_ATTRS: Final = ".zattrs"
_V2_IMAGE: Final = ".zmetadata"
_V2_KINDS: Final = frozenset(
    {
        MetadataDocumentKind.V2_GROUP,
        MetadataDocumentKind.V2_ARRAY,
        MetadataDocumentKind.V2_ATTRS,
        MetadataDocumentKind.V2_CONSOLIDATED,
    }
)
_V3_KINDS: Final = frozenset(
    {
        MetadataDocumentKind.V3_GROUP,
        MetadataDocumentKind.V3_ARRAY,
        MetadataDocumentKind.V3_UNPARSED,
    }
)
# A node's v2 documents go in this order, so its node document is last and no
# `.zattrs` or `.zmetadata` is left without the document that makes it listable.
_DELETE_ORDER: Final = (_V2_IMAGE, _V2_ATTRS, _V2_ARRAY, _V2_GROUP)
_JOURNALED: Final = "journaled"
# Layout fields that differ by format alone: the format itself, and a nested v2 image,
# which no v3 document carries because the v3 image lives on the root only.
_FORMAT_LAYOUT_FIELDS: Final = frozenset({"zarr_format", "consolidated"})


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


class UpgradeRefusedError(FirecubeError):
    """The store's state refuses the upgrade; the refusal writes nothing.

    Attributes:
        paths: The store-relative paths the refusal names.
    """

    def __init__(self, message: str, *, paths: tuple[str, ...] = ()) -> None:
        self.paths = paths
        super().__init__(message)


class MissingChunkError(UpgradeRefusedError):
    """An array with a null v2 fill lacks stored chunks, whose values v3 would invent.

    Attributes:
        array_path: The array path.
        chunk_key: The first missing chunk key, relative to the array.
        missing: The number of missing chunks.
    """

    def __init__(self, message: str, *, array_path: str, chunk_key: str, missing: int) -> None:
        self.array_path = array_path
        self.chunk_key = chunk_key
        self.missing = missing
        super().__init__(message, paths=(array_path,))


class UpgradeVerificationError(UpgradeRefusedError):
    """The v3 view differs from the v2 view; the run removed the v3 documents it wrote.

    Attributes:
        details: One sentence per difference, in path order.
    """

    def __init__(self, message: str, *, details: tuple[str, ...]) -> None:
        self.details = details
        super().__init__(message)


@dataclass(frozen=True)
class UpgradeResult:
    """What `upgrade_product` did.

    Attributes:
        outcome: `"upgraded"`, `"already-v3"` when the store holds no v2 document, or
            `"dry-run"`.
        run_id: The maintenance run, or `None` for a dry run and an `"already-v3"` store.
        before_snapshot: The snapshot the plan was made from, or `None`.
        after_snapshot: The snapshot taken after the last delete, or `None`.
        created: The v3 documents the plan writes, in write order, the root last.
        deleted: The v2 documents the plan deletes, in delete order, the root last.
        resumed_from: The interrupted or failed run whose journal the run carried on, or `None`.
    """

    outcome: Literal["upgraded", "already-v3", "dry-run"]
    run_id: str | None
    before_snapshot: str | None
    after_snapshot: str | None
    created: tuple[str, ...]
    deleted: tuple[str, ...]
    resumed_from: str | None = None


# --- the plan -----------------------------------------------------------------------


@dataclass(frozen=True)
class _Create:
    path: str
    after: str
    data: bytes | None = None


@dataclass(frozen=True)
class _Delete:
    path: str
    before: str


@dataclass(frozen=True)
class _Plan:
    create: tuple[_Create, ...]
    delete: tuple[_Delete, ...]
    every_chunk: tuple[NodeView, ...]


@dataclass(frozen=True)
class _Journal:
    run_id: str
    before_snapshot: str
    resumed_from: str | None
    create: tuple[_Create, ...]
    delete: tuple[_Delete, ...]

    def payload(self) -> dict[str, Any]:
        return {
            "schema_version": JOURNAL_SCHEMA_VERSION,
            "plan_kind": _PLAN_KIND,
            "run_id": self.run_id,
            "before_snapshot": self.before_snapshot,
            "resumed_from": self.resumed_from,
            "create": [{"path": item.path, "after": item.after} for item in self.create],
            "delete": [{"path": item.path, "before": item.before} for item in self.delete],
        }


def _journal_from_bytes(run_id: str, data: bytes) -> _Journal:
    try:
        content = json.loads(data)
        if (
            content.get("schema_version") != JOURNAL_SCHEMA_VERSION
            or content.get("plan_kind") != _PLAN_KIND
            or content["run_id"] != run_id
        ):
            raise ValueError("schema version, plan kind or run id does not match")
        return _Journal(
            run_id=run_id,
            before_snapshot=str(content["before_snapshot"]),
            resumed_from=content["resumed_from"],
            create=tuple(
                _Create(path=str(item["path"]), after=str(item["after"]))
                for item in content["create"]
            ),
            delete=tuple(
                _Delete(path=str(item["path"]), before=str(item["before"]))
                for item in content["delete"]
            ),
        )
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise UpgradeRefusedError(
            Message(
                "The journal of upgrade run {run_id} cannot be read: {error}",
                run_id=run_id,
                error=str(exc),
            )
        ) from exc


def _is_control(path: str) -> bool:
    return path.split("/", 1)[0] == CONTROL_DIRNAME


def _depth_order(node: str) -> tuple[int, int, str]:
    """Sort key: deeper nodes first, the root last."""
    return (0 if node else 1, -node.count("/"), node)


def _v2_nodes(documents: Iterable[MetadataDocument]) -> dict[str, dict[str, MetadataDocument]]:
    nodes: dict[str, dict[str, MetadataDocument]] = {}
    for document in documents:
        if _is_control(document.path) or document.kind not in _V2_KINDS:
            continue
        node, name = posixpath.dirname(document.path), posixpath.basename(document.path)
        nodes.setdefault(node, {})[name] = document
    return nodes


def _node_view(node: str, names: Mapping[str, MetadataDocument]) -> NodeView:
    """Parse one v2 node, refusing a node with two node documents, an image beside an array, or bad JSON."""
    where = posixpath.join(node, "")
    if _V2_GROUP in names and _V2_ARRAY in names:
        raise UpgradeRefusedError(
            Message(
                "The Zarr node {group!r} holds both {zgroup} and {zarray}; restore one of them "
                "before the upgrade.",
                group=node,
                zgroup=where + _V2_GROUP,
                zarray=where + _V2_ARRAY,
            ),
            paths=(where + _V2_GROUP, where + _V2_ARRAY),
        )
    primary = names.get(_V2_ARRAY) or names.get(_V2_GROUP)
    if primary is None:
        found = ", ".join(sorted(where + name for name in names))
        raise UpgradeRefusedError(
            Message(
                "The Zarr node {group!r} holds {found} and no {zgroup} or {zarray}.",
                group=node,
                found=found,
                zgroup=_V2_GROUP,
                zarray=_V2_ARRAY,
            ),
            paths=tuple(sorted(where + name for name in names)),
        )
    if primary.kind == MetadataDocumentKind.V2_ARRAY and _V2_IMAGE in names:
        image = where + _V2_IMAGE
        raise UpgradeRefusedError(
            Message(
                "The Zarr array {array_path!r} holds its own consolidated image {image}, which "
                "no v3 document carries and no rebuild can check; delete it before the upgrade.",
                array_path=node,
                image=image,
            ),
            paths=(image,),
        )
    try:
        return parse_node_document(primary, attrs=names.get(_V2_ATTRS))
    except (ValueError, RecursionError) as exc:
        raise UpgradeRefusedError(
            Message(
                "The Zarr document {document} cannot be read: {error}",
                document=primary.path,
                error=str(exc),
            ),
            paths=(primary.path,),
        ) from exc


def _plan(documents: Sequence[MetadataDocument]) -> _Plan:
    """Plan every v3 document from the crosswalk and every v2 deletion; read and write nothing.

    Raises:
        CrosswalkRefusedError: A node cannot cross; the error lists every refusal of the store.
        UpgradeRefusedError: A node's documents are inconsistent, or the root is not a node.
    """
    nodes = _v2_nodes(documents)
    if "" not in nodes:
        raise UpgradeRefusedError(
            Message(
                "The Zarr store has no root {zgroup} or {zarray}.",
                zgroup=_V2_GROUP,
                zarray=_V2_ARRAY,
            )
        )
    order = sorted(nodes, key=_depth_order)
    refusals: list[CrosswalkRefusal] = []
    created: dict[str, bytes] = {}
    every_chunk: list[NodeView] = []
    for node in order:
        view = _node_view(node, nodes[node])
        try:
            result = to_v3(view)
        except CrosswalkRefusedError as exc:
            refusals.extend(exc.refusals)
            continue
        created.update(result.encoded())
        if result.requires_every_chunk:
            every_chunk.append(view)
    if refusals:
        raise CrosswalkRefusedError(refusals)
    root = posixpath.join("", _V3_NODE)
    if _V2_IMAGE in nodes[""]:
        try:
            created[root] = build_consolidated_image(created, 3)
        except ValueError as exc:
            raise UpgradeRefusedError(
                Message("The v3 consolidated image cannot be built: {error}", error=str(exc)),
                paths=(posixpath.join("", _V2_IMAGE),),
            ) from exc
    create = tuple(
        _Create(path=path, after=metadata_document_digest(created[path]), data=created[path])
        for path in (posixpath.join(node, _V3_NODE) for node in order)
    )
    delete = tuple(
        _Delete(path=document.path, before=document.digest)
        for node in order
        for name in _DELETE_ORDER
        if (document := nodes[node].get(name)) is not None
    )
    return _Plan(create=create, delete=delete, every_chunk=tuple(every_chunk))


# --- chunk presence -----------------------------------------------------------------


def _expected_chunk_keys(view: NodeView) -> tuple[int, Iterator[str]]:
    """Return the number of chunks the array's grid has and an iterator over their keys."""
    shape, chunks = view.document.get("shape"), view.document.get("chunks")
    if not isinstance(shape, list) or not isinstance(chunks, list):
        return 0, iter(())
    if not shape:
        return 1, iter(("0",))
    separator = view.document.get("dimension_separator") or "."
    grid = [-(-int(size) // max(int(step), 1)) for size, step in zip(shape, chunks, strict=True)]
    keys = (separator.join(map(str, key)) for key in itertools.product(*map(range, grid)))
    return math.prod(grid), keys


def _require_every_chunk(
    fs: StorageFilesystem, root: StorageUri, views: Sequence[NodeView]
) -> None:
    """Refuse the first array that lacks a stored chunk, naming the array and one missing key.

    The expected keys are streamed; only the listed keys, the missing count and the
    first missing key are held.

    Raises:
        MissingChunkError: An array lacks a chunk.
    """
    for view in views:
        total, expected = _expected_chunk_keys(view)
        if not total:
            continue
        array_uri = root.join(view.path) if view.path else root
        prefix = array_uri.path.rstrip("/") + "/"
        present = {entry.path.removeprefix(prefix) for entry in fs.find(array_uri)}
        missing = 0
        first: str | None = None
        for key in expected:
            if key in present:
                continue
            missing += 1
            if first is None:
                first = key
        if first is None:
            continue
        raise MissingChunkError(
            Message(
                "The Zarr array {array_path!r} has a null v2 fill_value and lacks {missing} of "
                "{total} chunks, the first {chunk_key!r}. A v3 reader would read them as the v3 "
                "fill, so write every chunk of the array before the upgrade.",
                array_path=view.path,
                missing=missing,
                total=total,
                chunk_key=first,
            ),
            array_path=view.path,
            chunk_key=first,
            missing=missing,
        )


# --- runs and journals --------------------------------------------------------------


@dataclass(frozen=True)
class _JournaledRun:
    """A run whose journal exists and whose start was never recorded, so it wrote nothing."""

    run_id: str
    started_at: float
    status: str = _JOURNALED
    is_terminal: bool = False


def _journal_path(run_id: str) -> str:
    return posixpath.join(CONTROL_DIRNAME, RUNS_DIRNAME, run_id, RUN_JOURNAL_FILENAME)


def _history(manager: ChunkManager, product: str) -> list[tuple[Any, _Journal]]:
    """Read every upgrade run that has a journal, oldest first; refuse an unreadable one."""
    runs, unreadable = manager.scan_runs(product=product)
    broken = sorted(run_id for run_id, _ in unreadable if run_id.startswith(UPGRADE_RUN_PREFIX))
    if broken:
        raise UpgradeRefusedError(
            Message(
                "Upgrade runs of product {product} cannot be read: {runs}",
                product=product,
                runs=", ".join(broken),
            )
        )
    recorded = {run.run_id: run for run in runs}
    history: list[tuple[Any, _Journal]] = []
    for run_id in manager.list_run_journals(product, prefix=UPGRADE_RUN_PREFIX):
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


@dataclass(frozen=True)
class UpgradeMap:
    """How one completed upgrade run carried each v2 document into a v3 one.

    Attributes:
        run_id: The upgrade run.
        started_at: When the run started.
        deleted: Each v2 document the run deleted, with the digest it held.
        created: Each v3 document the run wrote, with its digest.
    """

    run_id: str
    started_at: float
    deleted: Mapping[str, str]
    created: Mapping[str, str]

    def carry(self, path: str, digest: str) -> tuple[str, str] | None:
        """Return the v3 document and digest that carry the v2 document `path` at `digest`.

        Return `None` when the run did not delete `path` while it held `digest`.
        """
        if self.deleted.get(path) != digest:
            return None
        node_document = posixpath.join(posixpath.dirname(path), _V3_NODE)
        after = self.created.get(node_document)
        return None if after is None else (node_document, after)


def completed_upgrades(manager: ChunkManager, product: str) -> tuple[UpgradeMap, ...]:
    """Return the document map of every completed upgrade run of the product, oldest first.

    Raises:
        UpgradeRefusedError: An upgrade run or its journal cannot be read.
    """
    return tuple(
        UpgradeMap(
            run_id=run.run_id,
            started_at=run.started_at,
            deleted={item.path: item.before for item in journal.delete},
            created={item.path: item.after for item in journal.create},
        )
        for run, journal in _history(manager, product)
        if run.status == "complete"
    )


def _digests(documents: Iterable[MetadataDocument]) -> dict[str, str]:
    return {document.path: document.digest for document in documents}


def _wrote_something(live: Mapping[str, str], journal: _Journal) -> bool:
    """Whether some planned v3 document exists; a run deletes nothing before it writes them all.

    A v2 document gone while no v3 one exists is an edit of the v2 store, not a write
    of the run, so it never makes a failed run pending.
    """
    return any(item.path in live for item in journal.create)


def _pending(
    history: Sequence[tuple[Any, _Journal]], live: Mapping[str, str]
) -> tuple[Any, _Journal] | None:
    """Return the latest run whose journal the store still carries, or `None`.

    Runs before the latest completed run were carried on or superseded by it. An
    unfinished run is pending. A failed or unrecorded run is pending only while the
    store holds what it wrote; otherwise it left nothing and a new plan replaces it.
    """
    for run, journal in reversed(history):
        if run.status == "complete":
            return None
        if run.status == "abandoned":
            continue
        if _resumable_in_place(run):
            return run, journal
        if _wrote_something(live, journal):
            return run, journal
    return None


@dataclass(frozen=True)
class _State:
    created: tuple[str, ...]
    absent: tuple[str, ...]
    deleted: tuple[str, ...]
    present: tuple[str, ...]


def _resumable_in_place(run: Any) -> bool:
    """Whether the run is unfinished and recorded, so it resumes under its own id."""
    return not run.is_terminal and run.status != _JOURNALED


def _classify(
    live: Mapping[str, str],
    journal: _Journal,
    baseline: Mapping[str, str],
    *,
    advise_abandon: bool,
    product_uri: str,
) -> _State:
    """Classify every journaled document; refuse a third state, drift, or deletes before creates.

    Raises:
        MetadataStateError: A document holds bytes the journal does not plan, an
            unplanned document changed since the before snapshot, or the store lost
            v2 documents before it held every v3 one.
    """
    planned = {item.path for item in journal.create} | {item.path for item in journal.delete}
    third = sorted(
        [item.path for item in journal.create if live.get(item.path) not in (None, item.after)]
        + [item.path for item in journal.delete if live.get(item.path) not in (None, item.before)]
        + [
            path
            for path in (live.keys() | baseline.keys()) - planned
            if live.get(path) != baseline.get(path)
        ]
    )
    state = _State(
        created=tuple(item.path for item in journal.create if item.path in live),
        absent=tuple(item.path for item in journal.create if item.path not in live),
        deleted=tuple(item.path for item in journal.delete if item.path not in live),
        present=tuple(item.path for item in journal.delete if item.path in live),
    )
    if not third and state.absent and state.deleted:
        third = sorted(state.deleted)
    if not third:
        return state
    recovery: str | Message = ""
    if advise_abandon:
        recovery = Message(
            " To give up the interrupted run, abandon it:\n  {abandon}",
            abandon=Operation(
                "abandon_run",
                target=product_uri,
                run_id=journal.run_id,
                reason=Placeholder('"<reason>"'),
            ),
        )
    raise MetadataStateError(
        Message(
            "Upgrade run {run_id} stopped part way, and {listed} now hold bytes that are "
            "neither its before nor its after state.{recovery}",
            run_id=journal.run_id,
            listed=", ".join(third),
            recovery=recovery,
        ),
        paths=tuple(third),
        run_id=journal.run_id,
    )


def _baseline(manager: ChunkManager, product: str, journal: _Journal) -> dict[str, str]:
    snapshot = manager.read_snapshot(product, journal.before_snapshot)
    return {entry.path: entry.digest for entry in snapshot.documents}


def _snapshot_documents(
    manager: ChunkManager, product: str, snapshot_id: str
) -> list[MetadataDocument]:
    snapshot = manager.read_snapshot(product, snapshot_id)
    return [
        MetadataDocument(
            path=entry.path,
            kind=entry.kind,
            raw=manager.read_metadata_blob(product, entry.digest.removeprefix(_DIGEST_PREFIX)),
            digest=entry.digest,
        )
        for entry in snapshot.documents
    ]


def _write_journal(manager: ChunkManager, product: str, journal: _Journal) -> None:
    """Store every planned v3 document as a blob, read each back, then create the journal."""
    for item in journal.create:
        assert item.data is not None
        blob_id = manager.write_metadata_blob(product, item.data)
        if f"{_DIGEST_PREFIX}{blob_id}" != item.after:
            raise UpgradeRefusedError(
                Message("The blob of {document} does not match its digest.", document=item.path)
            )
        # An existing blob is trusted on create; reading it back checks its bytes.
        manager.read_metadata_blob(product, blob_id)
    manager.write_run_journal(product, journal.run_id, canonical_json_bytes(journal.payload()))


def _with_data(manager: ChunkManager, product: str, journal: _Journal) -> _Journal:
    """Load the journaled v3 bytes from their blobs, each checked against its digest."""
    create = tuple(
        replace(
            item,
            data=manager.read_metadata_blob(product, item.after.removeprefix(_DIGEST_PREFIX)),
        )
        for item in journal.create
    )
    return replace(journal, create=create)


# --- formats ------------------------------------------------------------------------


def _formats(documents: Iterable[MetadataDocument]) -> tuple[list[str], list[str]]:
    """Return the store-relative paths of the v3 and of the v2 documents, outside the control plane."""
    v3: list[str] = []
    v2: list[str] = []
    for document in documents:
        if _is_control(document.path):
            continue
        if document.kind in _V3_KINDS:
            v3.append(document.path)
        elif document.kind in _V2_KINDS:
            v2.append(document.path)
    return v3, v2


def _refuse_dual(product_uri: str, v3: Sequence[str], v2: Sequence[str]) -> UpgradeRefusedError:
    return UpgradeRefusedError(
        Message(
            "The Zarr store {product_uri} holds both v3 and v2 metadata, for example {v3_path} "
            "and {v2_path}, and no unfinished upgrade run of this store planned them. Remove "
            "the documents of one format before the upgrade.",
            product_uri=product_uri,
            v3_path=v3[0],
            v2_path=v2[0],
        ),
        paths=(v3[0], v2[0]),
    )


def _refuse_execution(write_mode: str | None, execution: ExecutionParams | None) -> None:
    given = [
        Message("{name}", name=Param(name))
        for name, value in (("write_mode", write_mode), ("execution", execution))
        if value is not None
    ]
    if given:
        raise ConfigurationError(
            Message(
                "A Zarr upgrade takes no {given}: it writes metadata documents through its own "
                "journaled run, not through an ingest write strategy.",
                given=Message.join(" and ", given),
            )
        )


# --- the executor -------------------------------------------------------------------


def upgrade_product(
    product: Product,
    *,
    dry_run: bool = False,
    write_mode: str | None = None,
    execution: ExecutionParams | None = None,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
) -> UpgradeResult:
    """Upgrade a Zarr v2 product to Zarr v3 in place, as one recorded maintenance run.

    The run holds the exclusive maintenance claim and takes a coherent snapshot. It plans
    one `zarr.json` per v2 node from the crosswalk, the root last. A root `.zmetadata`
    becomes the consolidated image of the root `zarr.json`. The run journals the plan
    before the first store write, then creates every `zarr.json`. It compares the v2
    view with the v3 view bit for bit. It then deletes every v2 document, the root last,
    and takes a second snapshot. It never writes a chunk. A failed comparison removes
    the v3 documents the run wrote. An interrupted run resumes from its journal, and so
    does a failed run whose documents remain.

    Args:
        product: The open product, from `open_product`. The store must record its label.
        dry_run: Plan, check chunk presence and report; write nothing and take no claim.
        write_mode: Refuses any value: the upgrade takes no write mode.
        execution: Refuses any value: the upgrade builds no `ExecutionParams`.
        report: Receives progress and plan lines.
        warn: Receives each bookkeeping warning line, "Warning: " included.

    Returns:
        The outcome, the run, the two snapshots and the planned documents.

    Raises:
        ConfigurationError: `write_mode` or `execution` is given.
        ProductLabelMissingError: The store records no product label.
        CrosswalkRefusedError: A node cannot cross into v3; the error lists every refusal.
        MissingChunkError: An array with a null v2 fill lacks a stored chunk.
        UpgradeRefusedError: The store holds both formats and no unfinished upgrade run
            planned them, or its v2 documents are inconsistent.
        UpgradeVerificationError: The two views differ; the v3 documents are removed.
        MetadataStateError: A journaled document holds a third state, or another document
            changed since the plan.
        ClaimConflictError: Another owner holds the exclusive maintenance claim.
        ExclusiveMaintenanceRefusedError: Other claims or unfinished runs exist.
        ProductUnderMaintenanceError: The run lost its claim before a document write or delete.
    """
    _refuse_execution(write_mode, execution)
    manager = product.manager
    label = product.label
    product_uri = product.identity.product_uri.to_str()
    if manager.recorded_product_label() is None:
        raise ProductLabelMissingError(product_uri)
    documents = manager.enumerate_metadata_documents(label)
    live = _digests(documents)
    pending = _pending(_history(manager, label), live)
    if pending is not None:
        run, journal = pending
        state = _classify(
            live,
            journal,
            _baseline(manager, label, journal),
            advise_abandon=_resumable_in_place(run),
            product_uri=product_uri,
        )
        if dry_run:
            return _dry_resume(run, journal, state, report)
        return _run(product, pending=pending, report=report, warn=warn)
    v3, v2 = _formats(documents)
    if not v2 and v3:
        report(f"product {label} holds Zarr v3 metadata only; nothing to upgrade")
        return UpgradeResult(
            outcome="already-v3",
            run_id=None,
            before_snapshot=None,
            after_snapshot=None,
            created=(),
            deleted=(),
        )
    if v2 and v3:
        raise _refuse_dual(product_uri, v3, v2)
    plan = _plan(documents)
    _require_every_chunk(product.session.fs(), product.identity.product_uri, plan.every_chunk)
    if dry_run:
        return _dry_plan(plan, report)
    return _run(product, pending=None, report=report, warn=warn)


def _report_plan(
    report: Callable[[str], None], create: Sequence[_Create], delete: Sequence[_Delete]
) -> None:
    for item in create:
        report(f"write {item.path}")
    for item in delete:
        report(f"delete {item.path}")


def _dry_resume(
    run: Any, journal: _Journal, state: _State, report: Callable[[str], None]
) -> UpgradeResult:
    """Report what resuming a journaled run would do; write nothing."""
    report(
        f"would resume upgrade run {run.run_id}: {len(state.absent)} of "
        f"{len(journal.create)} v3 documents to write, {len(state.present)} of "
        f"{len(journal.delete)} v2 documents to delete; nothing is written"
    )
    return UpgradeResult(
        outcome="dry-run",
        run_id=None,
        before_snapshot=journal.before_snapshot,
        after_snapshot=None,
        created=tuple(item.path for item in journal.create),
        deleted=tuple(item.path for item in journal.delete),
        resumed_from=run.run_id,
    )


def _dry_plan(plan: _Plan, report: Callable[[str], None]) -> UpgradeResult:
    """Report the documents a fresh run would write and delete; write nothing."""
    _report_plan(report, plan.create, plan.delete)
    report(
        f"would write {len(plan.create)} v3 documents, compare the v2 and v3 views, then "
        f"delete {len(plan.delete)} v2 documents; nothing is written"
    )
    return UpgradeResult(
        outcome="dry-run",
        run_id=None,
        before_snapshot=None,
        after_snapshot=None,
        created=tuple(item.path for item in plan.create),
        deleted=tuple(item.path for item in plan.delete),
    )


def _verify(product: Product, report: Callable[[str], None]) -> tuple[str, ...]:
    """Compare the v2 view of the store with its v3 view; return each failing difference.

    Both views read through the product's own driver settings: endpoint, credentials,
    region and path style included.
    """
    from firecube.core.zarr.strict_compare import strict_compare_zarr_stores

    uri = product.identity.product_uri
    driver = product.session.driver
    found: StrictCompareReport = strict_compare_zarr_stores(
        uri.to_str(),
        uri.to_str(),
        storage_type="s3" if uri.is_remote() else "local",
        storage_driver=driver.driver,
        anonymous=driver.anonymous,
        driver=driver,
        a_format=2,
        b_format=3,
    )
    details = [difference.detail for difference in found.differences]
    # Every other layout field must survive the upgrade unchanged.
    details += [
        f"The layout field {item.field} of {item.path or 'the root'} differs: "
        f"{item.a!r} in v2, {item.b!r} in v3."
        for item in found.layout_differences
        if item.field not in _FORMAT_LAYOUT_FIELDS
    ]
    if not details:
        report(f"verified: the v2 and v3 views are equal on {len(found.arrays)} arrays")
    return tuple(details)


def _publish(
    target: MetadataTarget, owner_id: str, journal: _Journal, absent: Iterable[str]
) -> int:
    from firecube.core.zarr.guard import metadata_authority

    todo = set(absent)
    written = 0
    held = metadata_authority.HeldClaim(
        domain_id=exclusive_maintenance_domain(target.product).identifier, owner_id=owner_id
    )
    with metadata_authority.adopt_held_claim(target.scope, held) as authority:
        for item in journal.create:
            if item.path not in todo:
                continue
            assert item.data is not None
            target.manager.require_exclusive_maintenance(product=target.product, owner_id=owner_id)
            try:
                metadata_authority.publish_raw(
                    authority, target.store, item.path, item.data, expect=ABSENT
                )
            except metadata_authority.DocumentPreconditionError as exc:
                raise _changed(item.path, owner_id) from exc
            written += 1
    return written


def _delete(target: MetadataTarget, owner_id: str, items: Iterable[tuple[str, str]]) -> int:
    """Delete each `(path, digest)` in order, each only while it holds that digest."""
    from firecube.core.zarr.guard import metadata_authority

    deleted = 0
    held = metadata_authority.HeldClaim(
        domain_id=exclusive_maintenance_domain(target.product).identifier, owner_id=owner_id
    )
    with metadata_authority.adopt_held_claim(target.scope, held) as authority:
        for path, digest in items:
            target.manager.require_exclusive_maintenance(product=target.product, owner_id=owner_id)
            try:
                metadata_authority.delete_raw(authority, target.store, path, expect=digest)
            except metadata_authority.DocumentPreconditionError as exc:
                raise _changed(path, owner_id) from exc
            deleted += 1
    return deleted


def _changed(path: str, run_id: str) -> MetadataStateError:
    return MetadataStateError(
        Message(
            "A planned document changed during upgrade run {run_id}: {document} holds bytes "
            "that are neither its before nor its after state; restore it or stop the writer "
            "that changed it.",
            run_id=run_id,
            document=path,
        ),
        paths=(path,),
        run_id=run_id,
    )


def _run(
    product: Product,
    *,
    pending: tuple[Any, _Journal] | None,
    report: Callable[[str], None],
    warn: Callable[[str], None],
) -> UpgradeResult:
    """Admit, journal, write, verify, delete, snapshot and record one upgrade run.

    An unfinished or unrecorded run resumes under its own id; a failed one under a new id.
    """
    manager = product.manager
    label = product.label
    product_uri = product.identity.product_uri.to_str()
    interrupted = pending is not None and not pending[0].is_terminal
    run_id = (
        pending[1].run_id
        if interrupted and pending is not None
        else f"{UPGRADE_RUN_PREFIX}{uuid.uuid4()}"
    )
    resumed_key = None if pending is None else pending[1].run_id
    scope_meta: dict[str, Any] = {"run_kind": _RUN_KIND, "journal": _journal_path(run_id)}
    started = interrupted and pending is not None and pending[0].status != _JOURNALED

    def record_failure(error: str) -> None:
        nonlocal started
        try:
            if not started:
                manager.record_maintenance_started(
                    product=label,
                    run_id=run_id,
                    op=MAINTENANCE_OP_ZARR_UPGRADE,
                    scope_meta=scope_meta,
                )
                started = True
            manager.record_maintenance_failed(
                product=label,
                run_id=run_id,
                op=MAINTENANCE_OP_ZARR_UPGRADE,
                scope_meta=scope_meta,
                error=error,
            )
        except Exception as exc:
            warn(Message("Warning: upgrade failure not recorded: {error}", error=_text(exc)))

    handle = manager.acquire_exclusive_maintenance(product=label, run_id=run_id)
    try:
        # Another process may have changed the store since the first read: decide again under the claim.
        history = _history(manager, label)
        documents = manager.enumerate_metadata_documents(label)
        current = _pending(history, _digests(documents))
        if (None if current is None else current[1].run_id) != resumed_key:
            raise UpgradeRefusedError(
                Message(
                    "The upgrade runs of product {product} changed while run {run_id} waited "
                    "for its claim; run the upgrade again.",
                    product=label,
                    run_id=run_id,
                )
            )
        # Refusals before the run is recorded leave an interrupted run resumable or abandonable.
        if pending is not None:
            _classify(
                _digests(documents),
                pending[1],
                _baseline(manager, label, pending[1]),
                advise_abandon=_resumable_in_place(pending[0]),
                product_uri=product_uri,
            )
        else:
            v3, v2 = _formats(documents)
            if v2 and v3:
                raise _refuse_dual(product_uri, v3, v2)
            if v3:
                report(f"product {label} holds Zarr v3 metadata only; nothing to upgrade")
                return UpgradeResult(
                    outcome="already-v3",
                    run_id=None,
                    before_snapshot=None,
                    after_snapshot=None,
                    created=(),
                    deleted=(),
                )
        try:
            if pending is not None:
                journal = _with_data(manager, label, pending[1])
                if not interrupted:
                    # A failed run is terminal: a new run carries its plan on.
                    journal = replace(journal, run_id=run_id, resumed_from=pending[1].run_id)
                    _write_journal(manager, label, journal)
                report(f"resuming the plan of upgrade run {pending[1].run_id}")
            else:
                before = manager.take_snapshot(
                    label, run_id=run_id, trigger="upgrade-before", consistency="coherent"
                )
                plan = _plan(_snapshot_documents(manager, label, before.snapshot_id))
                _require_every_chunk(
                    product.session.fs(), product.identity.product_uri, plan.every_chunk
                )
                journal = _Journal(
                    run_id=run_id,
                    before_snapshot=before.snapshot_id,
                    resumed_from=None,
                    create=plan.create,
                    delete=plan.delete,
                )
                report(f"before snapshot {before.snapshot_id}")
                _report_plan(report, journal.create, journal.delete)
                _write_journal(manager, label, journal)
            scope_meta.update(
                before_snapshot=journal.before_snapshot, resumed_from=journal.resumed_from
            )
            if not started:
                manager.record_maintenance_started(
                    product=label,
                    run_id=run_id,
                    op=MAINTENANCE_OP_ZARR_UPGRADE,
                    scope_meta=scope_meta,
                )
                started = True
            created, deleted = _apply(product, journal, run_id=run_id, report=report)
            after = manager.take_snapshot(
                label, run_id=run_id, trigger="upgrade-after", consistency="coherent"
            )
            report(f"after snapshot {after.snapshot_id}")
            scope_meta.update(
                after_snapshot=after.snapshot_id,
                documents_written=created,
                documents_deleted=deleted,
            )
            manager.record_maintenance_completed(
                product=label, run_id=run_id, op=MAINTENANCE_OP_ZARR_UPGRADE, scope_meta=scope_meta
            )
        except Exception as exc:
            record_failure(str(exc))
            raise
        report(f"upgraded product {label} to Zarr v3 in run {run_id}")
        return UpgradeResult(
            outcome="upgraded",
            run_id=run_id,
            before_snapshot=journal.before_snapshot,
            after_snapshot=after.snapshot_id,
            created=tuple(item.path for item in journal.create),
            deleted=tuple(item.path for item in journal.delete),
            resumed_from=journal.resumed_from,
        )
    finally:
        try:
            handle.release()
        except Exception as exc:
            warn(
                Message(
                    "Warning: claim {claim_domain} not released: {error}",
                    claim_domain=handle.info.domain,
                    error=_text(exc),
                )
            )


def _apply(
    product: Product, journal: _Journal, *, run_id: str, report: Callable[[str], None]
) -> tuple[int, int]:
    """Write the absent v3 documents, verify unless deletes began, delete the present v2 ones.

    Returns:
        The number of documents written and deleted by this call.

    Raises:
        UpgradeVerificationError: The views differ; the v3 documents are removed first.
        MetadataStateError: A document left the journal's states, or the store does not
            verify against the plan at the end.
    """
    manager, label = product.manager, product.label
    product_uri = product.identity.product_uri.to_str()
    baseline = _baseline(manager, label, journal)
    live = _digests(manager.enumerate_metadata_documents(label))
    state = _classify(live, journal, baseline, advise_abandon=False, product_uri=product_uri)
    target = open_metadata_target(session=product.session, manager=manager)
    created = _publish(target, run_id, journal, state.absent)
    report(f"wrote {created} of {len(journal.create)} v3 documents")
    if not state.deleted:
        details = _verify(product, report)
        if details:
            removed = _delete(
                target, run_id, ((item.path, item.after) for item in reversed(journal.create))
            )
            listed = "; ".join(details[:5])
            more = "" if len(details) <= 5 else f" ({len(details) - 5} more)"
            raise UpgradeVerificationError(
                Message(
                    "Upgrade run {run_id} found the v3 view unequal to the v2 view and removed "
                    "the {removed} v3 documents it planned; the store is Zarr v2 again. {listed}{more}",
                    run_id=run_id,
                    removed=removed,
                    listed=listed,
                    more=more,
                ),
                details=details,
            )
    present = set(state.present)
    deleted = _delete(
        target,
        run_id,
        ((item.path, item.before) for item in journal.delete if item.path in present),
    )
    report(f"deleted {deleted} of {len(journal.delete)} v2 documents")
    after = _digests(manager.enumerate_metadata_documents(label))
    planned = {item.path for item in journal.create} | {item.path for item in journal.delete}
    wrong = sorted(
        [item.path for item in journal.create if after.get(item.path) != item.after]
        + [item.path for item in journal.delete if item.path in after]
        + [
            path
            for path in (after.keys() | baseline.keys()) - planned
            if after.get(path) != baseline.get(path)
        ]
    )
    if wrong:
        raise MetadataStateError(
            Message(
                "The store does not verify after upgrade run {run_id}: {listed} differ from "
                "the plan.",
                run_id=run_id,
                listed=", ".join(wrong),
            ),
            paths=tuple(wrong),
            run_id=run_id,
        )
    return created, deleted


def _text(exc: BaseException) -> str:
    """Return the `Message` an exception was raised with, else its text."""
    first = exc.args[0] if exc.args else None
    return first if isinstance(first, Message) else str(exc)
