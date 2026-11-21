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

"""Put the Zarr metadata documents of a snapshot back onto a product, as a recorded
maintenance run, while the data layout is the snapshot's.
"""

from __future__ import annotations

import json
import posixpath
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, cast

from firecube.core.controlplane.metadata_snapshots import LATEST
from firecube.core.controlplane.product_label import check_product_label
from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    MAINTENANCE_OP_SNAPSHOT_RESTORE,
    canonical_json_bytes,
)
from firecube.core.errors import (
    CommandName,
    ControlPlaneCorruptionError,
    ManifestError,
    Message,
    Operation,
    Placeholder,
)
from firecube.core.zarr.metadata_documents import (
    ABSENT,
    MetadataDocument,
    metadata_document_digest,
    parse_node_document,
)
from firecube.maintenance.zarr.metadata.apply import apply_metadata_plan, open_metadata_target
from firecube.maintenance.zarr.metadata.documents import (
    _group_image,
    _imaged_groups,
    _mixed_formats,
)
from firecube.maintenance.zarr.metadata.errors import (
    _ADOPT_COMMAND,
    _UPGRADE_COMMAND,
    MigrationPlanError,
    SnapshotRestoreRefusedError,
    _error_text,
)
from firecube.maintenance.zarr.metadata.journal import _blob_id, _snapshot_documents
from firecube.maintenance.zarr.metadata.revision_history import (
    REMOVED_DIGEST,
    RESTORE_RUN_PREFIX,
    KeyDigest,
    restore_journal,
    value_digest,
)
from firecube.maintenance.zarr.metadata.types import (
    PlannedDocument,
    SnapshotRestoreResult,
    _ignore_line,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.filesystem.protocol import StorageFilesystemFull
    from firecube.core.product.open import Product

_RUN_PREFIX: Final = RESTORE_RUN_PREFIX
_BEFORE_TRIGGER: Final = "snapshot-restore-before"
_V3_NODE: Final = "zarr.json"
_V2_IMAGE: Final = ".zmetadata"
_NODE_NAMES: Final = frozenset({_V3_NODE, ".zgroup", ".zarray"})
_LIST_COMMAND: Final = CommandName(("snapshot", "list"), library="ChunkManager.list_snapshots")


@dataclass(frozen=True)
class _RestorePlan:
    documents: tuple[PlannedDocument, ...]
    removed: tuple[tuple[str, str], ...]
    # Sorted (node path, key, digest of the restored value) the plan rewrites to another value.
    rewritten: tuple[KeyDigest, ...] = ()


def _zarr_documents(documents: Iterable[MetadataDocument]) -> dict[str, MetadataDocument]:
    """Path to document of every Zarr document; the control documents are never restored."""
    return {doc.path: doc for doc in documents if doc.path.split("/", 1)[0] != CONTROL_DIRNAME}


def _by_node(documents: Mapping[str, MetadataDocument]) -> dict[str, dict[str, MetadataDocument]]:
    nodes: dict[str, dict[str, MetadataDocument]] = {}
    for path, document in documents.items():
        nodes.setdefault(posixpath.dirname(path), {})[posixpath.basename(path)] = document
    return nodes


def _json(value: Any) -> str:
    """Return the key-sorted JSON text of a value; equal values, NaN included, give equal text."""
    return json.dumps(value, sort_keys=True, allow_nan=True, default=repr)


def _layout(names: Mapping[str, MetadataDocument]) -> dict[str, Any] | None:
    """Return the layout facts of one node, or `None` when its node document does not parse.

    The facts are the format, the node type, the storage keys and the fill value. A node
    without a node document has none.
    """
    primary = names.get(_V3_NODE) or names.get(".zarray") or names.get(".zgroup")
    if primary is None:
        return {}
    try:
        view = parse_node_document(primary)
    except (ValueError, RecursionError):
        return None
    facts = {"zarr_format": view.zarr_format, "node_type": view.node_type, **view.physical}
    if view.fill_value is not ABSENT:
        facts["fill_value"] = view.fill_value
    return facts


def _node_change(
    snapshot: Mapping[str, MetadataDocument], live: Mapping[str, MetadataDocument]
) -> str | None:
    """Describe how the layout of one node changed, or return `None` when it did not."""
    held, found = sorted(snapshot.keys() & _NODE_NAMES), sorted(live.keys() & _NODE_NAMES)
    if held != found:
        return f"its node documents {', '.join(held) or 'none'} became {', '.join(found) or 'none'}"
    if all(snapshot[name].digest == live[name].digest for name in held):
        return None
    before, after = _layout(snapshot), _layout(live)
    if before is None or after is None:
        return "its node document cannot be parsed, so its layout cannot be compared"
    fields = sorted(
        key
        for key in before.keys() | after.keys()
        if _json(before.get(key, ABSENT)) != _json(after.get(key, ABSENT))
    )
    return f"{', '.join(fields)} changed" if fields else None


def _refuse_layout_changes(
    product: str,
    snapshot_id: str,
    snapshot: Mapping[str, MetadataDocument],
    live: Mapping[str, MetadataDocument],
) -> None:
    """Refuse when a node was added or removed, or its layout changed, since the snapshot."""
    held, found = _by_node(snapshot), _by_node(live)
    changes: dict[str, str] = {}
    for node in held.keys() | found.keys():
        if node not in found:
            changes[node] = "removed since the snapshot"
        elif node not in held:
            changes[node] = "added since the snapshot"
        elif (change := _node_change(held[node], found[node])) is not None:
            changes[node] = change
    if not changes:
        return
    nodes = tuple(sorted(changes))
    raise SnapshotRestoreRefusedError(
        Message(
            "Snapshot {snapshot} is not restored onto product {product}: the data layout "
            "changed since it was taken ({changes}). Its metadata over the changed layout "
            "would make the chunks read wrong. No Zarr document is written.",
            snapshot=snapshot_id,
            product=product,
            changes="; ".join(f"{node or '/'}: {changes[node]}" for node in nodes),
        ),
        snapshot_id=snapshot_id,
        nodes=nodes,
    )


def _refuse_mixed_formats(
    product: str,
    snapshot_id: str,
    snapshot: Mapping[str, MetadataDocument],
    live: Mapping[str, MetadataDocument],
) -> None:
    """Refuse when the snapshot or the live product holds both Zarr v3 and v2 metadata."""
    for where, documents in (("the snapshot", snapshot), ("the live product", live)):
        mixed = _mixed_formats(documents.values())
        if mixed is None:
            continue
        v3, v2 = mixed
        raise SnapshotRestoreRefusedError(
            Message(
                "Snapshot {snapshot} is not restored onto product {product}: {where} holds "
                "both Zarr v3 and v2 metadata, for example {v3_path} and {v2_path}. Finish or "
                "re-run the interrupted {upgrade} first. No Zarr document is written.",
                snapshot=snapshot_id,
                product=product,
                where=where,
                v3_path=v3,
                v2_path=v2,
                upgrade=_UPGRADE_COMMAND,
            ),
            snapshot_id=snapshot_id,
            nodes=tuple(sorted({posixpath.dirname(v3), posixpath.dirname(v2)})),
        )


def _same_json(left: bytes, right: bytes) -> bool:
    try:
        return _json(json.loads(left)) == _json(json.loads(right))
    except (ValueError, RecursionError):
        return False


def _attributes(document: MetadataDocument | None) -> dict[str, Any]:
    """Return the attributes of a `zarr.json` or `.zattrs`; none when it is absent or unparsed."""
    if document is None:
        return {}
    try:
        content = json.loads(document.raw)
    except (ValueError, RecursionError):
        return {}
    if posixpath.basename(document.path) == _V3_NODE:
        content = content.get("attributes") if isinstance(content, dict) else None
    return content if isinstance(content, dict) else {}


def _rewritten_keys(
    snapshot: Mapping[str, MetadataDocument], live: Mapping[str, MetadataDocument]
) -> tuple[KeyDigest, ...]:
    """Return each (node path, key, digest) whose value the snapshot holds differently from live.

    A key one side lacks counts as the removed digest. Equal canonical JSON counts as equal.
    """
    found: list[KeyDigest] = []
    for path in snapshot.keys() | live.keys():
        if posixpath.basename(path) not in {_V3_NODE, ".zattrs"}:
            continue
        held, current = _attributes(snapshot.get(path)), _attributes(live.get(path))
        for key in held.keys() | current.keys():
            wanted = value_digest(held[key]) if key in held else REMOVED_DIGEST
            now = value_digest(current[key]) if key in current else REMOVED_DIGEST
            if wanted != now:
                found.append((posixpath.dirname(path), key, wanted))
    return tuple(sorted(found))


def _images(documents: Mapping[str, MetadataDocument]) -> dict[str, bytes]:
    """Return the bytes of each group image after the restore, deepest group first, root last.

    An image keeps the snapshot's bytes when they parse as its rebuild from the snapshot's
    documents, or when it cannot be rebuilt. A stale image is replaced by its rebuild.
    """
    zarr_format = 3 if _V3_NODE in documents else 2
    images: dict[str, bytes] = {}
    for node in _imaged_groups(documents, zarr_format):
        path = posixpath.join(node, _V2_IMAGE if zarr_format == 2 else _V3_NODE)
        held = documents[path].raw
        try:
            rebuilt = _group_image(documents, node, zarr_format)
        except MigrationPlanError:
            rebuilt = None
        if rebuilt is not None and rebuilt.data is not None and not _same_json(rebuilt.data, held):
            images[path] = rebuilt.data
        else:
            images[path] = held
    return images


def _plan(
    product: str,
    snapshot_id: str,
    snapshot: Mapping[str, MetadataDocument],
    live_documents: Sequence[MetadataDocument],
) -> _RestorePlan:
    """Plan the writes and removals that make the live documents the snapshot's.

    Node documents go first in path order, then the group images, the root image last.

    Raises:
        SnapshotRestoreRefusedError: Either side holds both Zarr formats, or the data layout
            changed since the snapshot.
    """
    live = _zarr_documents(live_documents)
    _refuse_mixed_formats(product, snapshot_id, snapshot, live)
    _refuse_layout_changes(product, snapshot_id, snapshot, live)
    images = _images(snapshot)
    wanted = {path: document.raw for path, document in snapshot.items() if path not in images}
    wanted.update(images)
    documents = tuple(
        PlannedDocument(
            path=path,
            before=live[path].digest if path in live else None,
            after=metadata_document_digest(wanted[path]),
            data=wanted[path],
            image=path in images,
        )
        for path in (*sorted(wanted.keys() - images.keys()), *images)
        if path not in live or live[path].raw != wanted[path]
    )
    removed = tuple((path, live[path].digest) for path in sorted(live.keys() - wanted.keys()))
    return _RestorePlan(
        documents=documents, removed=removed, rewritten=_rewritten_keys(snapshot, live)
    )


def _read_snapshot(
    manager: ChunkManager, product: str, snapshot_id: str
) -> tuple[str, dict[str, MetadataDocument]]:
    """Return the resolved id and the Zarr documents of a snapshot, its blobs read and checked.

    Raises:
        SnapshotRestoreRefusedError: No snapshot of the product has that id, or it is malformed.
        ControlPlaneCorruptionError: A stored snapshot file does not match its id or does not parse.
    """
    try:
        snapshot = manager.read_snapshot(product, snapshot_id)
    except ControlPlaneCorruptionError:
        raise
    except ManifestError as exc:
        raise SnapshotRestoreRefusedError(
            Message(
                "Product {product} has no metadata snapshot {snapshot} ({error}). "
                "Nothing is written.",
                product=product,
                snapshot=snapshot_id,
                error=_error_text(exc),
            ),
            snapshot_id=snapshot_id,
        ) from exc
    documents = (
        MetadataDocument(
            path=entry.path,
            kind=entry.kind,
            raw=manager.read_metadata_blob(product, _blob_id(entry.digest)),
            digest=entry.digest,
        )
        for entry in snapshot.documents
        if entry.path.split("/", 1)[0] != CONTROL_DIRNAME
    )
    return snapshot.record.snapshot_id, _zarr_documents(documents)


def _report_plan(report: Callable[[str], None], plan: _RestorePlan, *, verb: str) -> None:
    for path, _digest in plan.removed:
        report(f"{verb} remove {path}")
    for item in plan.documents:
        report(f"{verb} write {item.path}{' (consolidated image)' if item.image else ''}")


def _unfinished_restore_runs(manager: ChunkManager, label: str) -> tuple[str, ...]:
    """Return the ids of the unfinished or unreadable restore runs of the product, sorted.

    A damaged run is not terminal, so it counts as unfinished. A product without a control
    plane has none.
    """
    if not manager.has_control_plane(label):
        return ()
    runs, unreadable = manager.scan_runs(product=label)
    found = {run.run_id for run in runs if not run.is_terminal}
    found.update(run_id for run_id, _error in unreadable)
    return tuple(sorted(run_id for run_id in found if run_id.startswith(_RUN_PREFIX)))


def _refuse_unfinished_restore(product: Product, snapshot_id: str, run_ids: Sequence[str]) -> None:
    """Refuse a restore that an unfinished restore run blocks, naming the abandon of each run.

    Raises:
        SnapshotRestoreRefusedError: Always.
    """
    uri = product.identity.product_uri.to_str()
    lines = [
        Message(
            "Product {product} holds unfinished snapshot restore run(s): {runs}. Nothing is "
            "written. To give up a run, abandon it:",
            product=product.label,
            runs=", ".join(run_ids),
        ),
        *(
            Message(
                "  {abandon}",
                abandon=Operation(
                    "abandon_run", target=uri, run_id=run_id, reason=Placeholder('"<reason>"')
                ),
            )
            for run_id in run_ids
        ),
    ]
    raise SnapshotRestoreRefusedError(Message.join("\n", lines), snapshot_id=snapshot_id)


def restore_snapshot_for_product(
    product: Product,
    snapshot_id: str,
    *,
    dry_run: bool = False,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
) -> SnapshotRestoreResult:
    """Put the Zarr metadata documents of one snapshot back onto the product, as one run.

    The run writes back each Zarr document whose bytes differ from the snapshot's and removes
    one the snapshot lacks. It never touches a chunk or a control document under `.firecube/`.
    A consolidated image keeps the snapshot's bytes unless they are stale; the run then writes
    its rebuild, the root image last. An image that cannot be rebuilt keeps the snapshot's bytes
    unchecked. The run holds the exclusive maintenance claim and takes a coherent snapshot
    before it writes; restoring that snapshot undoes the run. It plans again under the claim.
    It records an interruption as a failure; a rerun with the same id finishes the work.

    Args:
        product: The open product, from `open_product`.
        snapshot_id: The record id of the snapshot. The moving alias `latest` is refused: a
            run takes a snapshot itself, so a rerun would resolve another one.
        dry_run: Report the documents a run would write and remove; take no claim, write nothing.
        report: Receives progress and plan lines.
        warn: Receives each bookkeeping warning line, "Warning: " included.

    Returns:
        The outcome, the run, the before snapshot and the documents written and removed. A
        product that holds the snapshot's documents, with no claim and no unfinished restore
        run, returns before any claim and records no run.

    Raises:
        ProductLabelMismatchError: The store records another label. The call writes nothing.
        SnapshotRestoreRefusedError: The id is `latest`, the snapshot does not exist, the
            snapshot or the product holds both Zarr formats, the data layout changed since it
            was taken (a node added or removed, or its shape, chunks, codecs, data type or fill
            value changed), a real run finds no control plane, or an unfinished restore run
            with no claim remains; the refusal names `chunks runs abandon`. The call writes no
            Zarr document.
        ClaimConflictError: Another owner holds the exclusive maintenance claim.
        ExclusiveMaintenanceRefusedError: Other claims or unfinished runs exist.
        MetadataStateError: A document changed after the plan read it.
        ProductUnderMaintenanceError: The run lost its claim before a write.
    """
    label, manager = product.label, product.manager
    if snapshot_id == LATEST:
        raise SnapshotRestoreRefusedError(
            Message(
                "Snapshot {snapshot} names no fixed snapshot: a restore takes a snapshot "
                "itself, so a rerun would restore another one. Name a snapshot id as {list} "
                "prints it. Nothing is written.",
                snapshot=snapshot_id,
                list=_LIST_COMMAND,
            ),
            snapshot_id=snapshot_id,
        )
    fs = cast("StorageFilesystemFull", product.session.fs())
    check_product_label(fs, product.identity.control_root_uri, label)
    resolved, snapshot = _read_snapshot(manager, label, snapshot_id)
    plan = _plan(label, resolved, snapshot, manager.enumerate_metadata_documents(label))
    claims = manager.list_claims(product=label)
    unfinished = _unfinished_restore_runs(manager, label)
    if unfinished and not claims and not dry_run:
        _refuse_unfinished_restore(product, snapshot_id, unfinished)
    if not plan.documents and not plan.removed and not unfinished and not claims:
        report(f"product {label} holds the documents of snapshot {resolved}; nothing is written")
        return SnapshotRestoreResult(
            outcome="current",
            run_id=None,
            snapshot=resolved,
            before_snapshot=None,
            documents=(),
            removed=(),
        )
    if not manager.has_control_plane(label):
        message = Message(
            "the store of product {product} has no control plane; adopt it with {adopt} "
            "before restoring a snapshot",
            product=label,
            adopt=_ADOPT_COMMAND,
        )
        if not dry_run:
            raise SnapshotRestoreRefusedError(message, snapshot_id=snapshot_id)
        report(message)
    if dry_run:
        _report_plan(report, plan, verb="would")
        return SnapshotRestoreResult(
            outcome="dry-run",
            run_id=None,
            snapshot=resolved,
            before_snapshot=None,
            documents=tuple(item.path for item in plan.documents),
            removed=tuple(path for path, _digest in plan.removed),
        )
    return _restore_run(product, snapshot_id=resolved, snapshot=snapshot, report=report, warn=warn)


def _restore_run(
    product: Product,
    *,
    snapshot_id: str,
    snapshot: Mapping[str, MetadataDocument],
    report: Callable[[str], None],
    warn: Callable[[str], None],
) -> SnapshotRestoreResult:
    """Claim, record the start, take the before snapshot, plan again, write, record the outcome.

    The start is recorded before any write, so an abandon finds the run after a hard exit. The
    outcome event names the before snapshot; that snapshot's record names the run.
    It records an interruption as a failure too. Only just before the outcome does the run
    journal the keys it rewrote, for the replay of undone metadata revisions; a rerun never
    resumes a journal and plans afresh under a new run id.
    """
    label, manager = product.label, product.manager
    op = MAINTENANCE_OP_SNAPSHOT_RESTORE
    run_id = f"{_RUN_PREFIX}{uuid.uuid4()}"
    scope_meta: dict[str, Any] = {"run_kind": op, "snapshot": snapshot_id}
    started = False

    def record_failure(error: str) -> None:
        try:
            if not started:
                manager.record_maintenance_started(
                    product=label, run_id=run_id, op=op, scope_meta=scope_meta
                )
            manager.record_maintenance_failed(
                product=label, run_id=run_id, op=op, scope_meta=scope_meta, error=error
            )
        except Exception as exc:
            warn(
                Message(
                    "Warning: snapshot restore failure not recorded: {error}",
                    error=_error_text(exc),
                )
            )

    handle = manager.acquire_exclusive_maintenance(product=label, run_id=run_id)
    try:
        try:
            manager.record_maintenance_started(
                product=label, run_id=run_id, op=op, scope_meta=scope_meta
            )
            started = True
            before = manager.take_snapshot(
                label, run_id=run_id, trigger=_BEFORE_TRIGGER, consistency="coherent"
            )
            scope_meta.update(before_snapshot=before.snapshot_id)
            report(f"before snapshot {before.snapshot_id}")
            captured = _snapshot_documents(manager, label, before.snapshot_id)
            plan = _plan(label, snapshot_id, snapshot, captured)
            paths = {item.path for item in plan.documents} | {path for path, _ in plan.removed}
            scope_meta.update(
                documents=[item.path for item in plan.documents],
                removed=[path for path, _digest in plan.removed],
            )
            _report_plan(report, plan, verb="will")
            done: tuple[str, ...] = ()
            if paths:
                done = apply_metadata_plan(
                    target=open_metadata_target(session=product.session, manager=manager),
                    owner_id=run_id,
                    documents=plan.documents,
                    baseline={d.path: d.digest for d in captured if d.path not in paths},
                    remove=plan.removed,
                )
            scope_meta.update(documents_written=len(done))
            manager.write_run_journal(
                label, run_id, canonical_json_bytes(restore_journal(plan.rewritten))
            )
            manager.record_maintenance_completed(
                product=label, run_id=run_id, op=op, scope_meta=scope_meta
            )
        except BaseException as exc:
            record_failure(str(exc) or type(exc).__name__)
            raise
    finally:
        try:
            handle.release()
        except Exception as exc:
            warn(
                Message(
                    "Warning: claim {claim_domain} not released: {error}",
                    claim_domain=handle.info.domain,
                    error=_error_text(exc),
                )
            )
    removed = {path for path, _digest in plan.removed}
    report(f"restored snapshot {snapshot_id}: {len(done)} documents changed in run {run_id}")
    return SnapshotRestoreResult(
        outcome="restored" if done else "current",
        run_id=run_id,
        snapshot=snapshot_id,
        before_snapshot=before.snapshot_id,
        documents=tuple(path for path in done if path not in removed),
        removed=tuple(path for path in done if path in removed),
    )
