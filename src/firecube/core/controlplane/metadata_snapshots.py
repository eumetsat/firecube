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

"""Metadata snapshots of a product, kept under .firecube/metadata/.

A snapshot captures the exact bytes of every metadata document of a store,
never a chunk. Layout below .firecube/metadata/:

  blobs/sha256/<aa>/<hex>   the bytes of one document, keyed by their sha256
  manifests/<hex>.json      the path-sorted document list; <hex> hashes the file
  records/<hex>.json        one snapshot event; <hex> hashes the file
  refs/latest.json          the id of the newest record, published last

The newest record sorts last by ``taken_at``, then by id. With conditional writes the ref
moves only forward, by compare-and-swap; without them a take replaces it.

Blobs, manifests and records are created once and never rewritten. Records and
refs name other files by id, never by an absolute path. A record may name a digest
inventory under .firecube/releases/inventories/, taken with it. Only the ChunkManager
facade writes through the functions here; read-only previews also call
`latest_snapshot_id` and `plan_snapshot`. `take_snapshot_for_product` takes or
previews a snapshot of an open product; callers use it rather than the pieces.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, Final, Literal, cast, overload

from firecube.core.controlplane._content_addressed import (
    HEX_ID,
    create,
    makedirs,
    publish,
    read_verified,
    require_id,
    sha256_hex,
)
from firecube.core.controlplane.product_label import check_product_label
from firecube.core.controlplane.snapshot_diff import NodeDiff as NodeDiff
from firecube.core.controlplane.snapshot_diff import SnapshotDiff as SnapshotDiff
from firecube.core.controlplane.snapshot_diff import diff_snapshots as diff_snapshots
from firecube.core.controlplane.snapshot_inventory import take_paired_inventory
from firecube.core.controlplane.types import (
    BLOB_ALGORITHM,
    CONTROL_DIRNAME,
    METADATA_DIRNAME,
    Inventory,
    canonical_json_bytes,
)
from firecube.core.errors import ControlPlaneCorruptionError, ManifestError
from firecube.core.filesystem.protocol import (
    ConditionalWrite,
    PreconditionFailed,
    StorageFilesystemFull,
)
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.metadata_documents import (
    MetadataDocument,
    MetadataDocumentKind,
    enumerate_metadata_documents,
)

if TYPE_CHECKING:
    from firecube.core.product.open import Product

log = logging.getLogger(__name__)

SnapshotConsistency = Literal["observation", "coherent"]
"""How a snapshot was taken: ``observation`` on a live store, ``coherent`` under the exclusive claim."""

SNAPSHOT_SCHEMA_VERSION: Final = "v1"
LATEST: Final = "latest"
CONSISTENCY_OBSERVATION: Final = "observation"
CONSISTENCY_COHERENT: Final = "coherent"

BLOBS_DIRNAME: Final = "blobs"
MANIFESTS_DIRNAME: Final = "manifests"
RECORDS_DIRNAME: Final = "records"
REFS_DIRNAME: Final = "refs"
LATEST_REF_FILENAME: Final = "latest.json"
_REF_CAS_RETRIES: Final = 8

_CONSISTENCIES: Final = frozenset({CONSISTENCY_OBSERVATION, CONSISTENCY_COHERENT})
_CONTROL_KINDS: Final = frozenset(
    {
        MetadataDocumentKind.FIRECUBE_SCHEMA,
        MetadataDocumentKind.FIRECUBE_INDEX,
        MetadataDocumentKind.FIRECUBE_SLOT_INDEX,
    }
)
_INCLUDED_KINDS: Final = tuple(sorted(kind.value for kind in MetadataDocumentKind))


@dataclass(frozen=True)
class ManifestEntry:
    """One captured document in a manifest.

    Attributes:
        path: Store-relative path, ``/``-separated, without a leading slash.
        digest: ``sha256:<hex>`` of the document bytes; ``<hex>`` names its blob.
        size: Length of the document in bytes.
        kind: What the document is.
    """

    path: str
    digest: str
    size: int
    kind: MetadataDocumentKind


@dataclass(frozen=True)
class SnapshotRecord:
    """One snapshot event, as stored in ``records/<snapshot_id>.json``.

    Attributes:
        snapshot_id: The sha256 hex of the record file.
        parent: The id that ``refs/latest.json`` named when the snapshot was taken, or ``None``.
        manifest: The sha256 hex of the manifest file.
        run_id: The claim holder of a coherent snapshot; ``None`` for an observation.
        trigger: Why the snapshot was taken, as the caller named it.
        taken_at: Unix time in seconds when capture started.
        consistency: ``observation`` or ``coherent``.
        included_kinds: The document kinds the capture reads.
        inventory: The id of the digest inventory taken with the snapshot, or ``None``
            when the snapshot has none.
    """

    snapshot_id: str
    parent: str | None
    manifest: str
    run_id: str | None
    trigger: str
    taken_at: float
    consistency: SnapshotConsistency
    included_kinds: tuple[str, ...]
    inventory: str | None = None


@dataclass(frozen=True)
class Snapshot:
    """A snapshot record with its manifest entries.

    Attributes:
        record: The snapshot record.
        documents: The captured documents, sorted by path.
    """

    record: SnapshotRecord
    documents: tuple[ManifestEntry, ...]


def metadata_root(product_root: StorageUri) -> StorageUri:
    """Return the ``.firecube/metadata/`` directory of a product root."""
    return product_root.join(CONTROL_DIRNAME, METADATA_DIRNAME)


def _blob_uri(root: StorageUri, blob_id: str) -> StorageUri:
    return root.join(BLOBS_DIRNAME, BLOB_ALGORITHM, blob_id[:2], blob_id)


def _manifest_uri(root: StorageUri, manifest_id: str) -> StorageUri:
    return root.join(MANIFESTS_DIRNAME, f"{manifest_id}.json")


def _record_uri(root: StorageUri, snapshot_id: str) -> StorageUri:
    return root.join(RECORDS_DIRNAME, f"{snapshot_id}.json")


def _latest_uri(root: StorageUri) -> StorageUri:
    return root.join(REFS_DIRNAME, LATEST_REF_FILENAME)


def _load_json(data: bytes, uri: StorageUri) -> dict[str, Any]:
    try:
        content = json.loads(data)
    except (ValueError, RecursionError) as exc:
        raise ControlPlaneCorruptionError(f"{uri.to_str()} is not valid JSON: {exc}") from exc
    if not isinstance(content, dict):
        raise ControlPlaneCorruptionError(f"{uri.to_str()} is not a JSON object")
    if content.get("schema_version") != SNAPSHOT_SCHEMA_VERSION:
        raise ControlPlaneCorruptionError(
            f"Unsupported metadata snapshot schema version in {uri.to_str()}: "
            f"{content.get('schema_version')!r}"
        )
    return content


def write_blob(fs: StorageFilesystemFull, root: StorageUri, data: bytes) -> str:
    """Store *data* as a blob unless it exists, and return its sha256 hex."""
    blob_id = sha256_hex(data)
    create(fs, _blob_uri(root, blob_id), data)
    return blob_id


def read_blob(fs: StorageFilesystemFull, root: StorageUri, blob_id: str) -> bytes:
    """Return the bytes of a blob, refusing a missing blob or bytes that do not match its id."""
    blob_id = require_id(blob_id, what="blob")
    uri = _blob_uri(root, blob_id)
    try:
        return read_verified(fs, uri, blob_id)
    except FileNotFoundError as exc:
        raise ControlPlaneCorruptionError(f"metadata blob {uri.to_str()} is missing") from exc


def captured_documents(documents: Iterable[MetadataDocument]) -> list[MetadataDocument]:
    """Keep node documents and the control documents; drop any other ``.firecube/`` path."""
    prefix = f"{CONTROL_DIRNAME}/"
    return [
        document
        for document in documents
        if not document.path.startswith(prefix) or document.kind in _CONTROL_KINDS
    ]


def build_manifest(documents: Iterable[MetadataDocument]) -> tuple[ManifestEntry, ...]:
    """Return the manifest entries of *documents*, sorted by path."""
    entries = (
        ManifestEntry(path=doc.path, digest=doc.digest, size=len(doc.raw), kind=doc.kind)
        for doc in documents
    )
    return tuple(sorted(entries, key=lambda entry: entry.path))


def manifest_bytes(entries: Sequence[ManifestEntry]) -> bytes:
    """Return the canonical JSON bytes of a manifest; their sha256 hex is the manifest id."""
    return canonical_json_bytes(
        {
            "schema_version": SNAPSHOT_SCHEMA_VERSION,
            "documents": [
                {
                    "path": entry.path,
                    "digest": entry.digest,
                    "size": entry.size,
                    "kind": entry.kind.value,
                }
                for entry in entries
            ],
        }
    )


@dataclass(frozen=True)
class SnapshotPlan:
    """What taking a snapshot of the live documents would write.

    Attributes:
        parent: The id the new record would name as its parent, or ``None``.
        manifest: The sha256 hex of the manifest the documents make.
        documents: The number of documents the snapshot would capture.
        blobs: The number of distinct document contents; an existing blob is not rewritten.
        manifest_recorded: Whether a recorded snapshot names the manifest already, so
            no blob and no manifest would be written.
        inventory_objects: The number of objects the digest inventory would list, or
            ``None`` when the snapshot takes no inventory.
    """

    parent: str | None
    manifest: str
    documents: int
    blobs: int
    manifest_recorded: bool
    inventory_objects: int | None = None


def latest_snapshot_id(fs: StorageFilesystemFull, product_root: StorageUri) -> str | None:
    """Return the id ``refs/latest.json`` names, or ``None`` without it, as a take reads it.

    Reads only that ref, so a preflight refuses what `take_snapshot` would refuse.

    Raises:
        ControlPlaneCorruptionError: ``refs/latest.json`` does not parse or names no id.
    """
    return _read_latest_id(fs, metadata_root(product_root))


def plan_snapshot(
    fs: StorageFilesystemFull,
    product_root: StorageUri,
    documents: Sequence[MetadataDocument],
    *,
    records: Iterable[SnapshotRecord],
    inventory: Inventory | None = None,
) -> SnapshotPlan:
    """Plan a snapshot of *documents* against the recorded *records*; write nothing.

    *documents* are the captured documents, as `captured_documents` returns them.
    *inventory*, when given, is the digest inventory the snapshot would write.

    Raises:
        ControlPlaneCorruptionError: ``refs/latest.json`` does not parse or names no id.
    """
    parent = latest_snapshot_id(fs, product_root)
    manifest_id = sha256_hex(manifest_bytes(build_manifest(documents)))
    return SnapshotPlan(
        parent=parent,
        manifest=manifest_id,
        documents=len(documents),
        blobs=len({document.digest for document in documents}),
        manifest_recorded=any(record.manifest == manifest_id for record in records),
        inventory_objects=None if inventory is None else len(inventory.objects),
    )


@dataclass(frozen=True)
class SnapshotPreview:
    """The outcome of a dry-run snapshot take: what it would write, and the label state.

    Attributes:
        plan: What the snapshot would write.
        label_recorded: Whether the store records its product label already. A store
            without the stamp gets it from a real take.
    """

    plan: SnapshotPlan
    label_recorded: bool


@overload
def take_snapshot_for_product(
    product: Product,
    *,
    dry_run: Literal[False] = ...,
    trigger: str,
    consistency: SnapshotConsistency,
    inventory: bool = ...,
) -> SnapshotRecord: ...


@overload
def take_snapshot_for_product(
    product: Product,
    *,
    dry_run: Literal[True],
    trigger: str,
    consistency: SnapshotConsistency,
    inventory: bool = ...,
) -> SnapshotPreview: ...


def take_snapshot_for_product(
    product: Product,
    *,
    dry_run: bool = False,
    trigger: str,
    consistency: SnapshotConsistency,
    inventory: bool = False,
) -> SnapshotRecord | SnapshotPreview:
    """Snapshot the metadata documents of an open product, or preview the snapshot.

    Refuse a store that records another label before anything is read or written. A dry
    run returns the plan and writes nothing. A real run takes no maintenance claim and
    records the snapshot with no run id, so only an ``observation`` fits.

    A real run checks the label, then stamps it and upgrades an older layout before the
    capture. A refusal after the stamp leaves the stamp and any layout-upgrade writes. A
    refusal by the label check leaves nothing. See `take_snapshot` for what a refusal
    after the capture leaves.

    Args:
        product: The open product, bound to the label its store records.
        dry_run: Return a `SnapshotPreview` and write nothing.
        trigger: Why the snapshot is taken; a non-empty string stored in the record.
        consistency: ``observation``; a ``coherent`` snapshot needs a run id and is
            refused here.
        inventory: Also take a digest inventory, hashing every object in blocks, and name it
            in the record. It is exact only while no other writer runs. A dry run hashes too.

    Returns:
        The new `SnapshotRecord`, or the `SnapshotPreview` of a dry run.

    Raises:
        ValueError: *trigger* is empty, or *consistency* does not fit a snapshot with no run id.
        ProductLabelMismatchError: The store records another label.
        ManifestError: The label stamp, a run or claim record cannot be read, or the
            inventory is refused as `take_paired_inventory` refuses it. A dry run and a
            refused label check write nothing. A refusal after the stamp leaves the stamp
            and any layout-upgrade writes.
        ControlPlaneCorruptionError: ``refs/latest.json`` does not parse. A dry run writes
            nothing. A real run leaves the stamp, any layout-upgrade writes and what
            `take_snapshot` leaves.
    """
    _check_take(run_id=None, trigger=trigger, consistency=consistency)
    fs = cast(StorageFilesystemFull, product.session.fs())
    stamped = check_product_label(fs, product.identity.control_root_uri, product.label)
    manager = product.manager
    if not dry_run:
        return manager.take_snapshot(
            product.label,
            run_id=None,
            trigger=trigger,
            consistency=consistency,
            inventory=inventory,
        )
    capture = partial(manager.enumerate_metadata_documents, product.label)
    documents = capture()
    take = partial(manager.take_digest_inventory, product.label)
    taken = take_paired_inventory(documents, take, capture) if inventory else None
    plan = plan_snapshot(
        fs,
        product.identity.product_uri,
        documents,
        records=manager.list_snapshots(product.label),
        inventory=taken,
    )
    return SnapshotPreview(plan=plan, label_recorded=stamped is not None)


def _check_take(*, run_id: str | None, trigger: str, consistency: str) -> None:
    if consistency not in _CONSISTENCIES:
        raise ValueError(f"consistency must be 'observation' or 'coherent', not {consistency!r}")
    if not isinstance(trigger, str) or not trigger:
        raise ValueError("trigger must be a non-empty string")
    if consistency == CONSISTENCY_OBSERVATION and run_id is not None:
        raise ValueError("an observation snapshot records no run id; pass run_id=None")
    if consistency == CONSISTENCY_COHERENT and (not isinstance(run_id, str) or not run_id):
        raise ValueError("a coherent snapshot needs the run id that holds the exclusive claim")


def _read_latest_id(fs: StorageFilesystemFull, root: StorageUri) -> str | None:
    uri = _latest_uri(root)
    try:
        data = fs.read_bytes(uri)
    except FileNotFoundError:
        return None
    return _latest_id_of(data, uri)


def _latest_id_of(data: bytes, uri: StorageUri) -> str:
    """Return the snapshot id that the ref bytes *data* name.

    Raises:
        ControlPlaneCorruptionError: The bytes do not parse or name no id.
    """
    snapshot_id = _load_json(data, uri).get("snapshot")
    if not isinstance(snapshot_id, str) or not HEX_ID.fullmatch(snapshot_id):
        raise ControlPlaneCorruptionError(f"{uri.to_str()} names no snapshot id")
    return snapshot_id


def _ref_sorts_before(
    fs: StorageFilesystemFull, root: StorageUri, ref_id: str, own: SnapshotRecord
) -> bool:
    """Tell whether the snapshot *ref_id* sorts before *own* by ``taken_at``, then by id.

    A record that is missing, does not verify or does not parse sorts first; a warning names it.

    Raises:
        OSError: Reading the record failed other than by a missing file.
    """
    if ref_id == own.snapshot_id:
        return False
    uri = _record_uri(root, ref_id)
    try:
        held = _record_from_payload(ref_id, _load_json(read_verified(fs, uri, ref_id), uri), uri)
    except FileNotFoundError:
        log.warning("Replacing refs/latest.json: it names the missing record %s", uri.to_str())
        return True
    except ControlPlaneCorruptionError as exc:
        log.warning("Replacing refs/latest.json: it names a damaged record: %s", exc)
        return True
    return (held.taken_at, held.snapshot_id) < (own.taken_at, own.snapshot_id)


def _publish_latest(fs: StorageFilesystemFull, root: StorageUri, own: SnapshotRecord) -> None:
    """Point ``refs/latest.json`` at *own* unless it names a snapshot that sorts after it.

    With `ConditionalWrite`, create the ref or swap the bytes read, deciding again after a
    refused swap. Without it, replace the ref.

    Raises:
        OSError: The record the ref names cannot be read; the ref is kept.
        ControlPlaneCorruptionError: The ref does not parse; it is kept.
        ManifestError: The ref changed under every attempt.
    """
    uri = _latest_uri(root)
    data = canonical_json_bytes(
        {"schema_version": SNAPSHOT_SCHEMA_VERSION, "snapshot": own.snapshot_id}
    )
    if ConditionalWrite not in fs.capabilities():
        publish(fs, uri, data)
        return
    makedirs(fs, uri.parent())
    writes = cast(ConditionalWrite, fs)
    for _ in range(_REF_CAS_RETRIES):
        try:
            raw, validator = writes.read_snapshot(uri)
        except FileNotFoundError:
            raw, validator = None, None
        if raw is not None and not _ref_sorts_before(fs, root, _latest_id_of(raw, uri), own):
            return
        try:
            if validator is None:
                writes.create_if_absent(uri, data)
            else:
                writes.compare_replace(uri, validator, data)
        except (FileExistsError, PreconditionFailed):
            continue
        return
    raise ManifestError(f"{uri.to_str()} kept changing under its writer")


def take_snapshot(
    fs: StorageFilesystemFull,
    product_root: StorageUri,
    *,
    run_id: str | None,
    trigger: str,
    consistency: SnapshotConsistency,
    verify_holder: Callable[[], None],
    take_inventory: Callable[[], Inventory] | None = None,
    write_inventory: Callable[[Inventory], str] | None = None,
) -> SnapshotRecord:
    """Capture the store's metadata documents, write a record and publish it as the latest.

    A coherent snapshot calls *verify_holder* before and after the capture, so a refusal
    writes nothing. Blobs and a manifest that already exist are not rewritten.

    *take_inventory* pairs an inventory with the capture, as `take_paired_inventory` does,
    before the second holder check. *write_inventory* writes it before the record names it.

    The ref keeps a snapshot that sorts after the new record; `_publish_latest` decides.

    This function stamps no label; the caller does. A refusal before the blobs are written
    leaves nothing here. Once the blobs are written, a refusal leaves the blobs and the
    manifest, the inventory when *write_inventory* completed, and the record when it was
    created. A failed *write_inventory* leaves the blobs and the manifest, and no record.

    Raises:
        ValueError: The arguments do not fit *consistency*, or one inventory callable comes alone.
            Nothing is written.
        ManifestError: The inventory is refused, or a holder check fails; nothing is written.
            Or the ref changed under every publication attempt, after the record is written.
        ControlPlaneCorruptionError: ``refs/latest.json`` does not parse. At the start of the
            take, nothing is written. At publication, the blobs, the manifest, the inventory
            when one was asked for, and the record are written, and the ref is kept.
        OSError: The record the ref names cannot be read. The new record is written, and
            the ref is kept.
    """
    if (take_inventory is None) != (write_inventory is None):
        raise ValueError("take_inventory and write_inventory are given together or not at all")
    _check_take(run_id=run_id, trigger=trigger, consistency=consistency)
    coherent = consistency == CONSISTENCY_COHERENT
    if coherent:
        verify_holder()
    taken_at = time.time()
    documents = captured_documents(enumerate_metadata_documents(fs, product_root))
    inventory = None
    if take_inventory is not None:
        inventory = take_paired_inventory(
            documents,
            take_inventory,
            lambda: captured_documents(enumerate_metadata_documents(fs, product_root)),
        )
    if coherent:
        verify_holder()

    root = metadata_root(product_root)
    parent = _read_latest_id(fs, root)
    manifest_raw = manifest_bytes(build_manifest(documents))
    manifest_id = sha256_hex(manifest_raw)
    manifest_uri = _manifest_uri(root, manifest_id)
    # A manifest is written after all its blobs and nothing deletes a blob.
    if not fs.exists(manifest_uri):
        for raw in {document.digest: document.raw for document in documents}.values():
            write_blob(fs, root, raw)
        create(fs, manifest_uri, manifest_raw)

    payload: dict[str, Any] = {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "parent": parent,
        "manifest": manifest_id,
        "run_id": run_id,
        "trigger": trigger,
        "taken_at": taken_at,
        "consistency": consistency,
        "scope": {"included_kinds": list(_INCLUDED_KINDS)},
    }
    if inventory is not None and write_inventory is not None:
        payload["inventory"] = write_inventory(inventory)
    record_raw = canonical_json_bytes(payload)
    snapshot_id = sha256_hex(record_raw)
    create(fs, _record_uri(root, snapshot_id), record_raw)
    record = _record_from_payload(snapshot_id, payload, _record_uri(root, snapshot_id))
    _publish_latest(fs, root, record)
    return record


def _record_from_payload(
    snapshot_id: str, payload: Mapping[str, Any], uri: StorageUri
) -> SnapshotRecord:
    try:
        parent = payload["parent"]
        run_id = payload["run_id"]
        consistency = payload["consistency"]
        if consistency not in _CONSISTENCIES:
            raise ValueError(f"consistency {consistency!r}")
        # Only an absent key means no inventory; a present value must be an id.
        inventory = None
        if "inventory" in payload:
            inventory = require_id(payload["inventory"], what="inventory")
        return SnapshotRecord(
            snapshot_id=snapshot_id,
            parent=None if parent is None else require_id(parent, what="snapshot"),
            manifest=require_id(payload["manifest"], what="manifest"),
            run_id=None if run_id is None else str(run_id),
            trigger=str(payload["trigger"]),
            taken_at=float(payload["taken_at"]),
            consistency=consistency,
            included_kinds=tuple(str(kind) for kind in payload["scope"]["included_kinds"]),
            inventory=inventory,
        )
    except (KeyError, TypeError, ValueError, ManifestError) as exc:
        raise ControlPlaneCorruptionError(
            f"{uri.to_str()} is not a snapshot record: {exc}"
        ) from exc


def resolve_snapshot_id(fs: StorageFilesystemFull, root: StorageUri, snapshot_id: str) -> str:
    """Return the record id that *snapshot_id* names; ``latest`` reads ``refs/latest.json``.

    Raises:
        ManifestError: The id is malformed, or ``latest`` is asked of a product with no snapshot.
    """
    if snapshot_id != LATEST:
        return require_id(snapshot_id, what="snapshot")
    latest_id = _read_latest_id(fs, root)
    if latest_id is None:
        raise ManifestError(f"no metadata snapshot exists under {root.to_str()}")
    return latest_id


def read_record(fs: StorageFilesystemFull, root: StorageUri, snapshot_id: str) -> SnapshotRecord:
    """Read and verify one snapshot record.

    Raises:
        ManifestError: No record has that id.
        ControlPlaneCorruptionError: The record does not match its id or does not parse.
    """
    snapshot_id = resolve_snapshot_id(fs, root, snapshot_id)
    uri = _record_uri(root, snapshot_id)
    try:
        data = read_verified(fs, uri, snapshot_id)
    except FileNotFoundError as exc:
        raise ManifestError(f"no metadata snapshot {snapshot_id} under {root.to_str()}") from exc
    return _record_from_payload(snapshot_id, _load_json(data, uri), uri)


def _read_manifest(
    fs: StorageFilesystemFull, root: StorageUri, manifest_id: str
) -> tuple[ManifestEntry, ...]:
    uri = _manifest_uri(root, manifest_id)
    try:
        content = _load_json(read_verified(fs, uri, manifest_id), uri)
    except FileNotFoundError as exc:
        raise ControlPlaneCorruptionError(f"metadata manifest {uri.to_str()} is missing") from exc
    try:
        return tuple(
            ManifestEntry(
                path=str(item["path"]),
                digest=str(item["digest"]),
                size=int(item["size"]),
                kind=MetadataDocumentKind(item["kind"]),
            )
            for item in content["documents"]
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ControlPlaneCorruptionError(f"{uri.to_str()} is not a manifest: {exc}") from exc


def read_snapshot(fs: StorageFilesystemFull, root: StorageUri, snapshot_id: str) -> Snapshot:
    """Read one snapshot record and its manifest entries."""
    record = read_record(fs, root, snapshot_id)
    return Snapshot(record=record, documents=_read_manifest(fs, root, record.manifest))


def list_records(fs: StorageFilesystemFull, root: StorageUri) -> list[SnapshotRecord]:
    """Read every snapshot record, sorted by ``taken_at`` and then by id."""
    records_dir = root.join(RECORDS_DIRNAME)
    if not fs.exists(records_dir):
        return []
    records: list[SnapshotRecord] = []
    for uri in fs.find(records_dir):
        name = uri.path.rstrip("/").rpartition("/")[2]
        stem, _, suffix = name.rpartition(".")
        # Anything else is an interrupted local write's temporary.
        if suffix == "json" and HEX_ID.fullmatch(stem):
            records.append(read_record(fs, root, stem))
    return sorted(records, key=lambda record: (record.taken_at, record.snapshot_id))
