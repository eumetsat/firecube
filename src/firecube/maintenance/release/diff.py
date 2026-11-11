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

"""Compare a release with the live cube or with another release, writing nothing."""

from __future__ import annotations

import json
import posixpath
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

from firecube.core.controlplane.metadata_snapshots import (
    ManifestEntry,
    Snapshot,
    SnapshotDiff,
    SnapshotRecord,
    build_manifest,
    diff_snapshots,
)
from firecube.core.controlplane.types import BLOB_ALGORITHM, Inventory, InventoryObject
from firecube.core.zarr.metadata_documents import MetadataDocumentKind
from firecube.maintenance.release.records import applied_metadata_revisions

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.core.zarr.migration import AppliedMetadataRevision

LIVE_SIDE: Final = "live"
"""The snapshot id the live side of a diff carries; it names no stored snapshot."""

_ARRAY_KINDS: Final = frozenset({MetadataDocumentKind.V3_ARRAY, MetadataDocumentKind.V2_ARRAY})
_DIGEST_PREFIX: Final = f"{BLOB_ALGORITHM}:"
NO_LIVE_INVENTORY: Final = "the live cube has no inventory"
MIXED_INVENTORIES: Final = "the two inventories record different kinds of object identity"


@dataclass(frozen=True)
class ExtentChange:
    """The shape of one array on each side of a release diff.

    Attributes:
        path: The array's node path, `""` for the root.
        before: The shape on the earlier side, or `None` when the array is absent there.
        after: The shape on the later side, or `None` when the array is absent there.
    """

    path: str
    before: tuple[int, ...] | None
    after: tuple[int, ...] | None


@dataclass(frozen=True)
class ObjectDiff:
    """The data objects two inventories differ in, by product-relative key.

    Attributes:
        added: Keys only the later inventory lists.
        removed: Keys only the earlier inventory lists.
        changed: Keys both list with a different size, digest or version.
    """

    added: tuple[str, ...]
    removed: tuple[str, ...]
    changed: tuple[str, ...]


@dataclass(frozen=True)
class ReleaseDiff:
    """What differs between a release and the live cube, or between two releases.

    Attributes:
        before: The version of the earlier release.
        after: The version of the later release, or `None` when the later side is the live cube.
        metadata: The metadata documents that differ; the live side carries the id `"live"`.
        revisions_added: Metadata revisions the later side applied and the earlier did not.
        revisions_removed: Metadata revisions the earlier side applied and the later did not.
        extent: The arrays whose shape differs, or that only one side holds, sorted by path.
        objects: The data objects that differ, or `None` when they were not compared.
        objects_not_compared: Why `objects` is `None`, or `None` when they were compared.
    """

    before: str
    after: str | None
    metadata: SnapshotDiff
    revisions_added: tuple[AppliedMetadataRevision, ...]
    revisions_removed: tuple[AppliedMetadataRevision, ...]
    extent: tuple[ExtentChange, ...]
    objects: ObjectDiff | None
    objects_not_compared: str | None


def _blob_id(entry: ManifestEntry) -> str:
    return entry.digest.removeprefix(_DIGEST_PREFIX)


def _shape(raw: bytes) -> tuple[int, ...] | None:
    """Return the `shape` of an array document, or `None` when the document has none."""
    try:
        shape = json.loads(raw)["shape"]
        return tuple(int(size) for size in shape)
    except (ValueError, KeyError, TypeError, RecursionError):
        return None


def _extent(
    before: Snapshot, after: Snapshot, read: Callable[[str], bytes]
) -> tuple[ExtentChange, ...]:
    """List the arrays whose shape differs; an unparsable array document counts as absent."""

    def arrays(snapshot: Snapshot) -> dict[str, ManifestEntry]:
        return {
            posixpath.dirname(entry.path): entry
            for entry in snapshot.documents
            if entry.kind in _ARRAY_KINDS
        }

    def shape_of(entry: ManifestEntry | None) -> tuple[int, ...] | None:
        return None if entry is None else _shape(read(_blob_id(entry)))

    old, new = arrays(before), arrays(after)
    changes: list[ExtentChange] = []
    for path in sorted(old.keys() | new.keys()):
        first, second = old.get(path), new.get(path)
        if first is not None and second is not None and first.digest == second.digest:
            continue
        shapes = shape_of(first), shape_of(second)
        if shapes[0] != shapes[1]:
            changes.append(ExtentChange(path=path, before=shapes[0], after=shapes[1]))
    return tuple(changes)


def _identity(item: InventoryObject) -> tuple[int, str | None, str | None, bool]:
    return item.size, item.digest, item.version_id, item.delete_marker


def _compare_inventories(before: Inventory, after: Inventory) -> ObjectDiff:
    # A delete marker means the key holds no object, so it is absent, not a changed object.
    old = {item.key: item for item in before.objects if not item.delete_marker}
    new = {item.key: item for item in after.objects if not item.delete_marker}
    return ObjectDiff(
        added=tuple(sorted(new.keys() - old.keys())),
        removed=tuple(sorted(old.keys() - new.keys())),
        changed=tuple(
            sorted(
                key for key in old.keys() & new.keys() if _identity(old[key]) != _identity(new[key])
            )
        ),
    )


def _live_snapshot(product: Product) -> tuple[Snapshot, dict[str, bytes]]:
    """Observe the live metadata documents as an in-memory snapshot, with its blobs by id."""
    documents = product.manager.enumerate_metadata_documents(product.label)
    held = {document.digest.removeprefix(_DIGEST_PREFIX): document.raw for document in documents}
    record = SnapshotRecord(
        snapshot_id=LIVE_SIDE,
        parent=None,
        manifest=LIVE_SIDE,
        run_id=None,
        trigger=LIVE_SIDE,
        taken_at=0.0,
        consistency="observation",
        included_kinds=(),
    )
    return Snapshot(record=record, documents=build_manifest(documents)), held


def diff_release_for_product(
    product: Product, before: str, after: str | None = None
) -> ReleaseDiff:
    """Compare release `before` with the live cube, or with release `after`.

    The call reads the release records, their snapshots and inventories and, for the live
    side, the metadata documents. It writes nothing, takes no claim and hashes no data.
    The live side carries no inventory, so its data objects are not compared.

    Args:
        product: The open product, from `open_product`.
        before: The release to compare from.
        after: The release to compare to; `None` names the live cube.

    Raises:
        ReleaseNotFoundError: A named release does not exist.
        ManifestError: A release's snapshot or inventory is missing.
        ControlPlaneCorruptionError: A stored record, snapshot or inventory is malformed.
        MigrationRefusedError: A metadata revision run or its journal cannot be read.
    """
    manager, label = product.manager, product.label
    first = manager.read_release(label, before)
    second = None if after is None else manager.read_release(label, after)
    old_snapshot = manager.read_snapshot(label, first.snapshot)

    held: dict[str, bytes] = {}

    def read(blob_id: str) -> bytes:
        if blob_id in held:
            return held[blob_id]
        return manager.read_metadata_blob(label, blob_id)

    if second is None:
        new_snapshot, live_blobs = _live_snapshot(product)
        held.update(live_blobs)
        revisions_after = applied_metadata_revisions(product)
    else:
        new_snapshot = manager.read_snapshot(label, second.snapshot)
        revisions_after = second.metadata_revisions

    objects: ObjectDiff | None = None
    reason: str | None = NO_LIVE_INVENTORY
    if second is not None:
        old_inventory = manager.read_inventory(label, first.inventory)
        new_inventory = manager.read_inventory(label, second.inventory)
        if old_inventory.kind == new_inventory.kind:
            objects, reason = _compare_inventories(old_inventory, new_inventory), None
        else:
            reason = MIXED_INVENTORIES

    revisions_before = first.metadata_revisions
    return ReleaseDiff(
        before=first.version,
        after=None if second is None else second.version,
        metadata=diff_snapshots(old_snapshot, new_snapshot, read),
        revisions_added=tuple(r for r in revisions_after if r not in revisions_before),
        revisions_removed=tuple(r for r in revisions_before if r not in revisions_after),
        extent=_extent(old_snapshot, new_snapshot, read),
        objects=objects,
        objects_not_compared=reason,
    )
