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

"""Public operations on a finished Firecube product.

Open a product with `open_product`, then pass the `Product` handle to an operation.
Each name keeps the name of its defining module, with no alias. `open_product` is defined
here: it opens the product as the core does and binds the reader of metadata revision runs. The module exports the
archive, adopt, Zarr metadata revision, upgrade, rechunk, release, snapshot, index,
preallocate, slot-plan, multires, Zarr metadata consolidation and time-coordinate
consolidation operations, with the request and result types their signatures use. It exports
`ProductRecords`, the read view that `Product.records` returns, and the record types it
answers with. It also exports the two marker attribute names that
`firecube zarr preallocate` stamps. It does not
re-export errors. Most are in `firecube.core.errors`; a few live in the runtime module
that raises them, such as `SlotWindowError` in `firecube.ingestor.runtime.preallocate`.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager

from firecube.core.archive.zip.backup_chain import ChainBackup
from firecube.core.controlplane.metadata_snapshots import (
    Snapshot,
    SnapshotConsistency,
    SnapshotPlan,
    SnapshotPreview,
    SnapshotRecord,
    take_snapshot_for_product,
)
from firecube.core.controlplane.releases import ReleaseVerification
from firecube.core.controlplane.types import (
    ClaimInfo,
    RunInfo,
    RunProducer,
    SpanInfo,
    UnfinishedRuns,
)
from firecube.core.product.identity import resolve_product_name
from firecube.core.product.open import Product
from firecube.core.product.open import open_product as _open_product
from firecube.core.product.records import ProductRecords
from firecube.core.runtime import resolve_slot_window, resolve_storage_config
from firecube.core.storage.driver_config import StorageDriverConfig
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr._sealing_markers import ATTR_COORD_MANAGED, ATTR_PREALLOCATED
from firecube.core.zarr.coord_consolidation import ConsolidationSummary, consolidate_time_coords
from firecube.core.zarr.layout import (
    FULL_EXTENT,
    STORED,
    ArrayLayout,
    DtypeCodecs,
    Hours,
    KeyEncoding,
    LayoutProfile,
    LayoutRule,
    RechunkPlan,
)
from firecube.core.zarr.migration import ReleaseRecord
from firecube.core.zarr.multires import MultiresConfig, ZarrMultiresBuilder
from firecube.core.zarr.strict_compare import LayoutDifference, StoredLayout
from firecube.ingestor.contracts.interfaces import PreallocateHost
from firecube.ingestor.registry.loader import load_zarr_metadata_revisions
from firecube.ingestor.runtime.index_record import (
    IndexRebuildResult,
    IndexVerification,
    rebuild_index_record,
    verify_index_record,
)
from firecube.ingestor.runtime.preallocate import PreallocateDryRunGroup, preallocate_product
from firecube.ingestor.runtime.slot_plan import GroupSlotPlan, plan_slots
from firecube.maintenance.archive import (
    ArchiveCreatePlan,
    ArchiveCreateResult,
    ArchiveRestorePlan,
    ArchiveRestoreResult,
    ArchiveRestoreSource,
    create_archive,
    read_restore_source,
    restore_archive,
    restore_label,
)
from firecube.maintenance.release import (
    ExtentChange,
    ObjectDiff,
    ObjectVerification,
    ReleaseCheck,
    ReleaseCreateResult,
    ReleaseDiff,
    ReleaseExportResult,
    ReleasePlan,
    create_release_for_product,
    diff_release_for_product,
    export_release_for_product,
    open_release_store,
    verify_release_for_product,
)
from firecube.maintenance.zarr.metadata import (
    AdoptionResult,
    AttributeVerdict,
    InstalledZarrMetadataRevision,
    MetadataConsolidationResult,
    SnapshotRestoreResult,
    ZarrMetadataRevisionResult,
    ZarrMetadataRevisionRun,
    adopt_product,
    apply_ad_hoc_zarr_metadata_revision,
    apply_zarr_metadata_revision,
    consolidate_zarr_metadata,
    list_applied_zarr_metadata_revisions,
    restore_snapshot_for_product,
)
from firecube.maintenance.zarr.rechunk import RechunkResult, rechunk_product
from firecube.maintenance.zarr.upgrade import UpgradeResult, upgrade_product


def _read_revisions(product: Product, mark_undone: bool) -> tuple[ZarrMetadataRevisionRun, ...]:
    """Read the metadata revision runs of `product`; the reader that `open_product` binds."""
    return list_applied_zarr_metadata_revisions(product, mark_undone=mark_undone)


@contextmanager
def open_product(
    target: StorageUri | str,
    *,
    format: str,
    driver: StorageDriverConfig | None = None,
    product_name: str | None = None,
    require_label: bool = True,
) -> Iterator[Product]:
    """Open the product at `target` and yield its handle for the block.

    The store's recorded label is read before the handle exists, so a refusal writes
    nothing. When the block ends, also on an exception, the manager the handle built is
    closed. No storage setting is resolved from the process environment, and nothing is
    exported to it. The handle's `records` can list the applied metadata revisions.

    Args:
        target: The product URI. A string is parsed as a `StorageUri`.
        format: The product format, one of `zarr`, `parquet` or `tensogram`.
        driver: The storage driver settings. `None` uses the defaults: `fsspec`, no
            endpoint, no credentials.
        product_name: The label the caller expects. A store that records another
            label is refused. A store that records none opens under this label.
        require_label: Refuse a store that records no label. When `False`, such a
            store opens under `product_name`, else under the normalised URI.

    Yields:
        The handle of the open product.

    Raises:
        ValueError: `target` is not a storage URI, `format` is unknown, or
            `product_name` is empty.
        ProductLabelMissingError: The store records no label and `require_label` is set.
        ProductLabelMismatchError: The store records a label other than `product_name`.
        ManifestError: The stamp or a control-plane record cannot be read.
        ProductLabelConflictError: An unstamped store's records name several labels.
    """
    with _open_product(
        target,
        format=format,
        driver=driver,
        product_name=product_name,
        require_label=require_label,
        revisions_reader=_read_revisions,
    ) as product:
        yield product


def create_ingestor[Ingestor](
    product: Product, ingestor_cls: Callable[..., Ingestor], *, with_control_plane: bool
) -> Ingestor:
    """Build a plugin ingestor, bound to the control plane of `product` on request.

    The call builds the control plane of `product` either way, so the product closes it.

    Args:
        product: The open product, from `open_product`.
        ingestor_cls: The plugin's ingestor class.
        with_control_plane: Pass the product's control plane to the ingestor, as source
            discovery needs it. `False` builds the ingestor with no argument.
    """
    manager = product.manager
    if with_control_plane:
        return ingestor_cls(chunk_manager=manager)
    return ingestor_cls()


__all__ = [
    "ATTR_COORD_MANAGED",
    "ATTR_PREALLOCATED",
    "FULL_EXTENT",
    "STORED",
    "AdoptionResult",
    "ArchiveCreatePlan",
    "ArchiveCreateResult",
    "ArchiveRestorePlan",
    "ArchiveRestoreResult",
    "ArchiveRestoreSource",
    "ArrayLayout",
    "AttributeVerdict",
    "ChainBackup",
    "ClaimInfo",
    "ConsolidationSummary",
    "DtypeCodecs",
    "ExtentChange",
    "GroupSlotPlan",
    "Hours",
    "IndexRebuildResult",
    "IndexVerification",
    "InstalledZarrMetadataRevision",
    "KeyEncoding",
    "LayoutDifference",
    "LayoutProfile",
    "LayoutRule",
    "MetadataConsolidationResult",
    "MultiresConfig",
    "ObjectDiff",
    "ObjectVerification",
    "PreallocateDryRunGroup",
    "PreallocateHost",
    "Product",
    "ProductRecords",
    "RechunkPlan",
    "RechunkResult",
    "ReleaseCheck",
    "ReleaseCreateResult",
    "ReleaseDiff",
    "ReleaseExportResult",
    "ReleasePlan",
    "ReleaseRecord",
    "ReleaseVerification",
    "RunInfo",
    "RunProducer",
    "Snapshot",
    "SnapshotConsistency",
    "SnapshotPlan",
    "SnapshotPreview",
    "SnapshotRecord",
    "SnapshotRestoreResult",
    "SpanInfo",
    "StorageDriverConfig",
    "StorageUri",
    "StoredLayout",
    "UnfinishedRuns",
    "UpgradeResult",
    "ZarrMetadataRevisionResult",
    "ZarrMetadataRevisionRun",
    "ZarrMultiresBuilder",
    "adopt_product",
    "apply_ad_hoc_zarr_metadata_revision",
    "apply_zarr_metadata_revision",
    "consolidate_time_coords",
    "consolidate_zarr_metadata",
    "create_archive",
    "create_ingestor",
    "create_release_for_product",
    "diff_release_for_product",
    "export_release_for_product",
    "load_zarr_metadata_revisions",
    "open_product",
    "open_release_store",
    "plan_slots",
    "preallocate_product",
    "read_restore_source",
    "rebuild_index_record",
    "rechunk_product",
    "resolve_product_name",
    "resolve_slot_window",
    "resolve_storage_config",
    "restore_archive",
    "restore_label",
    "restore_snapshot_for_product",
    "take_snapshot_for_product",
    "upgrade_product",
    "verify_index_record",
    "verify_release_for_product",
]
