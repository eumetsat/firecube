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
Each name keeps the name of its defining module, with no alias. The module exports the
archive, adopt, Zarr metadata revision, upgrade, rechunk, release, snapshot, index,
preallocate, slot-plan, multires, Zarr metadata consolidation and time-coordinate
consolidation operations, with the request and result types their signatures use. It also exports
the two marker attribute names that `firecube zarr preallocate` stamps. It does not
re-export errors. Most are in `firecube.core.errors`; a few live in the runtime module
that raises them, such as `SlotWindowError` in `firecube.ingestor.runtime.preallocate`.
"""

from __future__ import annotations

from firecube.core.archive.zip.backup_chain import ChainBackup
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.metadata_snapshots import (
    SnapshotConsistency,
    SnapshotPlan,
    SnapshotPreview,
    SnapshotRecord,
    take_snapshot_for_product,
)
from firecube.core.controlplane.releases import ReleaseVerification
from firecube.core.product.identity import resolve_product_name
from firecube.core.product.open import Product, open_product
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
    ReleaseListing,
    ReleasePlan,
    create_release_for_product,
    diff_release_for_product,
    export_release_for_product,
    list_releases_for_product,
    open_release_store,
    read_release_for_product,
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
    "ChunkManager",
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
    "RechunkPlan",
    "RechunkResult",
    "ReleaseCheck",
    "ReleaseCreateResult",
    "ReleaseDiff",
    "ReleaseExportResult",
    "ReleaseListing",
    "ReleasePlan",
    "ReleaseVerification",
    "SnapshotConsistency",
    "SnapshotPlan",
    "SnapshotPreview",
    "SnapshotRecord",
    "SnapshotRestoreResult",
    "StorageDriverConfig",
    "StorageUri",
    "StoredLayout",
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
    "create_release_for_product",
    "diff_release_for_product",
    "export_release_for_product",
    "list_applied_zarr_metadata_revisions",
    "list_releases_for_product",
    "load_zarr_metadata_revisions",
    "open_product",
    "open_release_store",
    "plan_slots",
    "preallocate_product",
    "read_release_for_product",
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
