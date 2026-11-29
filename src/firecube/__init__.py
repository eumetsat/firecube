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

"""The public Python surface of Firecube.

Open a product with `open_product`, then act through the `Product` handle and its families.
Each name is the object its defining module defines. Names load on first access, so
`import firecube` imports no maintenance or ingestor module.
"""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

from firecube._version import VERSION

if TYPE_CHECKING:
    from firecube._product import (
        Product,
        ProductAdvise,
        ProductArchive,
        ProductCatalog,
        ProductChunkClaims,
        ProductChunkCompact,
        ProductChunkRuns,
        ProductChunks,
        ProductLocation,
        ProductParquet,
        ProductRelease,
        ProductSnapshot,
        ProductZarr,
        ProductZarrIndex,
        ProductZarrMetadata,
        list_products,
        open_product,
        restore_archive,
    )
    from firecube._product.advise import BatchSizeAdvice, ComplianceFinding, ComplianceReport
    from firecube._product.chunks import (
        CheckpointResult,
        CheckpointStatus,
        ChunkDeletionPlan,
        ChunkDeletionResult,
        ClaimClearResult,
        RunAbandonResult,
        SpanDeletionPlan,
        SpanDeletionResult,
        StaleClaimSweep,
        StaleRunSweep,
    )
    from firecube._product.parquet import ParquetConsolidation, ParquetFileIssue, ParquetValidation
    from firecube._product.zarr import ZarrValidation
    from firecube.core.archive.zip.backup_chain import ChainBackup
    from firecube.core.controlplane.metadata_snapshots import (
        Snapshot,
        SnapshotConsistency,
        SnapshotPlan,
        SnapshotPreview,
        SnapshotRecord,
    )
    from firecube.core.controlplane.releases import ReleaseVerification
    from firecube.core.controlplane.snapshot_diff import NodeDiff, SnapshotDiff
    from firecube.core.controlplane.types import (
        ClaimInfo,
        ResolvedIndexRecord,
        RunInfo,
        RunProducer,
        SpanInfo,
        UnfinishedRuns,
    )
    from firecube.core.discovery import DiscoveryRequest, SourceItem, discover
    from firecube.core.index_spec import (
        AxisSpec,
        IndexSpec,
        IntegerAxis,
        IrregularTimeAxis,
        RegularTimeAxis,
        TimeAxis,
    )
    from firecube.core.product.records import ProductRecords
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.uri import StorageUri
    from firecube.core.zarr._sealing_markers import ATTR_COORD_MANAGED, ATTR_PREALLOCATED
    from firecube.core.zarr.coord_consolidation import ConsolidationSummary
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
    from firecube.ingestor.runtime.index_record import IndexRebuildResult, IndexVerification
    from firecube.ingestor.runtime.preallocate import PreallocateDryRunGroup
    from firecube.ingestor.runtime.slot_plan import GroupSlotPlan
    from firecube.ingestor.templates.direct_zarr import ZarrArraySpec, ZarrGroupSpec
    from firecube.ingestor.types.context import IngestResult
    from firecube.maintenance.archive import (
        ArchiveCreatePlan,
        ArchiveCreateResult,
        ArchiveRestorePlan,
        ArchiveRestoreResult,
        ArchiveRestoreSource,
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
    )
    from firecube.maintenance.zarr.metadata import (
        AdoptionResult,
        AttributeVerdict,
        InstalledZarrMetadataRevision,
        MetadataConsolidationResult,
        SnapshotRestoreResult,
        ZarrMetadataRevisionResult,
        ZarrMetadataRevisionRun,
    )
    from firecube.maintenance.zarr.rechunk import RechunkResult
    from firecube.maintenance.zarr.upgrade import UpgradeResult

__version__ = VERSION
"""The installed Firecube version string."""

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
    "AxisSpec",
    "BatchSizeAdvice",
    "ChainBackup",
    "CheckpointResult",
    "CheckpointStatus",
    "ChunkDeletionPlan",
    "ChunkDeletionResult",
    "ClaimClearResult",
    "ClaimInfo",
    "ComplianceFinding",
    "ComplianceReport",
    "ConsolidationSummary",
    "DiscoveryRequest",
    "DtypeCodecs",
    "ExtentChange",
    "GroupSlotPlan",
    "Hours",
    "IndexRebuildResult",
    "IndexSpec",
    "IndexVerification",
    "IngestResult",
    "InstalledZarrMetadataRevision",
    "IntegerAxis",
    "IrregularTimeAxis",
    "KeyEncoding",
    "LayoutDifference",
    "LayoutProfile",
    "LayoutRule",
    "MetadataConsolidationResult",
    "MultiresConfig",
    "NodeDiff",
    "ObjectDiff",
    "ObjectVerification",
    "ParquetConsolidation",
    "ParquetFileIssue",
    "ParquetValidation",
    "PreallocateDryRunGroup",
    "PreallocateHost",
    "Product",
    "ProductAdvise",
    "ProductArchive",
    "ProductCatalog",
    "ProductChunkClaims",
    "ProductChunkCompact",
    "ProductChunkRuns",
    "ProductChunks",
    "ProductLocation",
    "ProductParquet",
    "ProductRecords",
    "ProductRelease",
    "ProductSnapshot",
    "ProductZarr",
    "ProductZarrIndex",
    "ProductZarrMetadata",
    "RechunkPlan",
    "RechunkResult",
    "RegularTimeAxis",
    "ReleaseCheck",
    "ReleaseCreateResult",
    "ReleaseDiff",
    "ReleaseExportResult",
    "ReleasePlan",
    "ReleaseRecord",
    "ReleaseVerification",
    "ResolvedIndexRecord",
    "RunAbandonResult",
    "RunInfo",
    "RunProducer",
    "Snapshot",
    "SnapshotConsistency",
    "SnapshotDiff",
    "SnapshotPlan",
    "SnapshotPreview",
    "SnapshotRecord",
    "SnapshotRestoreResult",
    "SourceItem",
    "SpanDeletionPlan",
    "SpanDeletionResult",
    "SpanInfo",
    "StaleClaimSweep",
    "StaleRunSweep",
    "StorageDriverConfig",
    "StorageUri",
    "StoredLayout",
    "TimeAxis",
    "UnfinishedRuns",
    "UpgradeResult",
    "ZarrArraySpec",
    "ZarrGroupSpec",
    "ZarrMetadataRevisionResult",
    "ZarrMetadataRevisionRun",
    "ZarrMultiresBuilder",
    "ZarrValidation",
    "__version__",
    "discover",
    "list_products",
    "load_zarr_metadata_revisions",
    "open_product",
    "restore_archive",
]

# Name to the module that defines it. A module is imported on the first access of its name.
_LAZY_TARGETS: dict[str, str] = {
    "ATTR_COORD_MANAGED": "firecube.core.zarr._sealing_markers",
    "ATTR_PREALLOCATED": "firecube.core.zarr._sealing_markers",
    "FULL_EXTENT": "firecube.core.zarr.layout",
    "STORED": "firecube.core.zarr.layout",
    "AdoptionResult": "firecube.maintenance.zarr.metadata",
    "ArchiveCreatePlan": "firecube.maintenance.archive",
    "ArchiveCreateResult": "firecube.maintenance.archive",
    "ArchiveRestorePlan": "firecube.maintenance.archive",
    "ArchiveRestoreResult": "firecube.maintenance.archive",
    "ArchiveRestoreSource": "firecube.maintenance.archive",
    "ArrayLayout": "firecube.core.zarr.layout",
    "AttributeVerdict": "firecube.maintenance.zarr.metadata",
    "AxisSpec": "firecube.core.index_spec",
    "BatchSizeAdvice": "firecube._product.advise",
    "ChainBackup": "firecube.core.archive.zip.backup_chain",
    "CheckpointResult": "firecube._product.chunks",
    "CheckpointStatus": "firecube._product.chunks",
    "ChunkDeletionPlan": "firecube._product.chunks",
    "ChunkDeletionResult": "firecube._product.chunks",
    "ClaimClearResult": "firecube._product.chunks",
    "ClaimInfo": "firecube.core.controlplane.types",
    "ComplianceFinding": "firecube._product.advise",
    "ComplianceReport": "firecube._product.advise",
    "ConsolidationSummary": "firecube.core.zarr.coord_consolidation",
    "DiscoveryRequest": "firecube.core.discovery",
    "DtypeCodecs": "firecube.core.zarr.layout",
    "ExtentChange": "firecube.maintenance.release",
    "GroupSlotPlan": "firecube.ingestor.runtime.slot_plan",
    "Hours": "firecube.core.zarr.layout",
    "IndexRebuildResult": "firecube.ingestor.runtime.index_record",
    "IndexSpec": "firecube.core.index_spec",
    "IndexVerification": "firecube.ingestor.runtime.index_record",
    "IngestResult": "firecube.ingestor.types.context",
    "InstalledZarrMetadataRevision": "firecube.maintenance.zarr.metadata",
    "IntegerAxis": "firecube.core.index_spec",
    "IrregularTimeAxis": "firecube.core.index_spec",
    "KeyEncoding": "firecube.core.zarr.layout",
    "LayoutDifference": "firecube.core.zarr.strict_compare",
    "LayoutProfile": "firecube.core.zarr.layout",
    "LayoutRule": "firecube.core.zarr.layout",
    "MetadataConsolidationResult": "firecube.maintenance.zarr.metadata",
    "MultiresConfig": "firecube.core.zarr.multires",
    "NodeDiff": "firecube.core.controlplane.snapshot_diff",
    "ObjectDiff": "firecube.maintenance.release",
    "ObjectVerification": "firecube.maintenance.release",
    "ParquetConsolidation": "firecube._product.parquet",
    "ParquetFileIssue": "firecube._product.parquet",
    "ParquetValidation": "firecube._product.parquet",
    "PreallocateDryRunGroup": "firecube.ingestor.runtime.preallocate",
    "PreallocateHost": "firecube.ingestor.contracts.interfaces",
    "Product": "firecube._product",
    "ProductAdvise": "firecube._product",
    "ProductArchive": "firecube._product",
    "ProductCatalog": "firecube._product",
    "ProductChunkClaims": "firecube._product",
    "ProductChunkCompact": "firecube._product",
    "ProductChunkRuns": "firecube._product",
    "ProductChunks": "firecube._product",
    "ProductLocation": "firecube._product",
    "ProductParquet": "firecube._product",
    "ProductRecords": "firecube.core.product.records",
    "ProductRelease": "firecube._product",
    "ProductSnapshot": "firecube._product",
    "ProductZarr": "firecube._product",
    "ProductZarrIndex": "firecube._product",
    "ProductZarrMetadata": "firecube._product",
    "RechunkPlan": "firecube.core.zarr.layout",
    "RechunkResult": "firecube.maintenance.zarr.rechunk",
    "RegularTimeAxis": "firecube.core.index_spec",
    "ReleaseCheck": "firecube.maintenance.release",
    "ReleaseCreateResult": "firecube.maintenance.release",
    "ReleaseDiff": "firecube.maintenance.release",
    "ReleaseExportResult": "firecube.maintenance.release",
    "ReleasePlan": "firecube.maintenance.release",
    "ReleaseRecord": "firecube.core.zarr.migration",
    "ReleaseVerification": "firecube.core.controlplane.releases",
    "ResolvedIndexRecord": "firecube.core.controlplane.types",
    "RunAbandonResult": "firecube._product.chunks",
    "RunInfo": "firecube.core.controlplane.types",
    "RunProducer": "firecube.core.controlplane.types",
    "Snapshot": "firecube.core.controlplane.metadata_snapshots",
    "SnapshotConsistency": "firecube.core.controlplane.metadata_snapshots",
    "SnapshotDiff": "firecube.core.controlplane.snapshot_diff",
    "SnapshotPlan": "firecube.core.controlplane.metadata_snapshots",
    "SnapshotPreview": "firecube.core.controlplane.metadata_snapshots",
    "SnapshotRecord": "firecube.core.controlplane.metadata_snapshots",
    "SnapshotRestoreResult": "firecube.maintenance.zarr.metadata",
    "SourceItem": "firecube.core.discovery",
    "SpanDeletionPlan": "firecube._product.chunks",
    "SpanDeletionResult": "firecube._product.chunks",
    "SpanInfo": "firecube.core.controlplane.types",
    "StaleClaimSweep": "firecube._product.chunks",
    "StaleRunSweep": "firecube._product.chunks",
    "StorageDriverConfig": "firecube.core.storage.driver_config",
    "StorageUri": "firecube.core.storage.uri",
    "StoredLayout": "firecube.core.zarr.strict_compare",
    "TimeAxis": "firecube.core.index_spec",
    "UnfinishedRuns": "firecube.core.controlplane.types",
    "UpgradeResult": "firecube.maintenance.zarr.upgrade",
    "ZarrArraySpec": "firecube.ingestor.templates.direct_zarr",
    "ZarrGroupSpec": "firecube.ingestor.templates.direct_zarr",
    "ZarrMetadataRevisionResult": "firecube.maintenance.zarr.metadata",
    "ZarrMetadataRevisionRun": "firecube.maintenance.zarr.metadata",
    "ZarrMultiresBuilder": "firecube.core.zarr.multires",
    "ZarrValidation": "firecube._product.zarr",
    "discover": "firecube.core.discovery",
    "list_products": "firecube._product",
    "load_zarr_metadata_revisions": "firecube.ingestor.registry.loader",
    "open_product": "firecube._product",
    "restore_archive": "firecube._product",
}


def __getattr__(name: str) -> Any:
    module_name = _LAZY_TARGETS.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(module_name), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(__all__)
