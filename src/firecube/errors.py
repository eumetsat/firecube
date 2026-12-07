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

"""The errors that the public methods of Firecube document, importable from one module.

Each name is the class its defining module defines, so `except` clauses match across modules.
All of them derive from `FirecubeError`. The classes load on first access.
"""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from firecube._api.advise import (
        GroupNotFoundError,
        NotAGroupError,
    )
    from firecube._api.catalog import (
        NoCatalogableGroupsError,
    )
    from firecube.core.archive.zip.backup_chain import (
        BackupChainError,
    )
    from firecube.core.controlplane._wal_writer import (
        StalePlanAfterDeletionError,
        StalePlanError,
    )
    from firecube.core.controlplane.releases import (
        ReleaseNotFoundError,
    )
    from firecube.core.controlplane.repo import (
        UnparseableSpanBoundsError,
    )
    from firecube.core.controlplane.types import (
        LayoutUnknownError,
        RunAlreadyTerminalError,
    )
    from firecube.core.discovery.errors import (
        StacApiError,
        StacSearchError,
        UnknownSourceSchemeError,
    )
    from firecube.core.errors import (
        ClaimConflictError,
        ConfigurationError,
        ControlPlaneCorruptionError,
        ExclusiveMaintenanceRefusedError,
        FirecubeError,
        ManifestError,
        MissingProductNameError,
        ProductLabelConflictError,
        ProductLabelMismatchError,
        ProductLabelMissingError,
        ProductUnderMaintenanceError,
        ResolvedIndexAttrsConflictError,
        ResolvedIndexConflictError,
        SchemaDriftError,
        SlotWindowError,
        StorageError,
    )
    from firecube.core.product.records import (
        RevisionReaderNotBoundError,
    )
    from firecube.core.zarr.crosswalk import (
        CrosswalkRefusedError,
    )
    from firecube.core.zarr.layout import (
        LayoutRefusedError,
    )
    from firecube.core.zarr.metadata_documents import (
        ZarrFormatRefusedError,
    )
    from firecube.ingestor.errors import (
        RemovedConfigKeyError,
        ResumeConflictError,
    )
    from firecube.ingestor.runtime.index_record import (
        IndexRecordError,
    )
    from firecube.ingestor.runtime.slot_plan import (
        SlotPlanBlockedError,
        SlotPlanCeilingError,
        SlotPlanError,
    )
    from firecube.maintenance.archive.errors import (
        ArchiveClaimError,
        ArchiveConversionError,
        ArchiveRefusedError,
    )
    from firecube.maintenance.release.errors import (
        ReleaseConflictError,
        ReleaseNotPinnedError,
        ReleaseNotReadyError,
        ReleaseRefusedError,
    )
    from firecube.maintenance.zarr._refusal import (
        MetadataStateError,
        MigrationRefusedError,
    )
    from firecube.maintenance.zarr.metadata.errors import (
        AttributeClassError,
        MetadataConsolidationRefusedError,
        MigrationPlanError,
        SnapshotRestoreRefusedError,
        StepIdentityError,
        StepPreconditionError,
    )
    from firecube.maintenance.zarr.rechunk.errors import (
        RechunkRefusedError,
        RechunkVerificationError,
    )
    from firecube.maintenance.zarr.upgrade.upgrade import (
        UpgradeRefusedError,
        UpgradeVerificationError,
    )

__all__ = [
    "ArchiveClaimError",
    "ArchiveConversionError",
    "ArchiveRefusedError",
    "AttributeClassError",
    "BackupChainError",
    "ClaimConflictError",
    "ConfigurationError",
    "ControlPlaneCorruptionError",
    "CrosswalkRefusedError",
    "ExclusiveMaintenanceRefusedError",
    "FirecubeError",
    "GroupNotFoundError",
    "IndexRecordError",
    "LayoutRefusedError",
    "LayoutUnknownError",
    "ManifestError",
    "MetadataConsolidationRefusedError",
    "MetadataStateError",
    "MigrationPlanError",
    "MigrationRefusedError",
    "MissingProductNameError",
    "NoCatalogableGroupsError",
    "NotAGroupError",
    "ProductLabelConflictError",
    "ProductLabelMismatchError",
    "ProductLabelMissingError",
    "ProductUnderMaintenanceError",
    "RechunkRefusedError",
    "RechunkVerificationError",
    "ReleaseConflictError",
    "ReleaseNotFoundError",
    "ReleaseNotPinnedError",
    "ReleaseNotReadyError",
    "ReleaseRefusedError",
    "RemovedConfigKeyError",
    "ResolvedIndexAttrsConflictError",
    "ResolvedIndexConflictError",
    "ResumeConflictError",
    "RevisionReaderNotBoundError",
    "RunAlreadyTerminalError",
    "SchemaDriftError",
    "SlotPlanBlockedError",
    "SlotPlanCeilingError",
    "SlotPlanError",
    "SlotWindowError",
    "SnapshotRestoreRefusedError",
    "StacApiError",
    "StacSearchError",
    "StalePlanAfterDeletionError",
    "StalePlanError",
    "StepIdentityError",
    "StepPreconditionError",
    "StorageError",
    "UnknownSourceSchemeError",
    "UnparseableSpanBoundsError",
    "UpgradeRefusedError",
    "UpgradeVerificationError",
    "ZarrFormatRefusedError",
]

_LAZY_TARGETS: dict[str, str] = {
    "ArchiveClaimError": "firecube.maintenance.archive.errors",
    "ArchiveConversionError": "firecube.maintenance.archive.errors",
    "ArchiveRefusedError": "firecube.maintenance.archive.errors",
    "AttributeClassError": "firecube.maintenance.zarr.metadata.errors",
    "BackupChainError": "firecube.core.archive.zip.backup_chain",
    "ClaimConflictError": "firecube.core.errors",
    "ConfigurationError": "firecube.core.errors",
    "ControlPlaneCorruptionError": "firecube.core.errors",
    "CrosswalkRefusedError": "firecube.core.zarr.crosswalk",
    "ExclusiveMaintenanceRefusedError": "firecube.core.errors",
    "FirecubeError": "firecube.core.errors",
    "GroupNotFoundError": "firecube._api.advise",
    "IndexRecordError": "firecube.ingestor.runtime.index_record",
    "LayoutRefusedError": "firecube.core.zarr.layout",
    "LayoutUnknownError": "firecube.core.controlplane.types",
    "ManifestError": "firecube.core.errors",
    "MetadataConsolidationRefusedError": "firecube.maintenance.zarr.metadata.errors",
    "MetadataStateError": "firecube.maintenance.zarr._refusal",
    "MigrationPlanError": "firecube.maintenance.zarr.metadata.errors",
    "MigrationRefusedError": "firecube.maintenance.zarr._refusal",
    "MissingProductNameError": "firecube.core.errors",
    "NoCatalogableGroupsError": "firecube._api.catalog",
    "NotAGroupError": "firecube._api.advise",
    "ProductLabelConflictError": "firecube.core.errors",
    "ProductLabelMismatchError": "firecube.core.errors",
    "ProductLabelMissingError": "firecube.core.errors",
    "ProductUnderMaintenanceError": "firecube.core.errors",
    "RechunkRefusedError": "firecube.maintenance.zarr.rechunk.errors",
    "RechunkVerificationError": "firecube.maintenance.zarr.rechunk.errors",
    "ReleaseConflictError": "firecube.maintenance.release.errors",
    "ReleaseNotFoundError": "firecube.core.controlplane.releases",
    "ReleaseNotPinnedError": "firecube.maintenance.release.errors",
    "ReleaseNotReadyError": "firecube.maintenance.release.errors",
    "ReleaseRefusedError": "firecube.maintenance.release.errors",
    "RemovedConfigKeyError": "firecube.ingestor.errors",
    "ResolvedIndexAttrsConflictError": "firecube.core.errors",
    "ResolvedIndexConflictError": "firecube.core.errors",
    "ResumeConflictError": "firecube.ingestor.errors",
    "RevisionReaderNotBoundError": "firecube.core.product.records",
    "RunAlreadyTerminalError": "firecube.core.controlplane.types",
    "SchemaDriftError": "firecube.core.errors",
    "SlotPlanBlockedError": "firecube.ingestor.runtime.slot_plan",
    "SlotPlanCeilingError": "firecube.ingestor.runtime.slot_plan",
    "SlotPlanError": "firecube.ingestor.runtime.slot_plan",
    "SlotWindowError": "firecube.core.errors",
    "SnapshotRestoreRefusedError": "firecube.maintenance.zarr.metadata.errors",
    "StacApiError": "firecube.core.discovery.errors",
    "StacSearchError": "firecube.core.discovery.errors",
    "StalePlanAfterDeletionError": "firecube.core.controlplane._wal_writer",
    "StalePlanError": "firecube.core.controlplane._wal_writer",
    "StepIdentityError": "firecube.maintenance.zarr.metadata.errors",
    "StepPreconditionError": "firecube.maintenance.zarr.metadata.errors",
    "StorageError": "firecube.core.errors",
    "UnknownSourceSchemeError": "firecube.core.discovery.errors",
    "UnparseableSpanBoundsError": "firecube.core.controlplane.repo",
    "UpgradeRefusedError": "firecube.maintenance.zarr.upgrade.upgrade",
    "UpgradeVerificationError": "firecube.maintenance.zarr.upgrade.upgrade",
    "ZarrFormatRefusedError": "firecube.core.zarr.metadata_documents",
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
