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

"""Zarr metadata revision, adoption, consolidation and snapshot restore engine."""

from __future__ import annotations

from firecube.core.zarr.migration import InstalledZarrMetadataRevision
from firecube.maintenance.zarr._refusal import MetadataStateError
from firecube.maintenance.zarr._target import MetadataTarget, open_metadata_target
from firecube.maintenance.zarr.metadata.adhoc import apply_ad_hoc_zarr_metadata_revision
from firecube.maintenance.zarr.metadata.adopt import adopt_product
from firecube.maintenance.zarr.metadata.apply import (
    apply_metadata_plan,
    consolidate_zarr_metadata,
)
from firecube.maintenance.zarr.metadata.documents import (
    node_views,
    plan_consolidated_image,
    plan_documents,
)
from firecube.maintenance.zarr.metadata.journal import list_applied_zarr_metadata_revisions
from firecube.maintenance.zarr.metadata.restore import restore_snapshot_for_product
from firecube.maintenance.zarr.metadata.run import apply_zarr_metadata_revision
from firecube.maintenance.zarr.metadata.types import (
    AdoptionResult,
    AttributeVerdict,
    MetadataConsolidationResult,
    PlannedDocument,
    SnapshotRestoreResult,
    ZarrMetadataRevisionResult,
    ZarrMetadataRevisionRun,
)

__all__ = [
    "AdoptionResult",
    "AttributeVerdict",
    "InstalledZarrMetadataRevision",
    "MetadataConsolidationResult",
    "MetadataStateError",
    "MetadataTarget",
    "PlannedDocument",
    "SnapshotRestoreResult",
    "ZarrMetadataRevisionResult",
    "ZarrMetadataRevisionRun",
    "adopt_product",
    "apply_ad_hoc_zarr_metadata_revision",
    "apply_metadata_plan",
    "apply_zarr_metadata_revision",
    "consolidate_zarr_metadata",
    "list_applied_zarr_metadata_revisions",
    "node_views",
    "open_metadata_target",
    "plan_consolidated_image",
    "plan_documents",
    "restore_snapshot_for_product",
]
