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

"""Create and restore Zip (.zip) and Tensogram (.tgm) archives as recorded maintenance runs.

`create_archive` writes a product or a plain Zarr store to one local archive file; with
`since`, an incremental zip archive that chains to the archive of its base.
`restore_archive` writes a local archive back to a product.
`read_restore_source` checks an archive and reads the product label it records.
`restore_label` names the label a restore takes.
`copy_product_store` copies a product's inventoried objects to a plain Zarr store, for
release code; no archive format names it.
`write_zip_artifact` and `write_store_artifact` write the checked artifact of a copied
release; `check_zip_artifact` and `check_store_artifact` compare one with its inventory.
`export_zip_artifact` and `export_store_artifact` write one from a pinned release's versions.
Both archive writers hold the product's maintenance claim while they write.
With `dry_run`, each makes its refusals from reads only and returns its plan.
Bookkeeping warnings go to the caller's `warn` callable.
"""

from __future__ import annotations

from firecube.core.archive.store import StoreCopyResult
from firecube.maintenance.archive.artifact import (
    ArtifactCheck,
    admit_store_artifact,
    admit_zip_artifact,
    check_store_artifact,
    check_zip_artifact,
    discard_store_artifact,
    export_store_artifact,
    export_zip_artifact,
    full_marker,
    write_store_artifact,
    write_zip_artifact,
)
from firecube.maintenance.archive.create import ArchiveCreateResult, create_archive
from firecube.maintenance.archive.create_preflight import ArchiveCreatePlan
from firecube.maintenance.archive.errors import (
    ArchiveClaimError,
    ArchiveConversionError,
    ArchiveRecordError,
    ArchiveRefusedError,
)
from firecube.maintenance.archive.restore import ArchiveRestoreResult, restore_archive
from firecube.maintenance.archive.restore_preflight import ArchiveRestorePlan
from firecube.maintenance.archive.restore_source import (
    ArchiveRestoreSource,
    read_restore_source,
    restore_label,
)
from firecube.maintenance.archive.store import copy_product_store

__all__ = [
    "ArchiveClaimError",
    "ArchiveConversionError",
    "ArchiveCreatePlan",
    "ArchiveCreateResult",
    "ArchiveRecordError",
    "ArchiveRefusedError",
    "ArchiveRestorePlan",
    "ArchiveRestoreResult",
    "ArchiveRestoreSource",
    "ArtifactCheck",
    "StoreCopyResult",
    "admit_store_artifact",
    "admit_zip_artifact",
    "check_store_artifact",
    "check_zip_artifact",
    "copy_product_store",
    "create_archive",
    "discard_store_artifact",
    "export_store_artifact",
    "export_zip_artifact",
    "full_marker",
    "read_restore_source",
    "restore_archive",
    "restore_label",
    "write_store_artifact",
    "write_zip_artifact",
]
