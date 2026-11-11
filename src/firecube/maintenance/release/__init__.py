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

"""Release engine: create, list, read, verify, compare and export releases."""

from __future__ import annotations

from firecube.maintenance.release.create import create_release_for_product
from firecube.maintenance.release.diff import (
    ExtentChange,
    ObjectDiff,
    ReleaseDiff,
    diff_release_for_product,
)
from firecube.maintenance.release.errors import (
    ReleaseCheck,
    ReleaseCreateResult,
    ReleaseExportResult,
    ReleaseListing,
    ReleasePlan,
)
from firecube.maintenance.release.export import export_release_for_product
from firecube.maintenance.release.pinned import open_release_store, pinned_store, pinned_versions
from firecube.maintenance.release.read import (
    list_releases_for_product,
    read_release_for_product,
    verify_release_for_product,
)
from firecube.maintenance.release.records import to_release_record
from firecube.maintenance.release.retention import (
    RetentionVerification,
)

__all__ = [
    "ExtentChange",
    "ObjectDiff",
    "ReleaseCheck",
    "ReleaseCreateResult",
    "ReleaseDiff",
    "ReleaseExportResult",
    "ReleaseListing",
    "ReleasePlan",
    "RetentionVerification",
    "create_release_for_product",
    "diff_release_for_product",
    "export_release_for_product",
    "list_releases_for_product",
    "open_release_store",
    "pinned_store",
    "pinned_versions",
    "read_release_for_product",
    "to_release_record",
    "verify_release_for_product",
]
