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

"""Convert a stored release to its public record, for the release and metadata packages."""

from __future__ import annotations

from typing import TYPE_CHECKING

from firecube.core.zarr.migration import ReleaseRecord

if TYPE_CHECKING:
    from firecube.core.controlplane.releases import StoredRelease


def to_release_record(stored: StoredRelease) -> ReleaseRecord:
    """Return the public release record of a stored one."""
    return ReleaseRecord(
        version=stored.version,
        created_at=stored.created_at,
        kind=stored.kind,
        snapshot=stored.snapshot,
        inventory=stored.inventory,
        artifact=stored.artifact,
        metadata_revisions=stored.metadata_revisions,
        note=stored.note,
        created_by_run=stored.created_by_run,
    )
