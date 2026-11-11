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

"""Build a release record, and give its public form."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

from firecube.core.zarr.migration import AppliedMetadataRevision, ReleaseRecord

if TYPE_CHECKING:
    from firecube.core.controlplane.releases import ReleaseKind, StoredRelease
    from firecube.core.product.open import Product


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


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


def applied_metadata_revisions(product: Product) -> tuple[AppliedMetadataRevision, ...]:
    """Return the metadata revisions that completed runs applied to the product, oldest first.

    Raises:
        MigrationRefusedError: A metadata revision run or its journal cannot be read.
    """
    # Call-time import: the metadata revision package imports this package's records.
    from firecube.maintenance.zarr.metadata import list_applied_zarr_metadata_revisions

    return tuple(
        AppliedMetadataRevision(
            id=run.step_id, distribution=run.distribution, version=run.version, run=run.run_id
        )
        for run in list_applied_zarr_metadata_revisions(product)
        if run.status == "complete"
    )


def build_release(
    *,
    version: str,
    kind: ReleaseKind,
    snapshot: str,
    inventory: str,
    artifact: str | None,
    metadata_revisions: tuple[AppliedMetadataRevision, ...],
    note: str | None,
    run_id: str,
) -> StoredRelease:
    """Return the record a release run writes, timestamped now."""
    from firecube.core.controlplane.releases import StoredRelease

    return StoredRelease(
        version=version,
        created_at=time.time(),
        kind=kind,
        snapshot=snapshot,
        inventory=inventory,
        artifact=artifact,
        metadata_revisions=metadata_revisions,
        note=note,
        created_by_run=run_id,
    )
