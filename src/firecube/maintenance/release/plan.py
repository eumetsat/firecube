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

"""Plan a release and its root stamp from live reads, writing nothing."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from firecube.core.controlplane.types import (
    LAST_MODIFIER_ATTR,
    MAINTENANCE_OP_RELEASE_CREATE,
    MAINTENANCE_OP_ZARR_METADATA_REVISION,
    RELEASE_ATTR,
)
from firecube.core.zarr.metadata_documents import ABSENT
from firecube.core.zarr.migration import AttributePatch
from firecube.maintenance.release.errors import _RUN_PREFIX, ReleasePlan, ReleaseRefusedError

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.storage.uri import StorageUri
    from firecube.core.zarr.metadata_documents import MetadataDocument
    from firecube.maintenance.zarr.metadata import PlannedDocument


def _root_attributes(documents: list[MetadataDocument]) -> Mapping[str, Any]:
    from firecube.maintenance.zarr.metadata import node_views

    for view in node_views(documents):
        if view.path == "" and isinstance(view.attributes, dict):
            return view.attributes
        if view.path == "" and view.attributes is ABSENT:
            return {}
    return {}


def _planned_stamp(
    *,
    manager: ChunkManager,
    product: str,
    version: str,
    run_id: str,
    report: Callable[[str], None],
) -> tuple[PlannedDocument, ...]:
    """Plan the root documents the release stamp writes, from live reads; write nothing.

    Raises:
        ReleaseRefusedError: A migration that did not complete stamped `version`.
    """
    from firecube.maintenance.zarr.metadata import plan_consolidated_image, plan_documents

    documents = manager.enumerate_metadata_documents(product)
    attrs = _root_attributes(documents)
    modifier = attrs.get(LAST_MODIFIER_ATTR)
    if not isinstance(modifier, dict):
        modifier = {}
    operation = modifier.get("operation")
    stamped = attrs.get(RELEASE_ATTR) == version
    if stamped and operation == MAINTENANCE_OP_ZARR_METADATA_REVISION:
        raise ReleaseRefusedError(
            f"migration run {modifier.get('run_id')} of step {modifier.get('step_id')!r} "
            f"stamped release {version!r} and did not complete; run that step again",
            version=version,
        )
    if (
        stamped
        and operation == MAINTENANCE_OP_RELEASE_CREATE
        and modifier.get("release") == version
    ):
        report(
            f"run {modifier.get('run_id')} stamped release {version!r} before; "
            "resuming from the snapshot"
        )
        planned = plan_consolidated_image(documents)
    else:
        stamp = {
            "operation": MAINTENANCE_OP_RELEASE_CREATE,
            "run_id": run_id,
            "release": version,
            "at": datetime.now(UTC).isoformat(),
        }
        patch = AttributePatch("", set={RELEASE_ATTR: version, LAST_MODIFIER_ATTR: stamp})
        planned = plan_documents(documents, (patch,))
    return tuple(planned)


def _existing_plan(
    existing: StoredRelease, outcome: Literal["resume", "already-current"]
) -> ReleasePlan:
    """Return the plan of a release whose record exists; only its ref can be left to write."""
    return ReleasePlan(
        version=existing.version,
        outcome=outcome,
        previous=existing.previous,
        note=existing.note,
        documents=(),
        retention=existing.retention,
    )


def _new_plan(
    *,
    manager: ChunkManager,
    product: str,
    version: str,
    note: str | None,
    archive: StorageUri | None,
    archive_full: bool,
    inventory: bool,
    retention: Mapping[str, Any] | None,
    report: Callable[[str], None],
) -> ReleasePlan:
    """Plan a new release from live reads: the stamp, the retention and the previous release.

    Raises:
        ReleaseRefusedError: The stamp, the zip retention or a bound inventory would
            refuse the run.
        ManifestError: The digest inventory of a zip or inventory retention would refuse a key.
    """
    documents = _planned_stamp(
        manager=manager,
        product=product,
        version=version,
        run_id=f"{_RUN_PREFIX}dry-run",
        report=report,
    )
    if archive is not None:
        from firecube.maintenance.release.retention import plan_zip_retention

        retention = plan_zip_retention(
            manager=manager,
            product=product,
            version=version,
            archive=archive,
            archive_full=archive_full,
        )
    elif inventory:
        from firecube.maintenance.release.retention import plan_inventory_retention

        retention = plan_inventory_retention(
            manager=manager, product=product, version=version, run_prefix=_RUN_PREFIX
        )
    current = manager.current_release(product)
    report(f"would record release {version!r} and make it current; nothing is written")
    return ReleasePlan(
        version=version,
        outcome="create",
        previous=None if current is None else current.version,
        note=note,
        documents=tuple(document.path for document in documents),
        retention=retention,
    )
