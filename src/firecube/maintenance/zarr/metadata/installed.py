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

"""Find and build an installed Zarr metadata revision, and check the preconditions it
names against the product.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from firecube.core.controlplane.types import canonical_json_bytes
from firecube.core.zarr.migration import (
    AttributePatch,
    InstalledZarrMetadataRevision,
    ReleaseRecord,
    StoreView,
    ZarrMetadataPlan,
    ZarrMetadataRevision,
)
from firecube.maintenance.zarr.metadata.errors import (
    MigrationPlanError,
    StepIdentityError,
    StepPreconditionError,
)
from firecube.maintenance.zarr.metadata.journal import _DIGEST_PREFIX, _Journal

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager


def _current_release(manager: ChunkManager, product: str) -> ReleaseRecord | None:
    """Return the release that `.firecube/releases/refs/current.json` names, or `None`."""
    # Function-scope import: the release module imports this one.
    from firecube.maintenance.release import to_release_record

    stored = manager.current_release(product)
    return None if stored is None else to_release_record(stored)


def _refuse_existing_release(
    manager: ChunkManager, product: str, step: ZarrMetadataRevision
) -> None:
    """Refuse a fresh run whose `to_release` names a release that exists, before metadata writes."""
    if step.to_release is None:
        return
    existing = manager.find_release(product, step.to_release)
    if existing is not None:
        raise StepPreconditionError(
            f"step {step.id!r} creates release {step.to_release!r}, which exists already "
            f"and names snapshot {existing.snapshot}",
            step_id=step.id,
        )


def _installed_step(
    load_steps: Callable[[], Iterable[InstalledZarrMetadataRevision]], step_id: str
) -> tuple[InstalledZarrMetadataRevision, str, str]:
    matches = [installed for installed in load_steps() if installed.id == step_id]
    if not matches:
        raise StepIdentityError(
            f"no installed migration step has the id {step_id!r}", step_id=step_id
        )
    if len(matches) > 1:
        raise StepIdentityError(
            f"{len(matches)} installed migration steps have the id {step_id!r}", step_id=step_id
        )
    installed = matches[0]
    if not installed.distribution or not installed.version:
        raise StepIdentityError(
            f"migration step {step_id!r} has no distribution and version, so its run "
            "would have no identity",
            step_id=step_id,
        )
    return installed, installed.distribution, installed.version


def _built_step(
    installed: InstalledZarrMetadataRevision, options: Mapping[str, Any]
) -> ZarrMetadataRevision:
    try:
        step = installed.create(dict(options))
    except Exception as exc:
        raise MigrationPlanError(
            f"migration step {installed.id!r} refuses its options: {exc}", step_id=installed.id
        ) from exc
    if getattr(step, "id", None) != installed.id:
        raise MigrationPlanError(
            f"migration step {installed.id!r} names itself {getattr(step, 'id', None)!r}",
            step_id=installed.id,
        )
    for name in ("from_release", "to_release"):
        if not isinstance(getattr(step, name, None), str | None):
            raise MigrationPlanError(f"{name} of step {installed.id!r} is not a string or None")
    depends_on = getattr(step, "depends_on", ())
    keys = getattr(step, "descriptive_keys", ())
    if isinstance(depends_on, str) or not all(isinstance(item, str) for item in depends_on):
        raise MigrationPlanError(f"depends_on of step {installed.id!r} is not a tuple of step ids")
    if isinstance(keys, str) or not all(isinstance(item, str) for item in keys):
        raise MigrationPlanError(f"descriptive_keys of step {installed.id!r} are not names")
    return step


def _options_digest(step_id: str, options: Mapping[str, Any]) -> str:
    """Return the sha256 digest of the step options as canonical JSON.

    Raises:
        MigrationPlanError: JSON cannot encode the options.
    """
    try:
        encoded = canonical_json_bytes(dict(options))
    except (TypeError, ValueError) as exc:
        raise MigrationPlanError(
            f"the options of migration step {step_id!r} are not JSON: {exc}", step_id=step_id
        ) from exc
    return f"{_DIGEST_PREFIX}{hashlib.sha256(encoded).hexdigest()}"


def _step_plan(step: ZarrMetadataRevision, view: StoreView) -> ZarrMetadataPlan:
    try:
        plan = tuple(step.plan(view))
    except Exception as exc:
        raise MigrationPlanError(
            f"step {step.id!r} failed to plan: {exc}", step_id=step.id
        ) from exc
    if not all(isinstance(item, AttributePatch) for item in plan):
        raise MigrationPlanError(
            f"step {step.id!r} planned something other than attribute patches", step_id=step.id
        )
    return plan


def _check_preconditions(
    step: ZarrMetadataRevision,
    history: Sequence[tuple[Any, _Journal]],
    current: ReleaseRecord | None,
) -> None:
    applied = {journal.step_id for run, journal in history if run.status == "complete"}
    missing = tuple(dep for dep in step.depends_on if dep not in applied)
    if missing:
        raise StepPreconditionError(
            f"step {step.id!r} needs {', '.join(missing)} applied first",
            step_id=step.id,
            missing=missing,
        )
    version = None if current is None else current.version
    if step.from_release is not None and version != step.from_release:
        raise StepPreconditionError(
            f"step {step.id!r} needs the store at release {step.from_release!r}, "
            f"and it is at {'no release' if version is None else repr(version)}",
            step_id=step.id,
            from_release=step.from_release,
            current_release=version,
        )
