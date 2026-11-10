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

"""Write the release record and its ref from the first missing checkpoint."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from firecube.core.zarr.migration import ReleaseRecord
from firecube.maintenance.release.admission import _require_match, _require_recorded_retention
from firecube.maintenance.release.errors import (
    OUTCOME_ALREADY_CURRENT,
    OUTCOME_CREATED,
    OUTCOME_RESUMED,
    ReleaseOutcome,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.storage.uri import StorageUri


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


def _frozen(value: Any) -> Any:
    """Return `value` with every mapping read-only and every list a tuple."""
    if isinstance(value, Mapping):
        return MappingProxyType({key: _frozen(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_frozen(item) for item in value)
    return value


def to_release_record(stored: StoredRelease) -> ReleaseRecord:
    """Return the public release record of a stored one."""
    return ReleaseRecord(
        version=stored.version,
        created_at=stored.created_at,
        previous=stored.previous,
        snapshot=stored.snapshot,
        runs_since_previous=stored.runs_since_previous,
        producer=None if stored.producer is None else MappingProxyType(dict(stored.producer)),
        producer_status=stored.producer_status,
        note=stored.note,
        created_by_run=stored.created_by_run,
        retention=None if stored.retention is None else _frozen(stored.retention),
    )


def _checkpoints(
    *,
    manager: ChunkManager,
    product: str,
    version: str,
    run_id: str,
    note: str | None,
    take_snapshot: Callable[[], str],
    stamp: Callable[[], None] | None,
    report: Callable[[str], None],
    retain: Callable[[str], Mapping[str, Any]] | None = None,
    archive: StorageUri | None = None,
    retain_versions: bool = False,
    inventory: bool = False,
    resume: Callable[[], tuple[str, Mapping[str, Any]] | None] | None = None,
) -> tuple[StoredRelease, ReleaseOutcome]:
    """Finish a release from its first missing checkpoint: stamp, snapshot, retention, record, ref.

    It keeps an existing record whose snapshot matches the live documents and that
    retains `archive`, object versions with `retain_versions`, or a digest inventory
    with `inventory`, and then publishes only a pending ref.
    `take_snapshot` and `retain` run only when no record exists; `retain` takes the
    snapshot id and returns the record's retention object. `resume`, when no record
    exists, returns the snapshot id and retention an interrupted run bound, and then
    neither the stamp, `take_snapshot` nor `retain` runs.
    """
    existing = manager.find_release(product, version)
    if existing is not None:
        _require_match(manager, product, existing)
        # Another run may have recorded the version between admission and the claim.
        _require_recorded_retention(
            existing, archive=archive, retain_versions=retain_versions, inventory=inventory
        )
        current = manager.current_release(product)
        if current is not None and current.version == version:
            return existing, OUTCOME_ALREADY_CURRENT
        manager.publish_current_release(product, version, run_id=run_id)
        report(f"release {version!r} recorded before; made it current")
        return existing, OUTCOME_RESUMED
    bound = None if resume is None else resume()
    if bound is not None:
        snapshot_id, retention = bound
    else:
        if stamp is not None:
            stamp()
        snapshot_id = take_snapshot()
        retention = None if retain is None else retain(snapshot_id)
    stored = manager.create_release(
        product,
        version=version,
        snapshot_id=snapshot_id,
        run_id=run_id,
        note=note,
        retention=retention,
    )
    report(f"recorded release {version!r} at snapshot {snapshot_id}")
    manager.publish_current_release(product, version, run_id=run_id)
    report(f"release {version!r} is current")
    return stored, OUTCOME_CREATED


def release_in_run(
    *,
    manager: ChunkManager,
    product: str,
    version: str,
    run_id: str,
    take_snapshot: Callable[[], str],
) -> ReleaseRecord:
    """Record release `version` inside a migration's claim and run; a `ReleaseCreator`.

    The migration has stamped the root group already. A record of `version` that
    matches the live documents is kept and made current; `take_snapshot` then never runs.

    Raises:
        ReleaseVersionUnstorableError: A storage driver cannot write, list or read the
            record of `version`. The call writes nothing.
        ReleaseConflictError: A record of `version` exists, and the live documents differ
            from its snapshot.
        ManifestError: `run_id` does not hold the exclusive maintenance claim.
    """
    # A direct caller gets the same refusal as migrate, which already ran it first.
    manager.check_release_version(product, version)
    stored, _outcome = _checkpoints(
        manager=manager,
        product=product,
        version=version,
        run_id=run_id,
        note=None,
        take_snapshot=take_snapshot,
        stamp=None,
        report=_ignore_line,
    )
    return to_release_record(stored)
