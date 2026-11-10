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

"""Create a release of a product as one recorded maintenance run."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from functools import partial
from typing import TYPE_CHECKING, Any, Final, Literal, cast, overload

from firecube.core.controlplane.types import MAINTENANCE_OP_RELEASE_CREATE
from firecube.core.errors import Message
from firecube.maintenance.release.admission import (
    _admit_archive,
    _admit_retention,
    _check_version,
    _refuse_held_maintenance,
    _refuse_mixed_formats,
    _require_match,
    _require_recorded_retention,
)
from firecube.maintenance.release.errors import (
    _RUN_PREFIX,
    OUTCOME_ALREADY_CURRENT,
    ReleaseCreateResult,
    ReleasePlan,
    ReleaseRefusedError,
)
from firecube.maintenance.release.plan import _existing_plan, _new_plan, _planned_stamp
from firecube.maintenance.release.records import _checkpoints, _ignore_line, to_release_record

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.filesystem import StorageFilesystemFull
    from firecube.core.product.open import Product
    from firecube.core.storage.session import StorageSession
    from firecube.core.storage.uri import StorageUri


_SNAPSHOT_TRIGGER: Final = "release-create"


def _error_text(exc: BaseException) -> str:
    """Return the `Message` an exception was raised with, else its text."""
    first = exc.args[0] if exc.args else None
    return first if isinstance(first, Message) else str(exc)


def _stamp_release(
    *,
    session: StorageSession,
    manager: ChunkManager,
    product: str,
    version: str,
    run_id: str,
    report: Callable[[str], None],
) -> tuple[str, ...]:
    """Write `firecube_release` and `firecube_last_modifier` on the root group, the image last.

    A root group that a release run of `version` stamped already only gets its stale
    root image rebuilt. Returns the paths written.

    Raises:
        ReleaseRefusedError: A migration that did not complete stamped `version`.
    """
    from firecube.maintenance.zarr.metadata import apply_metadata_plan, open_metadata_target

    planned = _planned_stamp(
        manager=manager, product=product, version=version, run_id=run_id, report=report
    )
    if not planned:
        return ()
    target = open_metadata_target(session=session, manager=manager)
    written = apply_metadata_plan(target=target, owner_id=run_id, documents=planned)
    report(f"wrote {', '.join(written) or 'no documents'}")
    return written


def _close(manager: ChunkManager, warn: Callable[[str], None]) -> None:
    try:
        manager.close()
    except Exception as exc:
        warn(Message("Warning: control plane not closed: {error}", error=_error_text(exc)))


@overload
def create_release_for_product(
    product: Product,
    *,
    version: str,
    note: str | None = ...,
    report: Callable[[str], None] = ...,
    warn: Callable[[str], None] = ...,
    archive: StorageUri | None = ...,
    archive_full: bool = ...,
    retain_versions: bool = ...,
    inventory: bool = ...,
    dry_run: Literal[False] = ...,
) -> ReleaseCreateResult: ...


@overload
def create_release_for_product(
    product: Product,
    *,
    version: str,
    note: str | None = ...,
    report: Callable[[str], None] = ...,
    warn: Callable[[str], None] = ...,
    archive: StorageUri | None = ...,
    archive_full: bool = ...,
    retain_versions: bool = ...,
    inventory: bool = ...,
    dry_run: Literal[True],
) -> ReleasePlan: ...


def create_release_for_product(
    product: Product,
    *,
    version: str,
    note: str | None = None,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
    archive: StorageUri | None = None,
    archive_full: bool = False,
    retain_versions: bool = False,
    inventory: bool = False,
    dry_run: bool = False,
) -> ReleaseCreateResult | ReleasePlan:
    """Create release `version` of an open product as one recorded maintenance run.

    Under the exclusive maintenance claim, the run writes `firecube_release` and
    `firecube_last_modifier` on the root group, the root consolidated image last. It
    then takes a coherent snapshot. With `archive`, it writes the digest inventory and
    a zip archive of the product's objects. With `retain_versions`, it writes an
    inventory of the version id of every current object instead. With `inventory`, it
    writes the digest inventory alone. It then writes the release record and
    publishes `refs/current.json`. A rerun resumes after the last checkpoint reached.
    A version names one state: an existing record whose snapshot differs from the
    live metadata is refused.

    The archive is a full backup when the current release retains no zip archive or
    `archive_full` is set. Otherwise it is an incremental backup: the objects new or
    changed since that release, every metadata document, and the deleted keys in its marker.

    Args:
        product: The open product, from `open_product`.
        version: The release name, stored verbatim; only uniqueness is required.
        note: Free text kept in the record.
        report: Receives progress lines.
        warn: Receives each bookkeeping warning line, "Warning: " included.
        archive: The `file://` URI of the zip archive to write; nothing may exist there.
            The archive reads each object whole, so memory use follows the largest object.
        archive_full: Write a full backup even when an incremental backup is possible.
        retain_versions: Record the version ids of the product's objects. The product
            must be on s3 with the fsspec driver and a bucket with versioning enabled,
            and every current object needs a version id. Exclusive with `archive`. The
            listing is coherent only while the operator keeps every other writer stopped.
        inventory: Record the size and sha256 digest of every object of the product in
            a digest inventory, and copy no bytes. A product in Zarr v2 is admitted.
            Exclusive with `archive` and `retain_versions`. The listing is coherent
            only while the operator keeps every other writer stopped. Each object is
            hashed in blocks, so memory use stays bounded. A rerun after an
            interrupted run reuses that run's snapshot and inventory, and never takes
            a second inventory of `version`.
        dry_run: Make every refusal the run would make before its first write, from
            reads only, and return the plan. The call writes no claim, run, stamp,
            snapshot, inventory, archive or record. A zip or inventory plan hashes
            every object.

    Returns:
        The outcome, the run and the release record; with `dry_run`, the plan.

    Raises:
        TypeError: `version` or `note` is not a string.
        UnicodeEncodeError: `version` or `note` cannot be encoded as UTF-8.
        ReleaseVersionUnstorableError: A storage driver cannot write, list or read the
            record of `version`. Nothing is written.
        ReleaseRefusedError: The store has no control plane, a migration that did not
            complete stamped `version`, `archive` is not local, something exists at it,
            `archive_full` comes without it, the product is stored in Zarr v2 and `archive`
            is set, the store holds both Zarr formats, an existing record
            of `version` retains another archive, or the archived bytes differ from the
            inventory. Also
            `retain_versions` comes with `archive`, the driver lists no object
            versions, the bucket's versioning is not enabled, or a current object has no
            version id. Also `inventory` comes with `archive` or `retain_versions`, or
            an existing record of `version` retains other than the option asks. Also
            an interrupted run bound an inventory to `version`, and the live objects
            differ from it or it was never written.
        ManifestError: The digest inventory refuses a listed key or a missing object.
        ReleaseConflictError: A record of `version` exists, and the live metadata differs
            from its snapshot.
        ClaimConflictError: Another owner holds the exclusive maintenance claim.
        ProductUnderMaintenanceError: With `dry_run`, another owner holds the exclusive
            maintenance claim. Without it, the run lost that claim before a document
            write, and later documents are not written.
        ExclusiveMaintenanceRefusedError: Other claims or unfinished runs exist.
        MetadataStateError: A document changed while the run wrote.
        ArchiveConversionError: The archive could not be written; the run is recorded failed.
    """
    _check_version(version, note)
    _admit_retention(version, archive, retain_versions, inventory)
    archive_path = _admit_archive(version, archive, archive_full)
    # An operation-local manager, closed in `finally`: the handle's own manager lives on.
    session = product.session
    manager = session.control_plane()
    label = session.product.product_name
    versions_plan: Mapping[str, Any] | None = None
    try:
        # Refuse an unstorable record name before a driver reads it or the root is stamped.
        manager.check_release_version(label, version)
        if not manager.has_control_plane(label):
            raise ReleaseRefusedError(
                f"the store of product {label} has no control plane; adopt it before "
                "creating a release",
                version=version,
            )
        existing = manager.find_release(label, version)
        if existing is None:
            from firecube.core.controlplane.metadata_snapshots import latest_snapshot_id

            # The run's snapshot reads this ref after the stamp; refuse a bad one before it.
            latest_snapshot_id(
                cast("StorageFilesystemFull", session.fs()), session.product.product_uri
            )
        # A release would keep both formats, and so would the resume of a recorded one;
        # refused by reads alone before any claim, run, stamp or no-op, dry run included.
        _refuse_mixed_formats(session, label, version=version)
        if existing is None and archive_path is not None:
            from firecube.maintenance.release.retention import (
                refuse_existing_archive,
                refuse_v2_archive,
            )

            # Refused before any claim, run, stamp or inventory; the step checks again under the claim.
            refuse_existing_archive(archive_path, version=version)
            refuse_v2_archive(manager, label, version=version)
        if existing is None and retain_versions:
            from firecube.maintenance.release.versions import preflight_version_retention

            # Read-only refusals before any claim, run or write; the step lists again under the claim.
            versions_plan = preflight_version_retention(session, version=version)
        if existing is not None:
            # Read-only refusal or no-op before any claim or run.
            _require_match(manager, label, existing)
            _require_recorded_retention(
                existing, archive=archive, retain_versions=retain_versions, inventory=inventory
            )
            current = manager.current_release(label)
            if current is not None and current.version == version:
                report(f"release {version!r} is current already")
                if dry_run:
                    return _existing_plan(existing, "already-current")
                return ReleaseCreateResult(
                    outcome=OUTCOME_ALREADY_CURRENT,
                    run_id=None,
                    release=to_release_record(existing),
                    documents=(),
                )
        if dry_run:
            _refuse_held_maintenance(manager, label)
            if existing is not None:
                report(f"would make release {version!r} current; no other file is written")
                return _existing_plan(existing, "resume")
            return _new_plan(
                manager=manager,
                product=label,
                version=version,
                note=note,
                archive=archive,
                archive_full=archive_full,
                inventory=inventory,
                retention=versions_plan,
                report=report,
            )
        run_id = f"{_RUN_PREFIX}{uuid.uuid4()}"
        handle = manager.acquire_exclusive_maintenance(product=label, run_id=run_id)
        try:
            return _run(
                opened=product,
                manager=manager,
                product=label,
                version=version,
                note=note,
                run_id=run_id,
                report=report,
                warn=warn,
                archive=archive,
                archive_full=archive_full,
                retain_versions=retain_versions,
                inventory=inventory,
            )
        finally:
            try:
                handle.release()
            except Exception as exc:
                warn(
                    Message(
                        "Warning: claim {claim_domain} not released: {error}",
                        claim_domain=handle.info.domain,
                        error=_error_text(exc),
                    )
                )
    finally:
        _close(manager, warn)


def _run(
    *,
    opened: Product,
    manager: ChunkManager,
    product: str,
    version: str,
    note: str | None,
    run_id: str,
    report: Callable[[str], None],
    warn: Callable[[str], None],
    archive: StorageUri | None,
    archive_full: bool,
    retain_versions: bool = False,
    inventory: bool = False,
) -> ReleaseCreateResult:
    """Record the run, finish the release from its checkpoints, and record the outcome."""
    session = opened.session
    scope_meta: dict[str, Any] = {
        "run_kind": MAINTENANCE_OP_RELEASE_CREATE,
        "version": version,
        "note": note,
    }
    retain: Callable[[str], Mapping[str, Any]] | None = None
    resume: Callable[[], tuple[str, Mapping[str, Any]] | None] | None = None
    if archive is not None:
        from firecube.maintenance.release.retention import zip_retention

        scope_meta.update(archive=archive.to_str(), archive_full=archive_full)
        retain = zip_retention(
            opened=opened,
            manager=manager,
            product=product,
            version=version,
            run_id=run_id,
            archive=archive,
            archive_full=archive_full,
            report=report,
            warn=warn,
        )
    elif retain_versions:
        from firecube.maintenance.release.versions import versions_retention

        scope_meta.update(retain_versions=True)
        retain = versions_retention(
            session=session,
            manager=manager,
            product=product,
            version=version,
            run_id=run_id,
            report=report,
        )
    elif inventory:
        from firecube.maintenance.release.retention import (
            inventory_retention,
            resume_inventory_retention,
        )

        scope_meta.update(inventory=True)
        retain = inventory_retention(
            manager=manager, product=product, version=version, run_id=run_id, report=report
        )
        resume = partial(
            resume_inventory_retention,
            manager=manager,
            product=product,
            version=version,
            run_prefix=_RUN_PREFIX,
            report=report,
        )
    started = False
    try:
        manager.record_maintenance_started(
            product=product, run_id=run_id, op=MAINTENANCE_OP_RELEASE_CREATE, scope_meta=scope_meta
        )
        started = True
        written: list[str] = []

        def stamp() -> None:
            written.extend(
                _stamp_release(
                    session=session,
                    manager=manager,
                    product=product,
                    version=version,
                    run_id=run_id,
                    report=report,
                )
            )

        def take_snapshot() -> str:
            snapshot = manager.take_snapshot(
                product, run_id=run_id, trigger=_SNAPSHOT_TRIGGER, consistency="coherent"
            )
            report(f"snapshot {snapshot.snapshot_id}")
            return snapshot.snapshot_id

        stored, outcome = _checkpoints(
            manager=manager,
            product=product,
            version=version,
            run_id=run_id,
            note=note,
            take_snapshot=take_snapshot,
            stamp=stamp,
            report=report,
            retain=retain,
            archive=archive,
            retain_versions=retain_versions,
            inventory=inventory,
            resume=resume,
        )
        scope_meta.update(
            outcome=outcome,
            snapshot=stored.snapshot,
            previous=stored.previous,
            documents_written=len(written),
        )
        manager.record_maintenance_completed(
            product=product, run_id=run_id, op=MAINTENANCE_OP_RELEASE_CREATE, scope_meta=scope_meta
        )
    except Exception as exc:
        try:
            if not started:
                manager.record_maintenance_started(
                    product=product,
                    run_id=run_id,
                    op=MAINTENANCE_OP_RELEASE_CREATE,
                    scope_meta=scope_meta,
                )
            manager.record_maintenance_failed(
                product=product,
                run_id=run_id,
                op=MAINTENANCE_OP_RELEASE_CREATE,
                scope_meta=scope_meta,
                error=str(exc),
            )
        except Exception as record_exc:
            warn(
                Message(
                    "Warning: release failure not recorded: {error}",
                    error=_error_text(record_exc),
                )
            )
        raise
    report(f"release {version!r} {outcome} in run {run_id}")
    return ReleaseCreateResult(
        outcome=outcome,
        run_id=run_id,
        release=to_release_record(stored),
        documents=tuple(written),
    )
