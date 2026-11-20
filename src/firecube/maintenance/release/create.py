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

import contextlib
import os
import uuid
from collections.abc import Callable, Mapping
from functools import partial
from typing import TYPE_CHECKING, Any, Final, Literal, cast, overload

from firecube.core.controlplane.types import (
    MAINTENANCE_OP_RELEASE_CREATE,
    RunAlreadyTerminalError,
)
from firecube.core.errors import CommandName, Message, Operation, Placeholder
from firecube.maintenance.release.admission import (
    ArtifactKind,
    _admit_artifact,
    _admit_output,
    _as_release_refusal,
    _check_version,
    _refuse_held_maintenance,
    _require_match,
    _require_recorded,
    _unmet,
)
from firecube.maintenance.release.errors import (
    _RUN_PREFIX,
    OUTCOME_ALREADY_CURRENT,
    OUTCOME_CREATED,
    OUTCOME_RESUMED,
    ReleaseCreateResult,
    ReleaseNotReadyError,
    ReleaseOutcome,
    ReleasePlan,
    ReleaseRefusedError,
)
from firecube.maintenance.release.plan import existing_plan, new_plan
from firecube.maintenance.release.records import (
    _ignore_line,
    applied_metadata_revisions,
    build_release,
    to_release_record,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.metadata_snapshots import SnapshotRecord
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.controlplane.types import Inventory
    from firecube.core.filesystem import StorageFilesystemFull
    from firecube.core.product.open import Product
    from firecube.core.storage.uri import StorageUri
    from firecube.core.zarr.metadata_documents import MetadataDocument


_SNAPSHOT_TRIGGER: Final = "release-create"


def _error_text(exc: BaseException) -> str:
    """Return the `Message` an exception was raised with, else its text."""
    first = exc.args[0] if exc.args else None
    return first if isinstance(first, Message) else str(exc)


def _close(manager: ChunkManager, warn: Callable[[str], None]) -> None:
    try:
        manager.close()
    except Exception as exc:
        warn(Message("Warning: control plane not closed: {error}", error=_error_text(exc)))


def _not_ready(version: str, unmet: tuple[Message, ...]) -> ReleaseNotReadyError:
    return ReleaseNotReadyError(
        Message("{unmet} Nothing is written.", unmet=Message.join(" ", unmet)),
        version=version,
        unmet=unmet,
    )


@overload
def create_release_for_product(
    product: Product,
    *,
    version: str,
    output: StorageUri | None = ...,
    retain_versions: bool = ...,
    note: str | None = ...,
    report: Callable[[str], None] = ...,
    warn: Callable[[str], None] = ...,
    dry_run: Literal[False] = ...,
) -> ReleaseCreateResult: ...


@overload
def create_release_for_product(
    product: Product,
    *,
    version: str,
    output: StorageUri | None = ...,
    retain_versions: bool = ...,
    note: str | None = ...,
    report: Callable[[str], None] = ...,
    warn: Callable[[str], None] = ...,
    dry_run: Literal[True],
) -> ReleasePlan: ...


def create_release_for_product(
    product: Product,
    *,
    version: str,
    output: StorageUri | None = None,
    retain_versions: bool = False,
    note: str | None = None,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
    dry_run: bool = False,
) -> ReleaseCreateResult | ReleasePlan:
    """Create release `version` of an open product as one recorded maintenance run.

    Under the exclusive maintenance claim, the run records its start, then takes a
    coherent snapshot and an inventory. The inventory leaves out the run's own records.
    After a kill, the started run names the artifact, and a partial artifact stays.
    With `output` it writes a copied release: the digest inventory, and
    the artifact, a full zip archive when `output` ends in `.zip`, else a plain Zarr
    store. The artifact holds the inventory's objects, the release record and a
    `refs/current.json` naming the release, and is checked against them. With
    `retain_versions` it writes a pinned release: the version id of every object, and
    no bytes. Only then does it write the release record and publish
    `refs/current.json`. The run writes nothing into the product's Zarr documents.

    The product must be ready first. When the plugin that produced it declares a
    version attribute, the root attribute must equal `version`. When no plugin
    resolves, `report` receives one line saying the attribute is not checked.

    A version names one release. An existing record of the newest release whose
    snapshot still matches the live metadata is made current once its artifact or its
    version pins are checked; nothing else is rewritten.

    Args:
        product: The open product, from `open_product`.
        version: The release name, stored verbatim; only uniqueness is required.
        output: The artifact to write, `file://` or `s3://`; a `.zip` artifact is local.
            Nothing may exist there. The zip writer reads each object whole.
        retain_versions: Pin the version id of every object instead. Experimental. The
            product must be on s3 with the fsspec driver and a versioned bucket.
        note: Free text kept in the record.
        report: Receives progress lines.
        warn: Receives each bookkeeping warning line, "Warning: " included.
        dry_run: Make every refusal the run would make from reads only, and return the
            plan with what the run would write and what the product does not meet.
            The call writes nothing and hashes no object.

    Returns:
        The outcome, the run and the release record; with `dry_run`, the plan.

    Raises:
        TypeError: `version` or `note` is not a string.
        UnicodeEncodeError: `version` or `note` cannot be encoded as UTF-8.
        ReleaseVersionUnstorableError: A storage driver cannot write, list or read the
            record of `version`. Nothing is written.
        ReleaseNotReadyError: The product is not ready; each message names the command to
            run first. Nothing is written.
        ReleaseRefusedError: Not exactly one of `output` and `retain_versions` is given,
            a `.zip` `output` is not local, something exists at `output`, the bucket
            pins no versions, an existing record names another artifact or is not the
            newest release, or the artifact or the version pins differ from the inventory.
        ReleaseConflictError: A record of `version` exists, and the live metadata differs
            from its snapshot.
        ManifestError: The inventory refuses a key, or the metadata documents changed
            while it was taken.
        ArchiveConversionError: The artifact could not be written; it is removed.
        ClaimConflictError: Another owner holds the exclusive maintenance claim.
        ProductUnderMaintenanceError: With `dry_run`, another owner holds the exclusive
            maintenance claim.
        ExclusiveMaintenanceRefusedError: Other claims or unfinished runs exist.
    """
    _check_version(version, note)
    kind = _admit_output(version, output, retain_versions)
    # An operation-local manager, closed in `finally`: the handle's own manager lives on.
    session = product.session
    manager = session.control_plane()
    label = session.product.product_name
    try:
        # Refuse an unstorable record name before a driver reads it.
        manager.check_release_version(label, version)
        existing = manager.find_release(label, version)
        if existing is not None:
            return _existing(
                product,
                manager,
                label,
                existing,
                output=output,
                report=report,
                warn=warn,
                dry_run=dry_run,
            )
        from firecube.core.controlplane.metadata_snapshots import latest_snapshot_id

        # The run's snapshot reads this ref; refuse a bad one before any write.
        latest_snapshot_id(cast("StorageFilesystemFull", session.fs()), session.product.product_uri)
        unmet, attribute = _unmet(
            session, manager, label, version=version, kind=kind, report=report
        )
        if unmet and not dry_run:
            raise _not_ready(version, unmet)
        if output is not None:
            _admit_artifact(product, version=version, kind=kind, output=output)
        else:
            from firecube.maintenance.release.versions import preflight_version_inventory

            count = preflight_version_inventory(session, version=version)
            report(f"the bucket holds a version id for each of {count} current objects")
        if dry_run:
            _refuse_held_maintenance(manager, label)
            report(f"would record release {version!r} and make it current; nothing is written")
            return new_plan(
                version=version,
                kind=kind,
                output=output,
                note=note,
                version_attribute=attribute,
                unmet=unmet,
            )
        run_id = f"{_RUN_PREFIX}{uuid.uuid4()}"
        handle = manager.acquire_exclusive_maintenance(product=label, run_id=run_id)
        try:
            return _run(
                product,
                manager,
                label,
                version=version,
                kind=kind,
                output=output,
                note=note,
                run_id=run_id,
                report=report,
                warn=warn,
            )
        finally:
            _release_claim(handle, warn)
    finally:
        _close(manager, warn)


def _release_claim(handle: Any, warn: Callable[[str], None]) -> None:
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


def _resume_state(
    manager: ChunkManager, label: str, existing: StoredRelease
) -> Literal["already-current", "resume"]:
    """Return whether an existing record is current already or can be made current.

    Raises:
        ReleaseConflictError: The live metadata differs from the record's snapshot.
        ReleaseRefusedError: Another release was recorded after it.
    """
    version = existing.version
    _require_match(manager, label, existing)
    current = manager.current_release(label)
    if current is not None and current.version == version:
        return "already-current"
    newest = manager.list_releases(label)[-1]
    if newest.version != version:
        raise ReleaseRefusedError(
            Message(
                "Release {version!r} exists, and release {newest!r} was recorded after it. "
                "A record is never rewritten and the current release never moves back, so "
                "choose another version.",
                version=version,
                newest=newest.version,
            ),
            version=version,
        )
    return "resume"


def _require_artifact(
    product: Product, manager: ChunkManager, label: str, existing: StoredRelease
) -> None:
    """Refuse to resume a release whose artifact or version pins no longer hold its inventory.

    Raises:
        ReleaseRefusedError: The artifact is missing or holds other objects than recorded,
            or a pinned version is lost, or the bucket settings changed since the record.
    """
    from firecube.core.controlplane.releases import RELEASE_KIND_COPIED, RELEASE_KIND_PINNED
    from firecube.maintenance.release.verify import _verify_artifact

    if existing.kind == RELEASE_KIND_PINNED:
        _require_pins(product, manager, existing)
        return
    if existing.kind != RELEASE_KIND_COPIED:
        return
    check = _verify_artifact(product, manager, label, existing)
    if check.holds:
        return
    raise ReleaseRefusedError(
        Message(
            "Release {version!r} is recorded, and its artifact {artifact} does not hold what "
            "its inventory records: {state}, {lost} lost, {changed} changed, {added} added. "
            "A record is never rewritten, so it is not made current; choose another version.",
            version=existing.version,
            artifact=existing.artifact,
            state=check.archive or check.inventory,
            lost=len(check.lost_keys),
            changed=len(check.changed_keys),
            added=len(check.added_keys),
        ),
        version=existing.version,
    )


def _require_pins(product: Product, manager: ChunkManager, existing: StoredRelease) -> None:
    """Refuse to resume a pinned release whose version pins no longer hold, checking every pin.

    Raises:
        ReleaseRefusedError: A pinned version is lost, or the bucket's versioning or
            lifecycle differs from the recorded one.
    """
    from firecube.maintenance.release.versions import verify_versions

    check = verify_versions(product.session, manager, existing, None)
    if check.holds:
        return
    raise ReleaseRefusedError(
        Message(
            "Release {version!r} is recorded, and its version pins do not hold: {lost} of "
            "{checked} pinned versions lost, bucket versioning {versioning}, lifecycle "
            "{lifecycle}. A record is never rewritten, so it is not made current; choose "
            "another version.",
            version=existing.version,
            lost=check.lost,
            checked=check.checked_count,
            versioning=check.versioning,
            lifecycle=check.lifecycle,
        ),
        version=existing.version,
    )


def _existing(
    product: Product,
    manager: ChunkManager,
    label: str,
    existing: StoredRelease,
    *,
    output: StorageUri | None,
    report: Callable[[str], None],
    warn: Callable[[str], None],
    dry_run: bool,
) -> ReleaseCreateResult | ReleasePlan:
    """Make the newest recorded release current, or report it current; write nothing else.

    The checks run again under the claim. The run is then recorded as started, and the
    artifact or the version pins are checked against the inventory before the ref is
    published.

    Raises:
        ReleaseConflictError: The live metadata differs from the record's snapshot.
        ReleaseRefusedError: The record names another artifact, is not the newest release,
            or its artifact or version pins no longer hold its inventory.
    """
    version = existing.version
    _require_recorded(existing, output=output)
    already = ReleaseCreateResult(
        outcome=OUTCOME_ALREADY_CURRENT, run_id=None, release=to_release_record(existing)
    )
    if _resume_state(manager, label, existing) == "already-current":
        report(f"release {version!r} is current already")
        return existing_plan(existing, "already-current") if dry_run else already
    if dry_run:
        _refuse_held_maintenance(manager, label)
        report(f"would make release {version!r} current; no other file is written")
        return existing_plan(existing, "resume")
    run_id = f"{_RUN_PREFIX}{uuid.uuid4()}"
    handle = manager.acquire_exclusive_maintenance(product=label, run_id=run_id)
    scope_meta: dict[str, Any] = {
        "run_kind": MAINTENANCE_OP_RELEASE_CREATE,
        "version": version,
        "kind": existing.kind,
        "artifact": existing.artifact,
    }
    try:
        # Read again under the claim: another release may have been recorded or made current.
        if _resume_state(manager, label, existing) == "already-current":
            report(f"release {version!r} is current already")
            return already
        started = False
        try:
            _record_start(manager, label, run_id, scope_meta)
            started = True
            _require_artifact(product, manager, label, existing)
            manager.publish_current_release(label, version, run_id=run_id)
        except BaseException as exc:
            _record_finish(manager, label, run_id, scope_meta, warn, started=started, error=exc)
            raise
        report(f"release {version!r} recorded before; made it current")
        scope_meta.update(outcome=OUTCOME_RESUMED, snapshot=existing.snapshot)
        _record_finish(manager, label, run_id, scope_meta, warn, started=True)
    finally:
        _release_claim(handle, warn)
    report(f"release {version!r} {OUTCOME_RESUMED} in run {run_id}")
    return ReleaseCreateResult(
        outcome=OUTCOME_RESUMED, run_id=run_id, release=to_release_record(existing)
    )


def _record_start(
    manager: ChunkManager, label: str, run_id: str, scope_meta: Mapping[str, Any]
) -> None:
    """Record the run as started before its first write, so an abandon finds it after a kill."""
    manager.record_maintenance_started(
        product=label, run_id=run_id, op=MAINTENANCE_OP_RELEASE_CREATE, scope_meta=dict(scope_meta)
    )


def _record_finish(
    manager: ChunkManager,
    label: str,
    run_id: str,
    scope_meta: Mapping[str, Any],
    warn: Callable[[str], None],
    *,
    started: bool,
    error: BaseException | None = None,
) -> None:
    """Record the run's outcome, and its start when that was not recorded; warn on a failure.

    A failure record refused because the run is terminal warns, so the caller's exception stands.

    Raises:
        RunAlreadyTerminalError: Another process ended the run before its completion record.
    """
    op = MAINTENANCE_OP_RELEASE_CREATE
    meta = dict(scope_meta)
    try:
        if not started:
            manager.record_maintenance_started(product=label, run_id=run_id, op=op, scope_meta=meta)
        if error is None:
            manager.record_maintenance_completed(
                product=label, run_id=run_id, op=op, scope_meta=meta
            )
        else:
            text = str(error) or type(error).__name__  # an interruption has no message
            manager.record_maintenance_failed(
                product=label, run_id=run_id, op=op, scope_meta=meta, error=text
            )
    except RunAlreadyTerminalError as exc:
        if error is None:
            raise  # the run is not this process's to record; a success would be false
        warn(
            Message(
                "Warning: release run {run_id} failure not recorded: {error}",
                run_id=run_id,
                error=_error_text(exc),
            )
        )
    except Exception as exc:
        warn(
            Message(
                "Warning: release run {run_id} not recorded: {error}. The run may stay started; "
                "to give it up, run {abandon}.",
                run_id=run_id,
                error=_error_text(exc),
                abandon=Operation(
                    "abandon_run",
                    target=manager.get_product_root(label),
                    run_id=run_id,
                    reason=Placeholder('"<reason>"'),
                ),
            )
        )


def _take_inventory(
    product: Product,
    manager: ChunkManager,
    label: str,
    *,
    version: str,
    kind: ArtifactKind,
    documents: list[MetadataDocument],
    run_id: str,
    report: Callable[[str], None],
) -> tuple[str, Inventory | None]:
    """Write the release's inventory; return its id and, for a copied release, the inventory.

    A digest inventory is paired with the metadata documents captured before the snapshot.
    Neither kind lists the records of run `run_id`, the release run itself.

    Raises:
        ManifestError: The inventory refuses a key, or a metadata document changed while
            it was taken.
        ReleaseRefusedError: The bucket pins no versions.
    """
    if kind == "pinned":
        from firecube.maintenance.release.versions import take_version_inventory

        inventory_id = take_version_inventory(
            product.session, manager, label, version=version, report=report, exclude_run=run_id
        )
        return inventory_id, None
    from firecube.core.controlplane.snapshot_inventory import take_paired_inventory

    inventory = take_paired_inventory(
        documents,
        partial(manager.take_digest_inventory, label, exclude_run=run_id),
        partial(manager.enumerate_metadata_documents, label),
    )
    inventory_id = manager.write_inventory(label, inventory)
    report(f"inventory {inventory_id} lists {len(inventory.objects)} objects")
    return inventory_id, inventory


def _write_artifact(
    product: Product,
    release: StoredRelease,
    inventory: Inventory,
    *,
    kind: ArtifactKind,
    output: StorageUri,
    snapshot: SnapshotRecord,
    report: Callable[[str], None],
) -> Mapping[str, bytes]:
    """Write the copied release's artifact and check it; return the documents it adds.

    Raises:
        ReleaseRefusedError: The artifact differs from the inventory and the documents.
        ArchiveConversionError: The artifact could not be written; nothing is left of it.
    """
    from firecube.core.controlplane.releases import artifact_documents
    from firecube.maintenance.archive import full_marker, write_store_artifact, write_zip_artifact

    documents = artifact_documents(release, inventory)
    count = len({item.key for item in inventory.objects} | documents.keys())
    with _as_release_refusal(release.version):
        if kind == "zip":
            marker = full_marker(
                version=release.version, inventory=release.inventory, manifest=snapshot.manifest
            )
            size = write_zip_artifact(
                product.session, inventory, path=output.path, documents=documents, marker=marker
            )
        else:
            size = write_store_artifact(
                product, inventory, destination=output, documents=documents
            ).bytes_copied
    report(f"artifact {output.to_str()} holds {count} objects, checked; {size} bytes")
    return documents


def _no_record_committed(
    manager: ChunkManager, label: str, release: StoredRelease, *, warn: Callable[[str], None]
) -> bool:
    """Return whether a fresh read establishes that no record of `release`'s version exists.

    Any other answer keeps the artifact: a record of this run commits the release, and an
    unreadable or foreign record leaves it undecided. Each such case warns.
    """
    keeps = Message(
        "The artifact {artifact} is kept; run {release_create} again to finish the release or "
        "to see why it is refused.",
        artifact=release.artifact,
        release_create=CommandName(("release", "create"), library="create_release_for_product"),
    )
    try:
        found = manager.find_release(label, release.version)
    except Exception as exc:
        warn(
            Message(
                "Warning: whether release {version!r} was recorded cannot be read: {error}. "
                "{keeps}",
                version=release.version,
                error=_error_text(exc),
                keeps=keeps,
            )
        )
        return False
    if found is None:
        return True
    ours = (found.created_by_run, found.snapshot, found.inventory) == (
        release.created_by_run,
        release.snapshot,
        release.inventory,
    )
    warn(
        Message(
            "Warning: release {version!r} {state}. {keeps}",
            version=release.version,
            state="was recorded before the failure" if ours else "has a record of another run",
            keeps=keeps,
        )
    )
    return False


def _discard_artifact(
    product: Product,
    *,
    kind: ArtifactKind,
    output: StorageUri,
    inventory: Inventory,
    documents: Mapping[str, bytes],
    warn: Callable[[str], None],
) -> None:
    """Remove the artifact of a release that failed before its record; warn on a failure."""
    from firecube.maintenance.archive import discard_store_artifact

    if kind == "zip":
        try:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(output.path)
        except OSError as exc:
            warn(
                Message(
                    "Warning: artifact {artifact} not removed: {error}",
                    artifact=output.to_str(),
                    error=str(exc),
                )
            )
        return
    for failure in discard_store_artifact(product, output, inventory, documents):
        warn(
            Message(
                "Warning: artifact {artifact} not removed: {error}",
                artifact=output.to_str(),
                error=failure,
            )
        )


def _run(
    product: Product,
    manager: ChunkManager,
    label: str,
    *,
    version: str,
    kind: ArtifactKind,
    output: StorageUri | None,
    note: str | None,
    run_id: str,
    report: Callable[[str], None],
    warn: Callable[[str], None],
) -> ReleaseCreateResult:
    """Record the start, take the snapshot and the inventory, write the artifact and the record.

    A kill after the start leaves a started run for an abandon to find, and leaves any
    partial artifact in place. Any other failure, an interruption included, is recorded.
    """
    from firecube.core.controlplane.releases import RELEASE_KIND_COPIED, RELEASE_KIND_PINNED

    release_kind = RELEASE_KIND_PINNED if output is None else RELEASE_KIND_COPIED
    artifact = None if output is None else output.to_str()
    # Admitted before the claim; read again under it, so a change in between refuses.
    unmet, _attribute = _unmet(
        product.session, manager, label, version=version, kind=kind, report=None
    )
    if unmet:
        raise _not_ready(version, unmet)
    if output is None:
        # The pinned lifecycle, versioning and listing checks, again under the claim and
        # before the start record and the snapshot, so a refusal leaves neither behind.
        from firecube.maintenance.release.versions import preflight_version_inventory

        preflight_version_inventory(product.session, version=version)
    scope_meta: dict[str, Any] = {
        "run_kind": MAINTENANCE_OP_RELEASE_CREATE,
        "version": version,
        "note": note,
        "kind": release_kind,
        "artifact": artifact,
    }
    written: tuple[StoredRelease, Inventory, Mapping[str, bytes]] | None = None
    started = recorded = False
    try:
        # Before the first capture: a start record may write `.firecube/schema.json`.
        _record_start(manager, label, run_id, scope_meta)
        started = True
        documents = manager.enumerate_metadata_documents(label)
        snapshot = manager.take_snapshot(
            label, run_id=run_id, trigger=_SNAPSHOT_TRIGGER, consistency="coherent"
        )
        report(f"snapshot {snapshot.snapshot_id}")
        scope_meta["snapshot"] = snapshot.snapshot_id
        inventory_id, inventory = _take_inventory(
            product,
            manager,
            label,
            version=version,
            kind=kind,
            documents=documents,
            run_id=run_id,
            report=report,
        )
        scope_meta["inventory"] = inventory_id
        release = build_release(
            version=version,
            kind=release_kind,
            snapshot=snapshot.snapshot_id,
            inventory=inventory_id,
            artifact=artifact,
            metadata_revisions=applied_metadata_revisions(product),
            note=note,
            run_id=run_id,
        )
        if output is not None and inventory is not None:
            added = _write_artifact(
                product,
                release,
                inventory,
                kind=kind,
                output=output,
                snapshot=snapshot,
                report=report,
            )
            written = (release, inventory, added)
        manager.create_release(label, release)
        recorded = True
        report(f"recorded release {version!r} at snapshot {snapshot.snapshot_id}")
        manager.publish_current_release(label, version, run_id=run_id)
        report(f"release {version!r} is current")
    except BaseException as exc:
        if (
            written is not None
            and not recorded
            and output is not None
            and _no_record_committed(manager, label, written[0], warn=warn)
        ):
            _discard_artifact(
                product,
                kind=kind,
                output=output,
                inventory=written[1],
                documents=written[2],
                warn=warn,
            )
        _record_finish(manager, label, run_id, scope_meta, warn, started=started, error=exc)
        raise
    outcome: ReleaseOutcome = OUTCOME_CREATED
    scope_meta["outcome"] = outcome
    _record_finish(manager, label, run_id, scope_meta, warn, started=True)
    report(f"release {version!r} {outcome} in run {run_id}")
    return ReleaseCreateResult(outcome=outcome, run_id=run_id, release=to_release_record(release))
