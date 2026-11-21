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

"""Restore a local .zip or .tgm archive into a product as a recorded run."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, overload

from firecube.core.controlplane._run_state import RunState
from firecube.core.controlplane.types import MAINTENANCE_OP_ARCHIVE_RESTORE
from firecube.core.errors import Message, ProductUnderMaintenanceError
from firecube.maintenance.archive.claims import _acquire_maintenance_claim, _release_claim
from firecube.maintenance.archive.errors import (
    ArchiveClaimError,
    ArchiveConversionError,
    _error_text,
    _ignore_line,
)
from firecube.maintenance.archive.restore_preflight import (
    ArchiveRestorePlan,
    _preflight_restore,
    _refuse_existing_target,
)
from firecube.maintenance.archive.restore_source import ArchiveRestoreSource

if TYPE_CHECKING:
    from firecube.core.product.open import Product


@dataclass(frozen=True)
class ArchiveRestoreResult:
    """What `restore_archive` restored.

    Attributes:
        run_id: The run recorded in the target product.
        summary: The restore's summary: `target`, `groups`, `variables`, `coordinates`
            and `controlplane_restored`.
    """

    run_id: str
    summary: Mapping[str, Any]


@overload
def restore_archive(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool = ...,
    report: Callable[[str], None] = ...,
    warn: Callable[[str], None] = ...,
    source: ArchiveRestoreSource | None = ...,
    dry_run: Literal[False] = ...,
) -> ArchiveRestoreResult: ...


@overload
def restore_archive(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool = ...,
    report: Callable[[str], None] = ...,
    warn: Callable[[str], None] = ...,
    source: ArchiveRestoreSource | None = ...,
    dry_run: Literal[True],
) -> ArchiveRestorePlan: ...


@overload
def restore_archive(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool = ...,
    report: Callable[[str], None] = ...,
    warn: Callable[[str], None] = ...,
    source: ArchiveRestoreSource | None = ...,
    dry_run: bool,
) -> ArchiveRestoreResult | ArchiveRestorePlan: ...


def restore_archive(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool = False,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
    source: ArchiveRestoreSource | None = None,
    dry_run: bool = False,
) -> ArchiveRestoreResult | ArchiveRestorePlan:
    """Restore a local .zip or .tgm archive into the product.

    The restore holds the product's maintenance claim and records its run as started
    before it touches the target. On failure it tries to record the run as failed, warns
    through `warn` if that fails, and raises the original error either way. An
    interrupt, `KeyboardInterrupt` or `SystemExit`, records no failure: a started run
    stays started. The call always releases the claim and closes the control plane.

    A zip archive whose marker says incremental is restored with its backup chain: the
    full backup first, then each incremental backup in order. The whole backup chain is
    checked before the claim and the run, so a refused backup chain writes nothing to
    the target.

    A zip archive's marker entry, when present, is checked before the claim and the run.
    A marker whose mode is full, and an archive without a marker, take the zip restore.

    The product's label must equal the label the archive records, as
    `read_restore_source` reads it; an archive that records none takes the product's.
    The call refuses an archive or a target with another label before the claim, and
    refuses the target's label again under it. No write replaces the target's label stamp.
    An unstamped target takes the zip archive's stamp before the claim.
    The dry run makes the same refusals before the claim and writes nothing.

    Args:
        product: The open target product, from `open_product`, under the label to restore.
        archive: The archive reference the run records.
        archive_path: The absolute local path of the archive file.
        archive_format: `"zip"` or `"tensogram"`.
        overwrite: Replace an existing store at the product's URI.
        report: Receives `"restored group: <group>"` after each tensogram group.
        warn: Receives each bookkeeping warning line, "Warning: " included.
        source: The archive as `read_restore_source` read it from `archive_path`; the
            call reads it itself when `None`.
        dry_run: Make the refusals from reads only and return the plan; take no claim
            and write nothing.

    Returns:
        The recorded run id and the restore's summary; with `dry_run`, the plan.

    Raises:
        ValueError: `archive_format` is unknown, or `source` was read from another path
            or format; the call reads and writes nothing.
        ProductLabelMismatchError: The archive or the target records another label than
            the product; the call refuses it before the claim, or under it before the run,
            and records no run.
        ProductLabelConflictError: The archive or an unstamped target holds run records
            that name several labels; the call refuses it before the claim.
        ArchiveClaimError: The product's held claims refuse the restore before the claim,
            the acquisition conflicts, or another owner holds the exclusive maintenance
            claim; the call tries to record the run as started and failed, once each. The
            dry run records no run.
        ArchiveConversionError: `read_restore_source` or the restore's first checks refuse
            the archive, or the target holds a store without `overwrite`; before the claim,
            or under it before the run, with no run record. Or the restore raises
            `FileExistsError`, `ImportError` or `ValueError`, or produces no output, and the
            call first tries to record the run as failed.
        FileNotFoundError: The archive file does not exist; the call records no run.
        BackupChainError: A zip marker is unreadable or malformed, the backup chain of an
            incremental backup is broken or holds a backup with another label, or a local
            target holds a symlink on a key's path; the call refuses it before the claim
            and records no run. A backup chain check that fails inside the run raises it
            after the call records the run failed.
    """
    plan, claim_refusal = _preflight_restore(
        product,
        archive=archive,
        archive_path=archive_path,
        archive_format=archive_format,
        overwrite=overwrite,
        source=source,
    )
    if dry_run:
        if claim_refusal is not None:
            raise claim_refusal
        return plan
    is_zip = archive_format == "zip"
    # Call-time imports: callers and tests replace these converters on their modules.
    from firecube.core.archive._common import refuse_other_product_label, seed_product_label
    from firecube.core.archive.tensogram.restore import tgm_to_zarr
    from firecube.core.archive.zip.archive import zip_to_zarr
    from firecube.core.archive.zip.backup_chain import restore_backup_chain

    session = product.session
    source = plan.source
    product_name = plan.label
    backup_chain = source.backup_chain
    if source.product_label is not None and source.label_stamp is not None:
        # The claim below stamps an unstamped target; the archive's stamp goes first, so
        # the restored product keeps the stamp it was archived with.
        seed_product_label(session, source.product_label, source.label_stamp)

    # Archive restore is recorded as a first-class WAL run, so the audit trail
    # shows when a product was restored from an archive, what the source archive
    # was, and whether the restore succeeded or failed. One manager serves the
    # whole restore: an overwrite keeps the claim and this run's records
    # (`keep_run_id`), so the cached WAL writer stays valid.
    restore_run_id = f"archive-restore-{uuid.uuid4()}"
    target_uri_str = plan.target
    slice_meta: dict[str, Any] = {
        "run_kind": "archive_restore",
        "source_archive": archive,
        "target_product": target_uri_str,
    }
    manager = session.control_plane()
    run_started = False
    start_refused = False

    def _record_started() -> None:
        nonlocal run_started, start_refused
        try:
            manager.record_run_started(
                product=product_name,
                run_id=restore_run_id,
                output_path=target_uri_str,
                output_format="zarr",
                size=0,
                meta={**slice_meta, "run_id": restore_run_id},
            )
        except ProductUnderMaintenanceError:
            # The start is recorded and the refusal recorded it failed: never start it again.
            start_refused = True
            raise
        run_started = True
        manager.record_maintenance_started(
            product=product_name,
            run_id=restore_run_id,
            op=MAINTENANCE_OP_ARCHIVE_RESTORE,
            scope_meta=slice_meta,
        )

    def _record_failure(error: str) -> None:
        # Warn, never raise: a raise here replaces the restore error.
        if start_refused:
            # The exclusive-maintenance refusal already recorded the run failed.
            return
        try:
            if not run_started:
                try:
                    _record_started()
                except ProductUnderMaintenanceError:
                    return
            manager.record_run_failed(
                product=product_name,
                run_id=restore_run_id,
                output_path=target_uri_str,
                output_format="zarr",
                size=0,
                meta={**slice_meta, "run_id": restore_run_id},
                error=error,
            )
            manager.record_maintenance_failed(
                product=product_name,
                run_id=restore_run_id,
                op=MAINTENANCE_OP_ARCHIVE_RESTORE,
                scope_meta=slice_meta,
                error=error,
            )
        except Exception as exc:
            warn(
                Message(
                    "Warning: archive restore failure not recorded: {error}",
                    error=_error_text(exc),
                )
            )

    restore_source = archive_path
    claim_handle: Any = None
    try:
        try:
            # The preflight's claim refusal is recorded here, as an acquisition refusal is.
            if claim_refusal is not None:
                raise claim_refusal
            _claim_domain, claim_handle = _acquire_maintenance_claim(
                manager=manager,
                product=product_name,
                operation="archive_restore",
                owner_id=restore_run_id,
                warn=warn,
            )
        except Exception as exc:
            _record_failure(str(exc))
            raise
        # A stamp or a store written since the preflight refuses here, under the claim and
        # before the run. The converters check the target again before they write.
        refuse_other_product_label(session, product_name)
        try:
            _refuse_existing_target(
                target_uri_str, archive_format=archive_format, overwrite=overwrite
            )
        except FileExistsError as exc:
            raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
        # The run is recorded before the restore touches the target; if that fails, nothing runs.
        try:
            _record_started()
        except ProductUnderMaintenanceError as exc:
            # The refusal already recorded the run failed; it surfaces as the archive's refusal.
            raise ArchiveClaimError(
                exc.message or str(exc), product=product_name, operation="archive_restore"
            ) from exc
        except Exception as exc:
            _record_failure(str(exc))
            raise

        try:
            if backup_chain is not None:
                result = restore_backup_chain(
                    backup_chain,
                    target_uri_str,
                    session=session,
                    overwrite=overwrite,
                    keep_run_id=restore_run_id,
                )
            elif is_zip:
                result = zip_to_zarr(
                    restore_source,
                    target_uri_str,
                    session=session,
                    overwrite=overwrite,
                    keep_run_id=restore_run_id,
                )
            else:
                result = tgm_to_zarr(
                    restore_source,
                    target_uri_str,
                    overwrite=overwrite,
                    session=session,
                    on_group_restored=lambda restored_group: report(
                        f"restored group: {restored_group or '/'}"
                    ),
                    keep_run_id=restore_run_id,
                )
            if not result.get("variables") and not result.get("groups"):
                raise ValueError(
                    f"Archive restore produced no output: {restore_source!r} "
                    f"may be empty or not a valid {'zip' if is_zip else 'tensogram'} archive."
                )
        except (FileExistsError, ImportError, ValueError) as exc:
            _record_failure(str(exc))
            raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
        except Exception as exc:
            _record_failure(str(exc))
            raise

        try:
            manager.record_run_terminal(
                product=product_name,
                run_id=restore_run_id,
                output_path=target_uri_str,
                output_format="zarr",
                size=0,
                meta=dict(slice_meta),
                status=RunState.COMPLETE,
            )
            manager.record_maintenance_completed(
                product=product_name,
                run_id=restore_run_id,
                op=MAINTENANCE_OP_ARCHIVE_RESTORE,
                scope_meta=slice_meta,
            )
        except Exception as exc:
            _record_failure(str(exc))
            raise
    finally:
        _release_claim(claim_handle, warn=warn)
        try:
            manager.close()
        except Exception as exc:
            warn(
                Message(
                    "Warning: control plane of {product_uri} not closed: {error}",
                    product_uri=target_uri_str,
                    error=_error_text(exc),
                )
            )

    return ArchiveRestoreResult(run_id=restore_run_id, summary=result)
