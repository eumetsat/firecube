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

from firecube.core.controlplane.types import MAINTENANCE_OP_ARCHIVE_RESTORE
from firecube.core.errors import (
    ExclusiveMaintenanceRefusedError,
    Message,
    ProductUnderMaintenanceError,
)
from firecube.maintenance._run import MaintenanceRun, RunRecordFields
from firecube.maintenance.archive.claims import _claim_refusals_as_archive_errors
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
    from firecube.core.controlplane.manager import ChunkManager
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
    before it touches the target. On failure or interrupt it tries to record the run as
    failed, warns through `warn` if that fails, and raises the original error either way.
    The completion record refuses a run that another process abandoned. The call always
    releases the claim and closes the control plane.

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
    The claim stamps an unstamped target with the product's label; the restore writes no
    stamp before the claim.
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
        ArchiveClaimError: The product holds a claim of another owner, an unfinished or
            damaged run, or another owner holds its exclusive maintenance claim, before or
            at the claim; the call tries to record the run as started and failed, once
            each. The dry run records no run.
        ClaimLostError: Another process released or took over the run's claim before the
            completion record; the call records the run as failed.
        RunAlreadyTerminalError: Another process abandoned the run; the run stays abandoned.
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
    # Archive restore is recorded as a first-class WAL run, so the audit trail
    # shows when a product was restored from an archive, what the source archive
    # was, and whether the restore succeeded or failed. One manager serves the
    # whole restore: an overwrite keeps the claim and this run's records
    # (`keep_run_id`), so the cached WAL writer stays valid.
    restore_run_id = f"archive-restore-{uuid.uuid4()}"
    target_uri_str = product.identity.product_uri.to_str()
    slice_meta: dict[str, Any] = {
        "run_kind": "archive_restore",
        "source_archive": archive,
        "target_product": target_uri_str,
    }
    record_fields = {
        "output_path": target_uri_str,
        "output_format": "zarr",
        "size": 0,
        "meta": {**slice_meta, "run_id": restore_run_id},
    }

    def new_run(manager: ChunkManager, label: str) -> MaintenanceRun:
        return MaintenanceRun(
            manager,
            product=label,
            op=MAINTENANCE_OP_ARCHIVE_RESTORE,
            run_id=restore_run_id,
            scope_meta=slice_meta,
            exclusive=False,
            run_record=RunRecordFields(
                target_uri=target_uri_str, output_format="zarr", meta=record_fields["meta"]
            ),
            warn=warn,
        )

    plan, claim_refusal, run = _preflight_restore(
        product,
        archive=archive,
        archive_path=archive_path,
        archive_format=archive_format,
        overwrite=overwrite,
        source=source,
        new_run=new_run,
    )
    try:
        if dry_run:
            if claim_refusal is not None:
                raise claim_refusal
            return plan
        return _restore_under_run(
            product,
            run,
            plan,
            claim_refusal,
            archive=archive,
            archive_format=archive_format,
            overwrite=overwrite,
            report=report,
            warn=warn,
            record_fields=record_fields,
        )
    finally:
        try:
            run.manager.close()
        except Exception as exc:
            warn(
                Message(
                    "Warning: control plane of {product_uri} not closed: {error}",
                    product_uri=target_uri_str,
                    error=_error_text(exc),
                )
            )


def _record_refused_restore(
    run: MaintenanceRun,
    error: str,
    *,
    record_fields: dict[str, Any],
    warn: Callable[[str], None],
) -> None:
    """Record a restore that admission or its claim refused as started, then failed.

    A refusal by another owner's exclusive claim is recorded failed by the control plane
    when it refuses the start, so the call adds nothing then. A failed record warns and
    never raises, so the refusal stands.
    """
    manager = run.manager
    try:
        try:
            manager.record_run_started(product=run.product, run_id=run.run_id, **record_fields)
        except ProductUnderMaintenanceError:
            return
        manager.record_maintenance_started(
            product=run.product, run_id=run.run_id, op=run.op, scope_meta=run.scope_meta
        )
        manager.record_run_failed(
            product=run.product, run_id=run.run_id, **record_fields, error=error
        )
        manager.record_maintenance_failed(
            product=run.product,
            run_id=run.run_id,
            op=run.op,
            scope_meta=run.scope_meta,
            error=error,
        )
    except Exception as exc:
        warn(
            Message(
                "Warning: archive restore failure not recorded: {error}",
                error=_error_text(exc),
            )
        )


def _restore_under_run(
    product: Product,
    run: MaintenanceRun,
    plan: ArchiveRestorePlan,
    claim_refusal: ArchiveClaimError | None,
    *,
    archive: str,
    archive_format: str,
    overwrite: bool,
    report: Callable[[str], None],
    warn: Callable[[str], None],
    record_fields: dict[str, Any],
) -> ArchiveRestoreResult:
    """Restore the admitted archive under the run's claim and record the run."""
    is_zip = archive_format == "zip"
    # Call-time imports: callers and tests replace these converters on their modules.
    from firecube.core.archive._common import refuse_other_product_label
    from firecube.core.archive.tensogram.restore import tgm_to_zarr
    from firecube.core.archive.zip.archive import zip_to_zarr
    from firecube.core.archive.zip.backup_chain import restore_backup_chain

    session = product.session
    source = plan.source
    product_name = plan.label
    target_uri_str = plan.target
    backup_chain = source.backup_chain
    restore_source = source.archive_path
    if claim_refusal is not None:
        # The admission's refusal is recorded here, as an acquisition refusal is.
        _record_refused_restore(run, str(claim_refusal), record_fields=record_fields, warn=warn)
        raise claim_refusal
    with _claim_refusals_as_archive_errors(
        product=product_name, operation=MAINTENANCE_OP_ARCHIVE_RESTORE
    ):
        try:
            with run.claimed():
                # A stamp or a store written since the preflight refuses here, under the
                # claim and before the run. The converters check the target again before
                # they write.
                refuse_other_product_label(session, product_name)
                try:
                    _refuse_existing_target(
                        target_uri_str, archive_format=archive_format, overwrite=overwrite
                    )
                except FileExistsError as exc:
                    raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
                # The run is recorded before the restore touches the target.
                run.start()
                try:
                    if backup_chain is not None:
                        result = restore_backup_chain(
                            backup_chain,
                            target_uri_str,
                            session=session,
                            overwrite=overwrite,
                            keep_run_id=run.run_id,
                        )
                    elif is_zip:
                        result = zip_to_zarr(
                            restore_source,
                            target_uri_str,
                            session=session,
                            overwrite=overwrite,
                            keep_run_id=run.run_id,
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
                            keep_run_id=run.run_id,
                        )
                    if not result.get("variables") and not result.get("groups"):
                        raise ValueError(
                            f"Archive restore produced no output: {restore_source!r} "
                            f"may be empty or not a valid {'zip' if is_zip else 'tensogram'} "
                            "archive."
                        )
                except (FileExistsError, ImportError, ValueError) as exc:
                    raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
                run.complete()
        except ExclusiveMaintenanceRefusedError as exc:
            # A claim taken since the admission refused the run before its start.
            _record_refused_restore(run, str(exc), record_fields=record_fields, warn=warn)
            raise
    return ArchiveRestoreResult(run_id=run.run_id, summary=result)
