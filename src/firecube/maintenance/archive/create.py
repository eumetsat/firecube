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

"""Write a product or a plain Zarr store to a local .zip or .tgm archive."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, overload

from firecube.core.controlplane.types import MAINTENANCE_OP_ARCHIVE_CREATE
from firecube.core.errors import Message
from firecube.maintenance.archive.claims import _acquire_maintenance_claim, _release_claim
from firecube.maintenance.archive.create_paths import _refuse_existing_archive
from firecube.maintenance.archive.create_preflight import ArchiveCreatePlan, _preflight_create
from firecube.maintenance.archive.errors import (
    ArchiveConversionError,
    ArchiveRecordError,
    _error_text,
    _ignore_line,
)
from firecube.maintenance.archive.incremental import (
    ARCHIVE_RUN_PREFIX,
    _require_inventory_bytes,
    _Scope,
    _take_scope,
)

if TYPE_CHECKING:
    from firecube.core.product.open import Product


@dataclass(frozen=True)
class ArchiveCreateResult:
    """What `create_archive` wrote.

    Attributes:
        archive_format: `"zip"` or `"tensogram"`.
        target: The location of the written archive.
        file_size_bytes: The size of the written archive in bytes.
        run_id: The maintenance run recorded in the source product, or `None` for a
            plain Zarr store.
        tgm_summary: The tensogram conversion's summary, or `None` for a zip archive.
            Its keys include `groups`, `variables`, `skipped`, `time_range` and `time_ranges`.
        snapshot: The snapshot the run took, or `None` when it took none.
        inventory: The digest inventory the run recorded, or `None`.
        digest: The `sha256:<hex>` digest of the archive file, or `None` for a plain Zarr store.
        predecessor: The URI of the archive an incremental zip archive chains to, or `None`.
    """

    archive_format: str
    target: str
    file_size_bytes: int
    run_id: str | None
    tgm_summary: Mapping[str, Any] | None
    snapshot: str | None = None
    inventory: str | None = None
    digest: str | None = None
    predecessor: str | None = None


def _record_archive_create(
    *,
    manager,
    product: str,
    run_id: str,
    scope_meta: dict[str, Any],
    error: str | None = None,
) -> None:
    """Record a finished archive create as a maintenance run of the source product.

    Call it after the archive work, so the archive never contains an unfinished
    run. Record failures propagate to the caller.
    """
    manager.record_maintenance_started(
        product=product, run_id=run_id, op=MAINTENANCE_OP_ARCHIVE_CREATE, scope_meta=scope_meta
    )
    if error is None:
        manager.record_maintenance_completed(
            product=product, run_id=run_id, op=MAINTENANCE_OP_ARCHIVE_CREATE, scope_meta=scope_meta
        )
    else:
        manager.record_maintenance_failed(
            product=product,
            run_id=run_id,
            op=MAINTENANCE_OP_ARCHIVE_CREATE,
            scope_meta=scope_meta,
            error=error,
        )


def _record_archive_create_failure(
    *,
    manager,
    product: str,
    run_id: str,
    scope_meta: dict[str, Any],
    error: str,
    warn: Callable[[str], None],
) -> None:
    """Record a failed archive create, warning on a record failure so the archive error survives."""
    try:
        _record_archive_create(
            manager=manager, product=product, run_id=run_id, scope_meta=scope_meta, error=error
        )
    except Exception as exc:
        warn(
            Message("Warning: archive create failure not recorded: {error}", error=_error_text(exc))
        )


@overload
def create_archive(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool = ...,
    group: str | None = ...,
    variables: list[str] | None = ...,
    start_date: str | None = ...,
    end_date: str | None = ...,
    compression: str = ...,
    allow_nan: bool = ...,
    allow_inf: bool = ...,
    since: str | None = ...,
    warn: Callable[[str], None] = ...,
    holder_run_id: str | None = ...,
    keys: Iterable[str] | None = ...,
    marker: Mapping[str, Any] | None = ...,
    dry_run: Literal[False] = ...,
) -> ArchiveCreateResult: ...


@overload
def create_archive(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool = ...,
    group: str | None = ...,
    variables: list[str] | None = ...,
    start_date: str | None = ...,
    end_date: str | None = ...,
    compression: str = ...,
    allow_nan: bool = ...,
    allow_inf: bool = ...,
    since: str | None = ...,
    warn: Callable[[str], None] = ...,
    holder_run_id: str | None = ...,
    keys: Iterable[str] | None = ...,
    marker: Mapping[str, Any] | None = ...,
    dry_run: Literal[True],
) -> ArchiveCreatePlan: ...


@overload
def create_archive(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool = ...,
    group: str | None = ...,
    variables: list[str] | None = ...,
    start_date: str | None = ...,
    end_date: str | None = ...,
    compression: str = ...,
    allow_nan: bool = ...,
    allow_inf: bool = ...,
    since: str | None = ...,
    warn: Callable[[str], None] = ...,
    holder_run_id: str | None = ...,
    keys: Iterable[str] | None = ...,
    marker: Mapping[str, Any] | None = ...,
    dry_run: bool,
) -> ArchiveCreateResult | ArchiveCreatePlan: ...


def create_archive(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool = False,
    group: str | None = None,
    variables: list[str] | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    compression: str = "zstd",
    allow_nan: bool = True,
    allow_inf: bool = True,
    since: str | None = None,
    warn: Callable[[str], None] = _ignore_line,
    holder_run_id: str | None = None,
    keys: Iterable[str] | None = None,
    marker: Mapping[str, Any] | None = None,
    dry_run: bool = False,
) -> ArchiveCreateResult | ArchiveCreatePlan:
    """Write the product's store to a local .zip or .tgm archive.

    The call archives a product, a store with a control plane, under the product's
    maintenance claim. It records the run after it writes the archive, so the archive
    never holds the run. It only reads a plain Zarr store: no claim, no record.
    The call releases the claim and closes the control plane before it returns or raises.
    The dry run and the run make the same refusals before the claim.

    Unless the caller passes `keys` or `marker`, a product's run takes a snapshot, then a
    digest inventory, hashing every object. A zip archive then holds exactly the
    inventory's objects and a marker. With `since`, it is an incremental backup: the
    objects new or changed since the base's inventory, every metadata document, and the
    deleted keys in its marker. Its predecessor is the archive that recorded the base's
    inventory, so a restore applies the chain. The run records the snapshot, the
    inventory, the archive's digest and the predecessor.

    Args:
        product: The open source store, from `open_product`.
        archive: The archive reference the run records.
        archive_path: The absolute local path the archive is written to.
        archive_format: `"zip"` or `"tensogram"`.
        overwrite: Replace an existing archive at `archive_path`. An incremental archive
            ignores it and refuses an existing path.
        group: The one product group to archive, tensogram only.
        variables: The variable names to archive, tensogram only.
        start_date: The ISO 8601 start of the time range, tensogram only.
        end_date: The ISO 8601 end of the time range, tensogram only.
        compression: The tensogram codec. A zip archive ignores it.
        allow_nan: Allow NaN values in a tensogram archive.
        allow_inf: Allow Inf values in a tensogram archive.
        since: A release version, else a snapshot id, whose digest inventory is the base of
            an incremental zip archive. `None` writes a full archive.
        warn: Receives each bookkeeping warning line, "Warning: " included.
        holder_run_id: The run that holds the product's exclusive maintenance claim. Pass
            it to archive under that claim; the run record names it, and the snapshot is
            coherent. A plain store refuses it.
        keys: The product keys a zip archive holds; `None` archives every key.
        marker: The JSON object a zip archive holds at its reserved marker entry.
        dry_run: Make the refusals from reads only and return the plan; take no claim
            and write nothing.

    Returns:
        The written archive, its size, the recorded run, snapshot, inventory, digest and
        predecessor, and the tensogram summary; with `dry_run`, the plan.

    Raises:
        ValueError: `archive_format` is unknown, a tensogram archive gets `keys` or
            `marker`, or `since` comes with either; the call reads and writes nothing.
        ConfigurationError: A zip archive gets a group, a variable list or a date, or a
            tensogram archive gets `since`; the call reads and writes nothing.
        ArchiveRefusedError: Before the claim, something exists at `archive_path` of an
            incremental archive, `since` names no release and no snapshot,
            or a base without a digest inventory or a recorded archive, or a store that is
            not a product; the call writes nothing. Under the claim, the incremental
            archive would delete a key a chain restore refuses, or the zip archive's bytes
            differ from its inventory; the call records the run as failed.
        ArchiveClaimError: The product's claims refuse the archive, another owner holds
            its exclusive maintenance claim, or `holder_run_id` does not hold it or names a
            plain store; the call records no run. The dry run refuses held claims too.
        ProductLabelMismatchError: The product's store records another label, before the
            claim or at it; the call records no run. The dry run refuses it too.
        ProductLabelConflictError: An unstamped product's records name several labels; the
            call records no run.
        ArchiveConversionError: The archive path or the source fails the writer's first
            checks, before the claim or under it before the writer; the call records no run.
            Or the conversion raises `FileExistsError`, `ValueError`, `ImportError` or
            `CalendarArchiveError`, or the zip writer raises `RuntimeError` or `OSError`;
            for a product, the call first tries to record the run as failed.
        ArchiveRecordError: The call writes the archive, then fails to record the run.
    """
    plan, base = _preflight_create(
        product,
        archive=archive,
        archive_path=archive_path,
        archive_format=archive_format,
        overwrite=overwrite,
        group=group,
        variables=variables,
        start_date=start_date,
        end_date=end_date,
        compression=compression,
        holder_run_id=holder_run_id,
        keys=keys,
        marker=marker,
        since=since,
    )
    if dry_run:
        return plan
    if since is not None:
        # The preflight refused an existing path; the run never clobbers one that appears.
        overwrite = False
    # A caller that names the keys or the marker scopes the archive; otherwise the run does.
    self_scoped = plan.is_product and keys is None and marker is None
    # Only a caller that names a subset or a marker passes them on.
    zip_selection: dict[str, Any] = {}
    if keys is not None:
        zip_selection["keys"] = list(keys)
    if marker is not None:
        zip_selection["marker"] = marker
    # Call-time imports, here and in the zip branch: callers and tests replace the
    # converters on their modules.
    from firecube.core.archive.tensogram.converter import CalendarArchiveError, zarr_to_tgm

    run_id = f"{ARCHIVE_RUN_PREFIX}{uuid.uuid4()}"
    session = product.session
    product_name = product.label
    source_uri = product.identity.product_uri
    scope_meta: dict[str, Any] = {
        "run_kind": "archive_create",
        "source_product": source_uri.to_str(),
        "target_archive": archive,
        "archive_format": archive_format,
        "group": group,
        "start_date": start_date,
        "end_date": end_date,
        "variables": variables,
        "since": since,
    }
    if holder_run_id is not None:
        scope_meta["holder_run_id"] = holder_run_id
    if not self_scoped:
        # The caller's marker names the inventory and the predecessor; its own record
        # names the snapshot. Transitional exception to D8 (2026-11-10): snapshot is None
        # here until release create stops passing keys and marker.
        scope_meta.update(
            snapshot=None,
            inventory=None if marker is None else marker.get("inventory"),
            mode=None if marker is None else marker.get("mode"),
            predecessor=None if marker is None else marker.get("previous_backup_uri"),
        )
    scope: _Scope | None = None
    digest: str | None = None
    # A plain Zarr store stays a pure read: no claim, no record, nothing written to it.
    # The call builds and closes its own manager: a handle built outside `open_product`
    # has no block that would close one.
    manager = session.control_plane() if plan.is_product else None
    claim_handle: Any = None
    tgm_result: dict[str, Any] | None = None
    try:
        if manager is not None:
            _claim_domain, claim_handle = _acquire_maintenance_claim(
                manager=manager,
                product=product_name,
                operation="archive_create",
                owner_id=run_id,
                warn=warn,
                holder_run_id=holder_run_id,
            )
        # An archive file written since the preflight refuses here, before the writer and
        # without a run record. The writer's no-clobber publication still guards the race.
        try:
            _refuse_existing_archive(
                archive_path, archive_format=archive_format, overwrite=overwrite
            )
        except FileExistsError as exc:
            raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
        scope_meta["archive_started_at"] = datetime.now(UTC).isoformat()
        # The zip writer's own verification (RuntimeError) and a filesystem that cannot
        # publish the file (OSError from the no-clobber hard link) are conversion failures.
        zip_writer_errors: tuple[type[Exception], ...] = (
            (RuntimeError, OSError) if archive_format == "zip" else ()
        )
        try:
            if manager is not None and self_scoped:
                scope = _take_scope(
                    manager,
                    product_name,
                    run_id=run_id,
                    holder_run_id=holder_run_id,
                    archive_format=archive_format,
                    base=base,
                )
                scope_meta.update(scope.meta())
                if scope.keys is not None and scope.marker is not None:
                    zip_selection = {"keys": scope.keys, "marker": scope.marker}
            if archive_format == "zip":
                from firecube.core.archive.zip.archive import zarr_to_zip

                zip_result = zarr_to_zip(
                    session,
                    archive_path,
                    overwrite=overwrite,
                    **zip_selection,
                )
                result_target = zip_result.target
                result_file_size_bytes = zip_result.file_size_bytes
            else:
                tgm_result = zarr_to_tgm(
                    source_uri.to_str(),
                    archive_path,
                    group=group,
                    variables=variables,
                    start_date=start_date,
                    end_date=end_date,
                    compression=compression,
                    overwrite=overwrite,
                    session=session,
                    allow_nan=allow_nan,
                    allow_inf=allow_inf,
                )
                result_target = tgm_result["target"]
                result_file_size_bytes = tgm_result["file_size_bytes"]
            if scope is not None and scope.keys is not None and scope.digests is not None:
                _require_inventory_bytes(archive_path, scope.digests, scope.keys)
            if manager is not None:
                from firecube.core.archive.zip.backup_chain import _file_digest

                digest = _file_digest(Path(result_target))
        except (
            FileExistsError,
            ValueError,
            ImportError,
            CalendarArchiveError,
            *zip_writer_errors,
        ) as exc:
            if manager is not None:
                _record_archive_create_failure(
                    manager=manager,
                    product=product_name,
                    run_id=run_id,
                    scope_meta=scope_meta,
                    error=str(exc),
                    warn=warn,
                )
            raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
        except Exception as exc:
            if manager is not None:
                _record_archive_create_failure(
                    manager=manager,
                    product=product_name,
                    run_id=run_id,
                    scope_meta=scope_meta,
                    error=str(exc),
                    warn=warn,
                )
            raise

        scope_meta["file_size_bytes"] = result_file_size_bytes
        if manager is not None:
            scope_meta["archive_digest"] = digest
            journal = (
                None
                if scope is None or digest is None
                else scope.journal(archive=archive, digest=digest)
            )
            try:
                # The journal precedes the completed record, so a completed run always has it.
                if journal is not None:
                    manager.write_run_journal(product_name, run_id, journal)
                _record_archive_create(
                    manager=manager, product=product_name, run_id=run_id, scope_meta=scope_meta
                )
            except Exception as exc:
                raise ArchiveRecordError(
                    f"Archive written to {result_target}, but recording it in the control plane "
                    f"of {source_uri.to_str()} failed: {exc}",
                    archive=result_target,
                    product_uri=source_uri.to_str(),
                ) from exc
    finally:
        if manager is not None:
            try:
                _release_claim(claim_handle, warn=warn)
            finally:
                manager.close()

    return ArchiveCreateResult(
        archive_format=archive_format,
        target=result_target,
        file_size_bytes=result_file_size_bytes,
        run_id=run_id if manager is not None else None,
        tgm_summary=tgm_result,
        snapshot=scope_meta.get("snapshot"),
        inventory=scope_meta.get("inventory"),
        digest=digest,
        predecessor=scope_meta.get("predecessor"),
    )
