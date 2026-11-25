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

"""Make the read-only refusals of `restore_archive` and build its plan."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

from firecube.core.controlplane.types import MAINTENANCE_OP_ARCHIVE_RESTORE
from firecube.core.uris import local_path_from_target
from firecube.maintenance.archive.claims import _claim_refusals_as_archive_errors
from firecube.maintenance.archive.errors import (
    _ARCHIVE_FORMATS,
    ArchiveClaimError,
    ArchiveConversionError,
    _error_text,
)
from firecube.maintenance.archive.restore_source import (
    ArchiveRestoreSource,
    read_restore_source,
    restore_label,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.product.open import Product
    from firecube.maintenance._run import MaintenanceRun


@dataclass(frozen=True)
class ArchiveRestorePlan:
    """What `restore_archive` would restore, as its dry run reads it.

    Attributes:
        source: The checked archive and the label it records.
        target: The product URI the restore would write.
        label: The label the restored product takes.
        overwrite: The run would replace an existing store at `target`.
    """

    source: ArchiveRestoreSource
    target: str
    label: str
    overwrite: bool


def _preflight_restore(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool,
    source: ArchiveRestoreSource | None,
    new_run: Callable[[ChunkManager, str], MaintenanceRun],
    upgrade: bool,
) -> tuple[ArchiveRestorePlan, ArchiveClaimError | None, MaintenanceRun]:
    """Make each refusal of `restore_archive` that reads can make, and return its plan.

    The call takes no claim. It writes nothing, except that with `upgrade` the admission
    first upgrades a target written before the ledger; a real run passes it. In the run's
    order, it checks the labels, the target's key paths, the admission, the archive, then
    the target store.
    An admission refusal is returned with the plan, unraised, and ends the checks.
    `new_run` builds the run from a control plane the call opens and the label.

    Returns:
        The plan, the admission's refusal or `None`, and the run. The caller closes the
        run's manager. The run records a refused run.

    Raises:
        ValueError: `archive_format` is unknown, or `source` was read from another path or format.
        ProductLabelMismatchError: The archive or the target records another label than `product`.
        ProductLabelConflictError: The archive or an unstamped target names several labels.
        BackupChainError: A marker or backup chain is refused, or a target key path holds a symlink.
        FileNotFoundError: The archive file does not exist.
        ArchiveConversionError: `read_restore_source` or the restore's first checks refuse the
            archive, or the target holds a store and `overwrite` is not set.
    """
    if archive_format not in _ARCHIVE_FORMATS:
        raise ValueError(f"archive_format must be 'zip' or 'tensogram', not {archive_format!r}")
    if source is not None and (source.archive_path, source.archive_format) != (
        archive_path,
        archive_format,
    ):
        raise ValueError(
            f"source was read from {source.archive_path!r} as {source.archive_format!r}, "
            f"not from {archive_path!r} as {archive_format!r}"
        )
    # Call-time imports: callers and tests replace these functions on their modules.
    from firecube.core.archive._common import refuse_other_product_label
    from firecube.core.archive.zip.backup_chain import refuse_symlinked_target

    if source is None:
        source = read_restore_source(
            archive=archive, archive_path=archive_path, archive_format=archive_format
        )
    label = restore_label(source, product.label, archive=archive)
    refuse_other_product_label(product.session, label)
    if source.backup_chain is not None:
        refuse_symlinked_target(source.backup_chain, product.session)
    target = product.identity.product_uri.to_str()
    plan = ArchiveRestorePlan(source=source, target=target, label=label, overwrite=overwrite)
    run = new_run(product.session.control_plane(), label)
    try:
        with _claim_refusals_as_archive_errors(
            product=label, operation=MAINTENANCE_OP_ARCHIVE_RESTORE
        ):
            run.admit(upgrade=upgrade)
    except ArchiveClaimError as exc:
        return plan, exc, run
    except BaseException:
        run.manager.close()
        raise
    try:
        _admit_restore_archive(source)
        _refuse_existing_target(target, archive_format=archive_format, overwrite=overwrite)
    except (FileExistsError, ImportError, ValueError) as exc:
        run.manager.close()
        # The run wraps the restore's refusals the same way.
        raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
    except BaseException:
        run.manager.close()
        raise
    return plan, None, run


def _admit_restore_archive(source: ArchiveRestoreSource) -> None:
    """Refuse the archive as the restore does before it touches the target; read only.

    Mirrors the first checks of `zip_to_zarr` and `tgm_to_zarr`, and the empty-archive
    refusal of `restore_archive`. The zip restore's CRC pass over every entry is not
    mirrored. `read_restore_source` already read each backup of a backup chain whole.

    Raises:
        FileNotFoundError: The archive file does not exist.
        ValueError: The zip archive has an unsafe entry name, no root `zarr.json`, invalid
            Zarr metadata or a damaged ledger; or the .tgm archive is empty, has another
            archive version, or
            fails the quick structural check.
        OptionalExtraMissingError: A .tgm archive lacks the tensogram extras.
    """
    if source.backup_chain is not None:
        return
    archive_path = source.archive_path
    local_path = local_path_from_target(archive_path)
    if not local_path.is_file():
        raise FileNotFoundError(f"Archive not found: {archive_path}")
    if source.archive_format == "zip":
        import zipfile

        from firecube.core.archive._common import refuse_damaged_ledger
        from firecube.core.archive.zip.archive import (
            _CLAIMS_PREFIX,
            _refuse_invalid_metadata,
            _refuse_unsafe_entries,
        )
        from firecube.core.archive.zip.marker import MARKER_ENTRY

        with zipfile.ZipFile(local_path) as zf:
            names = zf.namelist()
            _refuse_unsafe_entries(names, archive_path)
            keys = sorted(
                key
                for key in names
                if not key.endswith("/")
                and not key.startswith(_CLAIMS_PREFIX)
                and key != MARKER_ENTRY
            )
            # A marker that says incremental takes the backup chain branch above.
            if "zarr.json" not in keys:
                raise ValueError(f"No Zarr v3 root metadata found in archive: {archive_path}")
            _refuse_invalid_metadata(zf, keys, archive_path)
            refuse_damaged_ledger(keys, archive_path)
        return
    from firecube.core.archive.tensogram._compat import require_tensogram
    from firecube.core.archive.tensogram.restore import _refuse_structural_issues
    from firecube.core.archive.tensogram.schema import ARCHIVE_VERSION, KEY_ARCHIVE_VERSION

    require_tensogram("tgm_to_zarr")
    import tensogram as _tensogram  # pyright: ignore[reportMissingImports]

    tensogram = cast(Any, _tensogram)
    with tensogram.TensogramFile.open(str(local_path)) as tensogram_file:
        if tensogram_file.message_count() == 0:
            raise ValueError(
                f"Archive restore produced no output: {archive_path!r} "
                "may be empty or not a valid tensogram archive."
            )
        first_meta = tensogram_file.file_decode_metadata(0)
        first_extra = (first_meta.extra or {}) if hasattr(first_meta, "extra") else {}
        archive_version = first_extra.get("firecube", {}).get(KEY_ARCHIVE_VERSION)
        if archive_version != ARCHIVE_VERSION:
            raise ValueError(
                f"Unsupported Firecube archive version: {archive_version!r}. "
                f"Expected {ARCHIVE_VERSION!r}."
            )
        _refuse_structural_issues(tensogram, str(local_path))


def _refuse_existing_target(target: str, *, archive_format: str, overwrite: bool) -> None:
    """Refuse an existing Zarr store at `target` without `overwrite`; read only.

    Calls the restore's own target check with `overwrite=False`, which removes nothing.
    A zip restore counts a root `zarr.json`; a .tgm restore counts any entry but `.firecube`.

    Raises:
        FileExistsError: `target` holds a store and `overwrite` is not set.
    """
    if overwrite:
        return
    if archive_format == "zip":
        from firecube.core.archive.zip.archive import _prepare_target as prepare_zip_target

        prepare_zip_target(local_path_from_target(target), overwrite=False, keep_run_id=None)
    else:
        from firecube.core.archive.tensogram.restore import _prepare_target as prepare_tgm_target

        prepare_tgm_target(target, overwrite=False, keep_run_id=None)
