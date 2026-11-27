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

"""Archive a product, and restore an archive into a target.

`ProductArchive` writes the archive of an open product. `restore_archive` is a
function: the target opens under the label the archive records, so no product
exists before the call.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

from firecube.maintenance.archive import (
    create_archive,
    read_restore_source,
    restore_label,
)
from firecube.maintenance.archive import restore_archive as _restore_archive

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.uri import StorageUri
    from firecube.maintenance.archive import (
        ArchiveCreatePlan,
        ArchiveCreateResult,
        ArchiveRestorePlan,
        ArchiveRestoreResult,
    )


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


class ProductArchive:
    """The archive commands of one open product.

    Reach it as `product.archive`; do not construct it yourself.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    def create(
        self,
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
        dry_run: bool = False,
    ) -> ArchiveCreateResult | ArchiveCreatePlan:
        """Write the product's store to a local .zip or .tgm archive.

        A product is archived under its exclusive maintenance claim, and the run is
        recorded after the archive is written. A plain Zarr store is only read.

        Args:
            archive: The archive reference the run records.
            archive_path: The absolute local path the archive is written to.
            archive_format: `"zip"` or `"tensogram"`.
            overwrite: Replace an existing archive at `archive_path`.
            group: The one product group to archive, tensogram only.
            variables: The variable names to archive, tensogram only.
            start_date: The ISO 8601 start of the time range, tensogram only.
            end_date: The ISO 8601 end of the time range, tensogram only.
            compression: The tensogram codec. A zip archive ignores it.
            allow_nan: Allow NaN values in a tensogram archive.
            allow_inf: Allow Inf values in a tensogram archive.
            since: A release version or snapshot id; its digest inventory is the base
                of an incremental zip archive. `None` writes a full archive.
            warn: Receives each bookkeeping warning line.
            holder_run_id: The run that holds the exclusive maintenance claim, to
                archive under that claim.
            dry_run: Make the refusals from reads only and return the plan.

        Returns:
            The written archive and its recorded run; with `dry_run`, the plan.

        Raises:
            ValueError: `archive_format` is unknown.
            ConfigurationError: An option does not fit `archive_format`.
            ArchiveRefusedError: The archive path, `since` or the store refuses the archive.
            ArchiveClaimError: Another claim, an unfinished run or a damaged run blocks it.
            ArchiveConversionError: The archive cannot be written.
        """
        return create_archive(
            self._product,
            archive=archive,
            archive_path=archive_path,
            archive_format=archive_format,
            overwrite=overwrite,
            group=group,
            variables=variables,
            start_date=start_date,
            end_date=end_date,
            compression=compression,
            allow_nan=allow_nan,
            allow_inf=allow_inf,
            since=since,
            warn=warn,
            holder_run_id=holder_run_id,
            dry_run=dry_run,
        )


def restore_archive(
    archive: str,
    target: StorageUri | str,
    *,
    archive_path: str,
    archive_format: str,
    product_name: str | None = None,
    driver: StorageDriverConfig | None = None,
    overwrite: bool = False,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
    dry_run: bool = False,
) -> ArchiveRestoreResult | ArchiveRestorePlan:
    """Restore a local .zip or .tgm archive into the Zarr product at `target`.

    The call reads the archive first, then opens the target under the label the archive
    records. A target that records another label is refused before anything is written.

    Args:
        archive: The archive reference the run records and the errors name.
        target: The URI of the product to restore into; it may not exist yet.
        archive_path: The absolute local path of the archive file.
        archive_format: `"zip"` or `"tensogram"`.
        product_name: The label of the restored product when the archive records
            none. It must equal the archive's label when it records one.
        driver: The storage driver settings of the target. `None` uses the defaults.
        overwrite: Replace an existing store at `target`.
        report: Receives a line after each restored tensogram group.
        warn: Receives each bookkeeping warning line.
        dry_run: Make the refusals from reads only and return the plan.

    Returns:
        The recorded run and the restore's summary; with `dry_run`, the plan.

    Raises:
        ValueError: `archive_format` is unknown, or `target` is not a storage URI.
        ConfigurationError: `product_name` is empty, or neither it nor the archive names a label.
        ProductLabelMismatchError: The archive or the target records another label.
        BackupChainError: The backup chain of an incremental archive is broken.
        ArchiveClaimError: Another claim, an unfinished run or a damaged run blocks it.
        ArchiveConversionError: The archive or the target refuses the restore.
    """
    from firecube._product.product import open_product

    source = read_restore_source(
        archive=archive, archive_path=archive_path, archive_format=archive_format
    )
    label = restore_label(source, product_name, archive=archive)
    with open_product(
        target, format="zarr", driver=driver, product_name=label, require_label=False
    ) as product:
        return _restore_archive(
            product,
            archive=archive,
            archive_path=archive_path,
            archive_format=archive_format,
            overwrite=overwrite,
            report=report,
            warn=warn,
            source=source,
            dry_run=dry_run,
        )
