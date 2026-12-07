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

import warnings
from collections.abc import Callable
from typing import TYPE_CHECKING

from firecube.maintenance.archive import (
    create_archive,
    read_restore_source,
    restore_label,
)
from firecube.maintenance.archive import restore_archive as _restore_archive
from firecube.maintenance.archive.create_paths import local_archive_path, resolve_archive_format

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


_TENSOGRAM_NOTICE = (
    "--archive-format tensogram is deprecated. v0.2.0 removes creation "
    "of .tgm archives; restore of existing .tgm files stays. Use zip."
)


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


class ProductArchive:
    """The archive commands of one open product.

    Reach it as `product.archive`; do not construct it yourself. After the block of
    `open_product` ends, every method raises `RuntimeError`.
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
        archive: str,
        *,
        format: str | None = None,
        overwrite: bool = False,
        group: str | None = None,
        variables: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        compression: str = "zstd",
        allow_nan: bool = True,
        allow_inf: bool = True,
        since: str | None = None,
        warn: Callable[[str], None] | None = None,
        holder_run_id: str | None = None,
        dry_run: bool = False,
    ) -> ArchiveCreateResult | ArchiveCreatePlan:
        """Write the product's store to a local .zip or .tgm archive.

        A tensogram archive warns with `DeprecationWarning`. The run takes no exclusive maintenance claim and is recorded after the archive is
        written. A plain Zarr store is only read.

        Args:
            archive: The `file://` URI of the archive; the run records it as given.
            format: `"zip"` or `"tensogram"`. `None` follows the suffix, `.zip` or `.tgm`.
                A value overrides only a suffix that names no format.
            overwrite: Replace an existing archive at the path `archive` names.
            group: The one product group to archive, tensogram only.
            variables: The variable names to archive, tensogram only.
            start_date: The ISO 8601 start of the time range, tensogram only.
            end_date: The ISO 8601 end of the time range, tensogram only.
            compression: The tensogram codec. A zip archive ignores it.
            allow_nan: Allow NaN values in a tensogram archive.
            allow_inf: Allow Inf values in a tensogram archive.
            since: A release version or snapshot id; its digest inventory is the base
                of an incremental zip archive. `None` writes a full archive.
            warn: Receives each bookkeeping warning line; `None` discards them.
            holder_run_id: The run that holds the exclusive maintenance claim, to
                archive under that claim.
            dry_run: Make the refusals from reads only and return the plan.

        Returns:
            The written archive and its recorded run; with `dry_run`, the plan.

        Raises:
            ValueError: `archive` is not a `file://` URI or names a host, `format` is
                unknown or contradicts the suffix, or the suffix names no format and
                `format` is `None`.
            ConfigurationError: An option does not fit the format.
            ArchiveRefusedError: The archive path, `since` or the store refuses the archive.
            ArchiveClaimError: Another claim, an unfinished run or a damaged run blocks it.
            ArchiveConversionError: The archive cannot be written.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.archive.create("file:///data/archives/MY_PRODUCT.zip")
                print(result.archive_format, result.file_size_bytes, result.run_id)
            ```

            Preview the zip archive of a product. The preview writes nothing:

            ```python
            # Example: preview-full
            import pathlib

            import firecube

            cwd = pathlib.Path.cwd()
            target = (cwd / "out" / "quickstart_plugin_out.zarr").as_uri()
            archive = (cwd / "archives" / "quickstart_plugin.zip").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                plan = product.archive.create(archive, dry_run=True)
                print(plan.archive_path)
                print(plan.since, plan.compression)
            ```

            ```text
            /tmp/firecube-docs/archives/quickstart_plugin.zip
            None zstd
            ```

            Write a full zip archive of a product:

            ```python
            # Example: create-full
            import pathlib

            import firecube

            cwd = pathlib.Path.cwd()
            target = (cwd / "out" / "quickstart_plugin_out.zarr").as_uri()
            archive = (cwd / "archives" / "quickstart_plugin.zip").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.archive.create(archive)
                print(result.target)
                print(result.snapshot)
                print(result.file_size_bytes)
            ```

            ```text
            /tmp/firecube-docs/archives/quickstart_plugin.zip
            2cfaeda2d8a93e22f52d984a7bef921cdbe5906d3dcae126f048900fd2b28066
            45833
            ```

            Write a Tensogram archive of the product. The archive has the format `tensogram` and a path that ends in `.tgm`:

            ```python
            # Example: create-tensogram
            import pathlib

            import firecube

            cwd = pathlib.Path.cwd()
            target = (cwd / "out" / "quickstart_plugin_out.zarr").as_uri()
            archive = (cwd / "archives" / "quickstart_plugin.tgm").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.archive.create(archive, format="tensogram")
                print(result.target)
                print(result.tgm_summary["groups"])
                print(result.tgm_summary["variables"])
            ```

            ```text
            /tmp/firecube-docs/archives/quickstart_plugin.tgm
            ['default']
            ['firecube_timestamp_state', 'humidity_pct', 'temperature_c']
            ```

            Preview an incremental zip archive. `since` names a copied release or a snapshot id, and the plan names the predecessor:

            ```python
            # Example: preview-since
            import pathlib

            import firecube

            cwd = pathlib.Path.cwd()
            target = (cwd / "out" / "quickstart_plugin_out.zarr").as_uri()
            archive = (cwd / "archives" / "quickstart_plugin-since-1.0.0.zip").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                plan = product.archive.create(archive, since="1.0.0", dry_run=True)
                print(plan.archive_path)
                print(plan.since)
                print(plan.predecessor)
            ```

            ```text
            /tmp/firecube-docs/archives/quickstart_plugin-since-1.0.0.zip
            1.0.0
            file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
            ```

            Write the incremental zip archive of the changes since the copied release `1.0.0`:

            ```python
            # Example: create-since
            import pathlib

            import firecube

            cwd = pathlib.Path.cwd()
            target = (cwd / "out" / "quickstart_plugin_out.zarr").as_uri()
            archive = (cwd / "archives" / "quickstart_plugin-since-1.0.0.zip").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.archive.create(archive, since="1.0.0")
                print(result.target)
                print(result.predecessor)
                print(result.snapshot)
                print(result.file_size_bytes)
            ```

            ```text
            /tmp/firecube-docs/archives/quickstart_plugin-since-1.0.0.zip
            file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
            71d44ff8a25fbb8d7e90043fa58a95945d3763450da40926311da917f29fa9ba
            65506
            ```

            Preview the replacement of an existing archive file:

            ```python
            # Example: preview-overwrite-archive
            import pathlib

            import firecube

            cwd = pathlib.Path.cwd()
            target = (cwd / "out" / "quickstart_plugin_out.zarr").as_uri()
            archive = (cwd / "archives" / "quickstart_plugin.zip").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                plan = product.archive.create(archive, overwrite=True, dry_run=True)
                print(plan.archive_path, plan.overwrite)
            ```

            ```text
            /tmp/firecube-docs/archives/quickstart_plugin.zip True
            ```

            Replace an existing archive file with a new full archive:

            ```python
            # Example: overwrite-archive
            import pathlib

            import firecube

            cwd = pathlib.Path.cwd()
            target = (cwd / "out" / "quickstart_plugin_out.zarr").as_uri()
            archive = (cwd / "archives" / "quickstart_plugin.zip").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.archive.create(archive, overwrite=True)
                print(result.target)
                print(result.snapshot)
                print(result.file_size_bytes)
            ```

            ```text
            /tmp/firecube-docs/archives/quickstart_plugin.zip
            274ce7f9729554c5e6820b525dad24f1ac70f199d48a302614175fc200a64f52
            101979
            ```

            Write a full zip archive, then print the id of its snapshot and its size in bytes:

            ```python
            # Example: backup-full
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "backup.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.archive.create((root / "archives" / "backup-full.zip").as_uri())
                print(result.snapshot)
                print(result.file_size_bytes)
            ```

            ```text
            c70283bbbe134706cc5b3d6f3b8db440ace96fa8a180e087835e94e81af4ed27
            22305
            ```

            Write an incremental zip archive against the newest snapshot, then print the archive it chains to and its size in bytes:

            ```python
            # Example: backup-incremental
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "backup.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                base = product.records.list_snapshots()[-1].snapshot_id
                result = product.archive.create((root / "archives" / "backup-2.zip").as_uri(), since=base)
                print(result.predecessor)
                print(result.file_size_bytes)
            ```

            ```text
            file:///tmp/firecube-docs/archives/backup-full.zip
            32415
            ```
        """
        self._product._require_open()
        archive_format = resolve_archive_format(archive, format)
        archive_path = local_archive_path(archive)
        if archive_format == "tensogram":
            warnings.warn(_TENSOGRAM_NOTICE, DeprecationWarning, stacklevel=2)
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
            warn=warn if warn is not None else _ignore_line,
            holder_run_id=holder_run_id,
            dry_run=dry_run,
        )


def restore_archive(
    archive: str,
    target: StorageUri | str,
    *,
    format: str | None = None,
    product_name: str | None = None,
    driver: StorageDriverConfig | None = None,
    overwrite: bool = False,
    report: Callable[[str], None] | None = None,
    warn: Callable[[str], None] | None = None,
    dry_run: bool = False,
) -> ArchiveRestoreResult | ArchiveRestorePlan:
    """Restore a local .zip or .tgm archive into the Zarr product at `target`.

    The call reads the archive first, then opens the target under the label the archive
    records. A target that records another label is refused before anything is written.

    Args:
        archive: The `file://` URI of the archive; the run records it as given.
        target: The URI of the product to restore into; it may not exist yet.
        format: `"zip"` or `"tensogram"`. `None` follows the suffix, `.zip` or `.tgm`.
        product_name: The label of the restored product when the archive records
            none. It must equal the archive's label when it records one.
        driver: The storage driver settings of the target. `None` uses the defaults.
        overwrite: Replace an existing store at `target`.
        report: Receives a line after each restored tensogram group; `None` discards them.
        warn: Receives each bookkeeping warning line; `None` discards them.
        dry_run: Make the refusals from reads only and return the plan.

    Returns:
        The recorded run and the restore's summary; with `dry_run`, the plan.

    Raises:
        ValueError: `archive` is not a `file://` URI or names a host, `format` is unknown or
            contradicts the suffix, the suffix names no format and `format` is `None`, or
            `target` is not a storage URI.
        FileNotFoundError: A zip archive does not exist.
        ConfigurationError: `product_name` is empty, or neither it nor the archive names a label.
        ProductLabelMismatchError: The archive or the target records another label.
        BackupChainError: The backup chain of an incremental archive is broken.
        ArchiveClaimError: Another claim, an unfinished run or a damaged run blocks it.
        ArchiveConversionError: The archive or the target refuses the restore.

    Examples:
        ```python
        import firecube

        result = firecube.restore_archive(
            "file:///data/archives/MY_PRODUCT.zip", "file:///data/products/RESTORED.zarr"
        )
        print(result.run_id, result.summary)
        ```

        Preview the restore of a zip archive. The preview writes nothing:

        ```python
        # Example: preview-restore
        import pathlib

        import firecube

        cwd = pathlib.Path.cwd()
        archive = (cwd / "archives" / "quickstart_plugin.zip").as_uri()
        target = (cwd / "restored" / "quickstart_plugin.zarr").as_uri()
        plan = firecube.restore_archive(archive, target, dry_run=True)
        print(plan.source.archive_path)
        print(plan.target)
        print(plan.label, plan.overwrite)
        ```

        ```text
        /tmp/firecube-docs/archives/quickstart_plugin.zip
        file:///tmp/firecube-docs/restored/quickstart_plugin.zarr
        quickstart_plugin False
        ```

        Restore a zip archive into a new store:

        ```python
        # Example: restore
        import pathlib

        import firecube

        cwd = pathlib.Path.cwd()
        archive = (cwd / "archives" / "quickstart_plugin.zip").as_uri()
        target = (cwd / "restored" / "quickstart_plugin.zarr").as_uri()
        result = firecube.restore_archive(archive, target)
        print(result.run_id)
        print(result.summary["variables"])
        print(result.summary["controlplane_restored"])
        ```

        ```text
        archive-restore-d0475b1f-1f70-4871-ad62-adda5dd106cd
        ['default/firecube_timestamp_state', 'default/humidity_pct', 'default/temperature_c']
        True
        ```

        Restore a Tensogram archive. `report` receives one line for each restored group:

        ```python
        # Example: restore-tensogram
        import pathlib

        import firecube

        cwd = pathlib.Path.cwd()
        archive = (cwd / "archives" / "quickstart_plugin.tgm").as_uri()
        target = (cwd / "restored" / "quickstart_plugin-tgm.zarr").as_uri()
        result = firecube.restore_archive(archive, target, report=print)
        print(result.summary["groups"])
        print(result.summary["variables"])
        ```

        ```text
        restored group: default
        ['default']
        ['firecube_timestamp_state', 'humidity_pct', 'temperature_c']
        ```

        Preview the restore of an incremental archive. The preview tests the whole chain:

        ```python
        # Example: preview-restore-chain
        import pathlib

        import firecube

        cwd = pathlib.Path.cwd()
        archive = (cwd / "archives" / "quickstart_plugin-since-1.0.0.zip").as_uri()
        target = (cwd / "restored" / "quickstart_plugin-chain.zarr").as_uri()
        plan = firecube.restore_archive(archive, target, dry_run=True)
        print(plan.source.archive_path)
        print(plan.target)
        print(plan.label, plan.overwrite)
        ```

        ```text
        /tmp/firecube-docs/archives/quickstart_plugin-since-1.0.0.zip
        file:///tmp/firecube-docs/restored/quickstart_plugin-chain.zarr
        quickstart_plugin False
        ```

        Restore the newest archive of a chain. The call follows the markers down to the full archive:

        ```python
        # Example: restore-chain
        import pathlib

        import firecube

        cwd = pathlib.Path.cwd()
        archive = (cwd / "archives" / "quickstart_plugin-since-1.0.0.zip").as_uri()
        target = (cwd / "restored" / "quickstart_plugin-chain.zarr").as_uri()
        result = firecube.restore_archive(archive, target)
        print(result.run_id)
        print(result.summary["variables"])
        print(result.summary["controlplane_restored"])
        ```

        ```text
        archive-restore-d2c267d3-d4e9-4dcd-8cab-6e015b98b479
        ['default/firecube_timestamp_state', 'default/humidity_pct', 'default/temperature_c']
        True
        ```

        Preview the replacement of an existing store:

        ```python
        # Example: preview-overwrite-target
        import pathlib

        import firecube

        cwd = pathlib.Path.cwd()
        archive = (cwd / "archives" / "quickstart_plugin.zip").as_uri()
        target = (cwd / "restored" / "quickstart_plugin.zarr").as_uri()
        plan = firecube.restore_archive(archive, target, overwrite=True, dry_run=True)
        print(plan.target, plan.overwrite)
        ```

        ```text
        file:///tmp/firecube-docs/restored/quickstart_plugin.zarr True
        ```

        Replace an existing store with the content of an archive:

        ```python
        # Example: overwrite-target
        import pathlib

        import firecube

        cwd = pathlib.Path.cwd()
        archive = (cwd / "archives" / "quickstart_plugin.zip").as_uri()
        target = (cwd / "restored" / "quickstart_plugin.zarr").as_uri()
        result = firecube.restore_archive(archive, target, overwrite=True)
        print(result.run_id)
        print(result.summary["variables"])
        ```

        ```text
        archive-restore-a0c1934c-40da-4c85-980c-9bf2b9b632bc
        ['default/firecube_timestamp_state', 'default/humidity_pct', 'default/temperature_c']
        ```

        Restore again over the target that a killed restore left, after the stale run is abandoned:

        ```python
        # Example: restore-again
        import pathlib

        import firecube

        root = pathlib.Path.cwd()
        archive = (root / "archives" / "quickstart_plugin.zip").as_uri()
        target = (root / "restored" / "interrupted.zarr").as_uri()
        result = firecube.restore_archive(archive, target, overwrite=True)
        print(result.run_id)
        print(result.summary["variables"])
        ```

        ```text
        archive-restore-a6f6bb2d-a33d-433d-b74d-c4f4b3c07139
        ['default/firecube_timestamp_state', 'default/humidity_pct', 'default/temperature_c']
        ```

        Restore the newest incremental archive into a new product, then print the variables that the restore wrote:

        ```python
        # Example: backup-restore
        import pathlib

        import firecube

        root = pathlib.Path.cwd()
        result = firecube.restore_archive(
            (root / "archives" / "backup-2.zip").as_uri(),
            (root / "out" / "restored.zarr").as_uri(),
        )
        print(result.summary["variables"])
        ```

        ```text
        ['default/firecube_timestamp_state', 'default/humidity_pct', 'default/temperature_c']
        ```
    """
    from firecube._api.product import open_product

    archive_format = resolve_archive_format(archive, format)
    # Only a zip archive is checked for existence here. For tensogram, label resolution
    # precedes the preflight existence check, as in the command.
    archive_path = local_archive_path(archive, must_exist=archive_format == "zip")
    source = read_restore_source(
        archive=archive, archive_path=archive_path, archive_format=archive_format
    )
    label = restore_label(source, product_name, archive=archive)
    with open_product(
        target, format="zarr", driver=driver, product_name=label, require_label=False
    ) as product:
        return _restore_archive(
            product._core_handle(),
            archive=archive,
            archive_path=archive_path,
            archive_format=archive_format,
            overwrite=overwrite,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
            source=source,
            dry_run=dry_run,
        )
