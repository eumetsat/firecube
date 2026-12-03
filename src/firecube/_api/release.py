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

"""The release commands of an open product."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from firecube.maintenance.release import (
    create_release_for_product,
    diff_release_for_product,
    export_release_for_product,
    open_release_store,
    verify_release_for_product,
)

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.core.storage.uri import StorageUri
    from firecube.maintenance.release import (
        ReleaseCheck,
        ReleaseCreateResult,
        ReleaseDiff,
        ReleaseExportResult,
        ReleasePlan,
    )


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


class ProductRelease:
    """The release commands of one open product.

    Reach it as `product.release`; do not construct it yourself. The records of
    existing releases are read through `product.records`. After the block of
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
        *,
        version: str,
        output: StorageUri | None = None,
        retain_versions: bool = False,
        note: str | None = None,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
        dry_run: bool = False,
    ) -> ReleaseCreateResult | ReleasePlan:
        """Create release `version` of the product as one recorded maintenance run.

        Give exactly one of `output` and `retain_versions`. The run writes nothing into
        the product's Zarr documents.

        Args:
            version: The release name, stored verbatim; only uniqueness is required.
            output: The artifact to write, `file://` or `s3://`. A `.zip` artifact is local.
            retain_versions: Pin the version id of every object instead. Experimental.
            note: Free text kept in the record.
            report: Receives progress lines; `None` discards them.
            warn: Receives each bookkeeping warning line; `None` discards them.
            dry_run: Make every refusal from reads only and return the plan.

        Returns:
            The outcome, the run and the release record; with `dry_run`, the plan.

        Raises:
            ReleaseNotReadyError: The product is not ready for a release.
            ReleaseRefusedError: The artifact, the pins or an existing record refuse the release.
            ReleaseConflictError: A record of `version` exists and the metadata changed since.
            ExclusiveMaintenanceRefusedError: Another claim, an unfinished run or a damaged run blocks it.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                output = firecube.StorageUri.parse("file:///data/releases/MY_PRODUCT-2026.1.zip")
                result = product.release.create(version="2026.1", output=output, note="first release")
                print(result.outcome, result.release.version)
            ```
        """
        self._product._require_open()
        return create_release_for_product(
            self._product,
            version=version,
            output=output,
            retain_versions=retain_versions,
            note=note,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
            dry_run=dry_run,
        )

    def diff(self, before: str, after: str | None = None) -> ReleaseDiff:
        """Compare release `before` with the live cube, or with release `after`.

        The call writes nothing, takes no claim and hashes no data.

        Args:
            before: The release to compare from.
            after: The release to compare to; `None` names the live cube.

        Returns:
            The differences between the two sides.

        Raises:
            ReleaseNotFoundError: A named release does not exist.
            ManifestError: A release's snapshot or inventory is missing.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                diff = product.release.diff("2026.1")
                print(diff.before, diff.after, diff.metadata)
            ```
        """
        self._product._require_open()
        return diff_release_for_product(self._product, before, after)

    def export(
        self,
        version: str,
        *,
        output: StorageUri,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
    ) -> ReleaseExportResult:
        """Copy the objects of pinned release `version` to a new artifact and check it.

        The call writes nothing to the product, takes no claim and records no run.

        Args:
            version: The pinned release to export.
            output: The artifact to write, `file://` or `s3://`. A `.zip` artifact is local.
            report: Receives progress lines; `None` discards them.
            warn: Receives each warning line; `None` discards them.

        Returns:
            The release, the artifact URI, its object count and the bytes copied.

        Raises:
            ReleaseNotFoundError: No such release.
            ReleaseNotPinnedError: The release is copied, not pinned.
            ReleaseRefusedError: The driver, the output or the bytes read refuse the export.

        Examples:
            ```python
            import firecube

            with firecube.open_product("s3://my-bucket/MY_PRODUCT.zarr", format="zarr") as product:
                output = firecube.StorageUri.parse("s3://my-bucket/exports/MY_PRODUCT-2026.1")
                result = product.release.export("2026.1", output=output)
                print(result.objects, result.bytes_copied)
            ```
        """
        self._product._require_open()
        return export_release_for_product(
            self._product,
            version,
            output=output,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
        )

    def verify(self, *, version: str | None = None, sample: int | None = None) -> ReleaseCheck:
        """Check the artifact or the version pins of a release against its inventory.

        The call never reads the live cube's documents or chunks, writes nothing and
        takes no claim.

        Args:
            version: The release to check; `None` names the current release.
            sample: Check this many randomly chosen object versions instead of all.
                It applies to a pinned release only.

        Returns:
            The verdict of each checked object.

        Raises:
            ValueError: `sample` is less than 1.
            ReleaseNotFoundError: No such release, or no current release.
            ManifestError: The release's inventory is missing.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                check = product.release.verify(version="2026.1")
                print(check.version, check.holds)
            ```
        """
        self._product._require_open()
        return verify_release_for_product(self._product, version=version, sample=sample)

    def open_store(self, version: str) -> Any:
        """Return a read-only Zarr store that reads every key at the version the release pins.

        The store lists the release's payload objects only and holds no claim.

        Args:
            version: The pinned release to read.

        Returns:
            The read-only store. A write raises `PermissionError`.

        Raises:
            ReleaseNotFoundError: No such release.
            ReleaseNotPinnedError: The release records no object versions.
            ReleaseRefusedError: The storage driver cannot read an object by version.

        Examples:
            ```python
            import firecube

            with firecube.open_product("s3://my-bucket/MY_PRODUCT.zarr", format="zarr") as product:
                # A read-only Zarr store; open it with zarr.open_group(store, mode="r").
                store = product.release.open_store("2026.1")
            ```
        """
        self._product._require_open()
        return open_release_store(self._product, version)
