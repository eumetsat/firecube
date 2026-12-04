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

            ```python
            # Example: rerun-after-kill
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "killed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                output = firecube.StorageUri.parse((root / "releases" / "quickstart_plugin-1.0.0.zip").as_uri())
                result = product.release.create(version="1.0.0", output=output, note="first release")
                print(result.outcome, result.release.version)
            ```

            ```text
            created 1.0.0
            ```

            Preview a copied release. The call writes nothing:

            ```python
            # Example: preview-copied-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            zip_file = (root / "releases" / "quickstart_plugin-1.0.0.zip").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                output = firecube.StorageUri.parse(zip_file)
                plan = product.release.create(version="1.0.0", output=output, dry_run=True)
                print(plan.version, plan.outcome, plan.kind)
                for key in plan.writes:
                    print(key)
                print("Unmet:", len(plan.unmet))
            ```

            ```text
            1.0.0 create copied
            .firecube/metadata/
            .firecube/releases/inventories/
            file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
            .firecube/releases/1.0.0.json
            .firecube/releases/refs/current.json
            Unmet: 0
            ```

            Create a copied release as one zip file:

            ```python
            # Example: create-copied-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            zip_file = (root / "releases" / "quickstart_plugin-1.0.0.zip").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                output = firecube.StorageUri.parse(zip_file)
                result = product.release.create(version="1.0.0", output=output, note="first release")
                print(result.outcome, result.release.version, result.release.kind)
                print(result.release.artifact)
            ```

            ```text
            created 1.0.0 copied
            file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
            ```

            Repeat the call for a release that is current already. The call writes nothing:

            ```python
            # Example: repeat-copied-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            zip_file = (root / "releases" / "quickstart_plugin-1.0.0.zip").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                output = firecube.StorageUri.parse(zip_file)
                result = product.release.create(version="1.0.0", output=output)
                print(result.outcome, result.release.version)
            ```

            ```text
            already-current 1.0.0
            ```

            Preview the resume of a release that is recorded and not current:

            ```python
            # Example: preview-resume-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            zip_file = (root / "releases" / "quickstart_plugin-1.0.0.zip").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                output = firecube.StorageUri.parse(zip_file)
                plan = product.release.create(version="1.0.0", output=output, dry_run=True)
                print(plan.version, plan.outcome)
                for key in plan.writes:
                    print(key)
            ```

            ```text
            1.0.0 resume
            .firecube/releases/refs/current.json
            ```

            Make a recorded release current:

            ```python
            # Example: resume-copied-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            zip_file = (root / "releases" / "quickstart_plugin-1.0.0.zip").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                output = firecube.StorageUri.parse(zip_file)
                result = product.release.create(version="1.0.0", output=output)
                print(result.outcome, result.release.version)
            ```

            ```text
            resumed 1.0.0
            ```

            Preview a release whose version attribute is not written. The plan lists the unmet condition:

            ```python
            # Example: preview-unmet-version
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "my_plugin_out.zarr").as_uri()
            zip_file = (root / "releases" / "my_plugin-2.0.0.zip").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                output = firecube.StorageUri.parse(zip_file)
                plan = product.release.create(version="2.0.0", output=output, dry_run=True)
                print("Version attribute:", plan.version_attribute)
                for message in plan.unmet:
                    print(message)
            ```

            ```text
            Version attribute: dataset_version
            The root group holds no attribute 'dataset_version', which records the dataset version '2.0.0'. Write it with apply_zarr_metadata_revision first.
            ```

            Preview the release after the version attribute is written:

            ```python
            # Example: preview-met-version
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "my_plugin_out.zarr").as_uri()
            zip_file = (root / "releases" / "my_plugin-2.0.0.zip").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                output = firecube.StorageUri.parse(zip_file)
                plan = product.release.create(version="2.0.0", output=output, dry_run=True)
                print("Version attribute:", plan.version_attribute)
                print("Unmet:", len(plan.unmet))
            ```

            ```text
            Version attribute: dataset_version
            Unmet: 0
            ```

            Preview a pinned release on a versioned S3 bucket:

            ```python
            # Example: preview-pinned-release
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            root = pathlib.Path.cwd()
            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            target = "s3://firecube-docs/products/quickstart_plugin_out.zarr"
            with firecube.open_product(target, format="zarr", driver=driver) as product:
                plan = product.release.create(version="3.0.0", retain_versions=True, dry_run=True)
                print(plan.version, plan.outcome, plan.kind)
                for key in plan.writes:
                    print(key)
                print("Unmet:", len(plan.unmet))
            ```

            ```text
            3.0.0 create pinned
            .firecube/metadata/
            .firecube/releases/inventories/
            .firecube/releases/3.0.0.json
            .firecube/releases/refs/current.json
            Unmet: 0
            ```

            Create a pinned release:

            ```python
            # Example: create-pinned-release
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            root = pathlib.Path.cwd()
            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            target = "s3://firecube-docs/products/quickstart_plugin_out.zarr"
            with firecube.open_product(target, format="zarr", driver=driver) as product:
                result = product.release.create(version="3.0.0", retain_versions=True, note="pinned")
                print(result.outcome, result.release.version, result.release.kind)
                print(result.release.artifact)
            ```

            ```text
            created 3.0.0 pinned
            None
            ```

            Create a new pinned release after the bytes of a lost version are written again:

            ```python
            # Example: create-replacement-release
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            root = pathlib.Path.cwd()
            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            target = "s3://firecube-docs/products/quickstart_plugin_out.zarr"
            with firecube.open_product(target, format="zarr", driver=driver) as product:
                result = product.release.create(version="3.1.0", retain_versions=True, note="replaces 3.0.0")
                print(result.outcome, result.release.version, result.release.kind)
            ```

            ```text
            created 3.1.0 pinned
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

            Compare a release with the live cube:

            ```python
            # Example: diff-live-cube
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                diff = product.release.diff("1.0.0")
                print(diff.before, diff.after)
                print(diff.metadata.changed)
                print(diff.objects, diff.objects_not_compared)
            ```

            ```text
            1.0.0 None
            ('zarr.json',)
            None the live cube has no inventory
            ```

            Compare two releases:

            ```python
            # Example: diff-two-releases
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                diff = product.release.diff("1.0.0", "1.1.0")
                print(diff.before, diff.after)
                print(diff.metadata.changed)
                print(len(diff.objects.added), len(diff.objects.removed), len(diff.objects.changed))
            ```

            ```text
            1.0.0 1.1.0
            ('zarr.json',)
            16 0 2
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

            Export a pinned release to a zip file:

            ```python
            # Example: export-pinned-release
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            root = pathlib.Path.cwd()
            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            target = "s3://firecube-docs/products/quickstart_plugin_out.zarr"
            zip_file = (root / "releases" / "quickstart_plugin-3.0.0.zip").as_uri()
            with firecube.open_product(target, format="zarr", driver=driver) as product:
                output = firecube.StorageUri.parse(zip_file)
                result = product.release.export("3.0.0", output=output)
                print(result.version, result.objects, result.bytes_copied)
            ```

            ```text
            3.0.0 33 16432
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

            Verify the zip file of a copied release:

            ```python
            # Example: verify-copied-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                check = product.release.verify(version="1.0.0")
                print(check.version, check.holds, check.objects.archive)
            ```

            ```text
            1.0.0 True present
            ```

            Verify a release whose zip file changed:

            ```python
            # Example: verify-changed-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                check = product.release.verify(version="1.1.0")
                print(check.version, check.holds)
                print(check.objects.archive, check.objects.changed_keys)
            ```

            ```text
            1.1.0 False
            changed ('default/temperature_c/c/0/0/0',)
            ```

            Verify a release that a second run created after a kill:

            ```python
            # Example: verify-rerun-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "killed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                check = product.release.verify(version="1.0.0")
                print(check.version, check.holds, check.objects.archive)
            ```

            ```text
            1.0.0 True present
            ```

            Verify every version of a pinned release:

            ```python
            # Example: verify-pinned-release
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            root = pathlib.Path.cwd()
            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            target = "s3://firecube-docs/products/quickstart_plugin_out.zarr"
            with firecube.open_product(target, format="zarr", driver=driver) as product:
                check = product.release.verify(version="3.0.0")
                print(check.version, check.holds)
                print(check.objects.versioning, check.objects.lifecycle, check.objects.inventory)
            ```

            ```text
            3.0.0 True
            unchanged unchanged intact
            ```

            Verify a random sample of a pinned release:

            ```python
            # Example: verify-sample
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            root = pathlib.Path.cwd()
            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            target = "s3://firecube-docs/products/quickstart_plugin_out.zarr"
            with firecube.open_product(target, format="zarr", driver=driver) as product:
                check = product.release.verify(version="3.0.0", sample=10)
                print(check.version, check.holds)
                print(check.objects.checked, check.objects.checked_count)
            ```

            ```text
            3.0.0 True
            sample 10
            ```

            Verify a pinned release that lost a version:

            ```python
            # Example: verify-lost-version
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            root = pathlib.Path.cwd()
            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            target = "s3://firecube-docs/products/quickstart_plugin_out.zarr"
            with firecube.open_product(target, format="zarr", driver=driver) as product:
                check = product.release.verify(version="3.0.0")
                print(check.version, check.holds)
                print(check.objects.inventory, check.objects.lost, check.objects.lost_keys)
            ```

            ```text
            3.0.0 False
            lost 1 ('default/temperature_c/c/0/0/0',)
            ```

            Verify the replacement release:

            ```python
            # Example: verify-replacement-release
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            root = pathlib.Path.cwd()
            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            target = "s3://firecube-docs/products/quickstart_plugin_out.zarr"
            with firecube.open_product(target, format="zarr", driver=driver) as product:
                check = product.release.verify(version="3.1.0")
                print(check.version, check.holds)
            ```

            ```text
            3.1.0 True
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

            Read an array of a pinned release:

            ```python
            # Example: open-pinned-store
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            root = pathlib.Path.cwd()
            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            target = "s3://firecube-docs/products/quickstart_plugin_out.zarr"
            import zarr

            with firecube.open_product(target, format="zarr", driver=driver) as product:
                store = product.release.open_store("3.0.0")
                group = zarr.open_group(store=store, mode="r", path="default")
                print(sorted(group.array_keys()))
                print(group["temperature_c"].shape)
            ```

            ```text
            ['firecube_timestamp_state', 'humidity_pct', 'latitude', 'longitude', 'temperature_c', 'timestamp']
            (4, 2, 3)
            ```
        """
        self._product._require_open()
        return open_release_store(self._product, version)
