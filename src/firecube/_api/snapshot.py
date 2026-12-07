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

"""The metadata snapshot commands of an open product."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Literal, overload

from firecube.core.controlplane.metadata_snapshots import take_snapshot_for_product
from firecube.maintenance.zarr.metadata import restore_snapshot_for_product

if TYPE_CHECKING:
    from firecube.core.controlplane.metadata_snapshots import (
        SnapshotConsistency,
        SnapshotPreview,
        SnapshotRecord,
    )
    from firecube.core.controlplane.snapshot_diff import SnapshotDiff
    from firecube.core.product.open import Product
    from firecube.maintenance.zarr.metadata import SnapshotRestoreResult


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


class ProductSnapshot:
    """The metadata snapshot commands of one open product.

    Reach it as `product.snapshot`; do not construct it yourself. Existing snapshots
    are read through `product.records`. After the block of `open_product` ends, every
    method raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    @overload
    def take(
        self,
        *,
        trigger: str,
        consistency: SnapshotConsistency,
        inventory: bool = ...,
        dry_run: Literal[False] = ...,
    ) -> SnapshotRecord: ...

    @overload
    def take(
        self,
        *,
        trigger: str,
        consistency: SnapshotConsistency,
        inventory: bool = ...,
        dry_run: Literal[True],
    ) -> SnapshotPreview: ...

    def take(
        self,
        *,
        trigger: str,
        consistency: SnapshotConsistency,
        inventory: bool = False,
        dry_run: bool = False,
    ) -> SnapshotRecord | SnapshotPreview:
        """Snapshot the product's metadata documents, or preview the snapshot.

        A real snapshot takes no maintenance claim and records no run id, so only an
        `observation` fits.

        Args:
            trigger: Why the snapshot is taken; a non-empty string stored in the record.
            consistency: `"observation"`; a `"coherent"` snapshot needs a run id and is refused.
            inventory: Also take a digest inventory, hashing every object.
            dry_run: Return a `SnapshotPreview` and write nothing.

        Returns:
            The new `SnapshotRecord`, or the `SnapshotPreview` of a dry run.

        Raises:
            ValueError: `trigger` is empty, or `consistency` does not fit a snapshot with no run id.
            ProductLabelMismatchError: The store records another label.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                record = product.snapshot.take(trigger="before rechunk", consistency="observation")
                print(record.snapshot_id, record.taken_at)
            ```

            Take a snapshot after a metadata change. Its parent is the snapshot taken before the change:

            ```python
            # Example: take-after-a-change
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                record = product.snapshot.take(trigger="cli", consistency="observation")
                print(record.snapshot_id)
                print(record.parent)
            ```

            ```text
            57c77bc88fb5f941a42f591fcd47b109fb182978038eb80f367a2235d1468393
            70e6a9947e551e4de4fb7eba7f958cfb50a3cd1835737e85feb8f418f11cbfca
            ```

            Pin the source of a rechunk with a snapshot that holds an inventory:

            ```python
            # Example: pin-source
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                record = product.snapshot.take(trigger="cli", consistency="observation", inventory=True)
                print("Snapshot:", record.snapshot_id)
                print("Inventory:", record.inventory)
            ```

            ```text
            Snapshot: 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3
            Inventory: d7744bcf3be4725b75995639b6447c21ed503452deb1b226d64e87a72cb0d78a
            ```

            Pin the copy that a rechunk wrote, so that it can serve as a source:

            ```python
            # Example: pin-copy
            import pathlib

            import firecube

            copy = (pathlib.Path.cwd() / "out" / "series.zarr").as_uri()
            with firecube.open_product(copy, format="zarr") as product:
                record = product.snapshot.take(trigger="cli", consistency="observation", inventory=True)
                print("Snapshot:", record.snapshot_id)
                print("Inventory:", record.inventory)
            ```

            ```text
            Snapshot: cdf813e9e9bfed3a8b99899ba82db1ba4b3f28eb2ec29a2e1b75c2bdc85b639b
            Inventory: b216ec58aa7bf5ca140ed40d98c9197a2784d4ca073562f51717c13e2c1f546e
            ```

            ```python
            # Example: preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                preview = product.snapshot.take(trigger="cli", consistency="observation", dry_run=True)
                print(preview.plan.documents, preview.plan.parent)
                print(preview.plan.manifest)
                print(preview.label_recorded)
            ```

            ```text
            8 None
            7b4bca350c922185ddbe59be340c00a7e152f20edcf7be693e6bd23645c93969
            True
            ```

            ```python
            # Example: take
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                record = product.snapshot.take(trigger="cli", consistency="observation")
                print(record.snapshot_id)
                print(record.parent)
                print(record.consistency)
            ```

            ```text
            6004d9b1de646f19cc02680960b67104842b57ab52ff1bf2a26d22da6ef641a1
            None
            observation
            ```

            Take a snapshot after a metadata change. Its parent is the snapshot from before the change:

            ```python
            # Example: adopted-snapshot
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "adopted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                record = product.snapshot.take(trigger="cli", consistency="observation")
                print(record.snapshot_id)
                print(record.parent)
            ```

            ```text
            ecec67d9e5ce9b5156e919d9d9bc69f9b8b1ccb73a66a8af6a44b34ba74d900b
            d11aad00adb118b0e7814572e2a24a94c2cd957ad43f5d0a2d7dbd4421d45261
            ```
        """
        self._product._require_open()
        return take_snapshot_for_product(
            self._product,
            dry_run=dry_run,
            trigger=trigger,
            consistency=consistency,
            inventory=inventory,
        )

    def diff(self, before: str, after: str) -> SnapshotDiff:
        """Compare two snapshots by document path and, for changed nodes, by parsed facets.

        The call reads the snapshots and writes nothing.

        Args:
            before: The record id of the earlier snapshot, or `latest`.
            after: The record id of the later snapshot, or `latest`.

        Returns:
            The documents added, removed and changed, and the parsed differences of each changed node.

        Raises:
            ManifestError: An id is malformed or names no snapshot.
            ControlPlaneCorruptionError: A stored file does not match its id or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                before, after = product.records.list_snapshots()[-2:]
                diff = product.snapshot.diff(before.snapshot_id, after.snapshot_id)
                print(diff.added, diff.removed, diff.changed)
            ```

            Compare the snapshot before a metadata change with the one after it:

            ```python
            # Example: diff-after-a-change
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                before, after = product.records.list_snapshots()
                diff = product.snapshot.diff(before.snapshot_id, after.snapshot_id)
                print(before.trigger, after.trigger)
                print(diff.added, diff.removed, diff.changed)
            ```

            ```text
            zarr-metadata-revision-before cli
            () () ('zarr.json',)
            ```

            Compare the snapshot from before a metadata change with the snapshot from after it. Two documents of a Zarr format 2 store change:

            ```python
            # Example: adopted-diff
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "adopted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                before, after = product.records.list_snapshots()
                diff = product.snapshot.diff(before.snapshot_id, after.snapshot_id)
                print(diff.added, diff.removed, diff.changed)
            ```

            ```text
            () () ('.zattrs', '.zmetadata')
            ```
        """
        self._product._require_open()
        product = self._product
        return product.manager.diff_snapshots(product.label, before, after)

    def restore(
        self,
        snapshot_id: str,
        *,
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
    ) -> SnapshotRestoreResult:
        """Put the Zarr metadata documents of one snapshot back onto the product, as one run.

        The run never touches a chunk or a control document. It takes a coherent
        snapshot before it writes, so restoring that snapshot undoes the run.

        Args:
            snapshot_id: The record id of the snapshot. The alias `latest` is refused.
            dry_run: Report the documents the run would write and remove, and write nothing.
            report: Receives progress and plan lines; `None` discards them.
            warn: Receives each bookkeeping warning line; `None` discards them.

        Returns:
            The outcome, the run, the before snapshot and the documents written and removed.

        Raises:
            SnapshotRestoreRefusedError: The snapshot or the product refuses the restore.
            ExclusiveMaintenanceRefusedError: Another claim, an unfinished run or a damaged run blocks it.
            MetadataStateError: A document changed after the plan read it.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                record = product.records.list_snapshots()[0]
                result = product.snapshot.restore(record.snapshot_id, dry_run=True)
                print(result.outcome, result.documents, result.removed)
            ```

            Restore the snapshot that precedes a metadata change, which undoes the change:

            ```python
            # Example: undo-a-change
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                before = product.records.list_snapshots()[0]
                result = product.snapshot.restore(before.snapshot_id, report=print)
                print(result.outcome)
            ```

            ```text
            before snapshot b00f8c3d229754d8e195a2ee677215d39aad2a0b81e2d4d255e7b7ce67cf9e19
            will write zarr.json
            restored snapshot 70e6a9947e551e4de4fb7eba7f958cfb50a3cd1835737e85feb8f418f11cbfca: 1 documents changed in run snapshot-restore-53c8a241-b180-45f7-a81d-4ced82456bfc
            restored
            ```

            ```python
            # Example: undo-preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                before = product.records.list_snapshots()[0]
                result = product.snapshot.restore(before.snapshot_id, dry_run=True, report=print)
                print(result.outcome)
            ```

            ```text
            would write zarr.json
            dry-run
            ```

            ```python
            # Example: verify-restore
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                before = product.records.list_snapshots()[0]
                result = product.snapshot.restore(before.snapshot_id, dry_run=True, report=print)
                print(result.outcome)
            ```

            ```text
            product quickstart_plugin holds the documents of snapshot b4d1277bee7357809b47f345605a9504d09c0860b8839799678dcef68e1204b3; nothing is written
            current
            ```

            ```python
            # Example: undo-the-restore
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                before = product.records.list_snapshots()[-1]
                result = product.snapshot.restore(before.snapshot_id, report=print)
                print(result.outcome)
            ```

            ```text
            before snapshot 4d2cead0027dfa5c2e40f5ec15e1aeac8755e3b1db8eba0ee25ff120be7ad25c
            will write zarr.json
            restored snapshot 2253475610a384347c0f944f790abeab5db5abb7f6318297c99b5276a4f2980a: 1 documents changed in run snapshot-restore-db82007b-8d3a-42b1-ae44-eab2b16f5f65
            restored
            ```
        """
        self._product._require_open()
        return restore_snapshot_for_product(
            self._product,
            snapshot_id,
            dry_run=dry_run,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
        )
