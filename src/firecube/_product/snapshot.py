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
    from firecube.core.product.open import Product
    from firecube.maintenance.zarr.metadata import SnapshotRestoreResult


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


class ProductSnapshot:
    """The metadata snapshot commands of one open product.

    Reach it as `product.snapshot`; do not construct it yourself. Existing snapshots
    are read through `product.records`.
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
        """
        return take_snapshot_for_product(
            self._product,
            dry_run=dry_run,
            trigger=trigger,
            consistency=consistency,
            inventory=inventory,
        )

    def restore(
        self,
        snapshot_id: str,
        *,
        dry_run: bool = False,
        report: Callable[[str], None] = _ignore_line,
        warn: Callable[[str], None] = _ignore_line,
    ) -> SnapshotRestoreResult:
        """Put the Zarr metadata documents of one snapshot back onto the product, as one run.

        The run never touches a chunk or a control document. It takes a coherent
        snapshot before it writes, so restoring that snapshot undoes the run.

        Args:
            snapshot_id: The record id of the snapshot. The alias `latest` is refused.
            dry_run: Report the documents the run would write and remove, and write nothing.
            report: Receives progress and plan lines.
            warn: Receives each bookkeeping warning line.

        Returns:
            The outcome, the run, the before snapshot and the documents written and removed.

        Raises:
            SnapshotRestoreRefusedError: The snapshot or the product refuses the restore.
            ExclusiveMaintenanceRefusedError: Another claim, an unfinished run or a damaged run blocks it.
            MetadataStateError: A document changed after the plan read it.
        """
        return restore_snapshot_for_product(
            self._product, snapshot_id, dry_run=dry_run, report=report, warn=warn
        )
