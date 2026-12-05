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

"""Results and targets that the Zarr metadata engine returns and accepts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


@dataclass(frozen=True)
class AttributeVerdict:
    """The class of one attribute a plan sets or removes, and whether the run may change it.

    Attributes:
        node_path: The node path, `""` for the root.
        key: The attribute name.
        attribute_class: `"physical"`, `"interpretation"`, `"descriptive"` or `"unknown"`.
        allowed: Whether the run may change it.
    """

    node_path: str
    key: str
    attribute_class: str
    allowed: bool


@dataclass(frozen=True)
class PlannedDocument:
    """One store document a plan writes, with the digests that classify its state.

    Attributes:
        path: The store-relative path.
        before: The digest the document had before the plan, or `None` when it did not exist.
        after: The digest of the planned bytes.
        data: The planned bytes; `None` only when `before` equals `after`.
        image: Whether the document is the root consolidated image.
    """

    path: str
    before: str | None
    after: str
    data: bytes | None
    image: bool = False


@dataclass(frozen=True)
class ZarrMetadataRevisionResult:
    """What `apply_zarr_metadata_revision` did.

    Attributes:
        outcome: `"executed"`, `"adopted"`, `"already-applied"` or `"dry-run"`.
        run_id: The maintenance run, or the run that applied the metadata revision before;
            `None` for a dry run.
        step_id: The metadata revision id.
        distribution: The metadata revision's distribution.
        version: The metadata revision's distribution version.
        before_snapshot: The snapshot id before the metadata revision, or `None`.
        documents: The paths the plan writes, in write order.
        verdicts: The class of every attribute the metadata revision sets or removes.
        resumed_from: The interrupted run the run resumed, or `None`.
        producer_plugin: The name of the plugin that produced the store, or `None`. Only an
            ad-hoc revision looks it up; the store records no producer when it was adopted.
    """

    outcome: Literal["executed", "adopted", "already-applied", "dry-run"]
    run_id: str | None
    step_id: str
    distribution: str
    version: str
    before_snapshot: str | None
    documents: tuple[str, ...]
    verdicts: tuple[AttributeVerdict, ...]
    resumed_from: str | None = None
    producer_plugin: str | None = None


@dataclass(frozen=True)
class AdoptionResult:
    """What `adopt_product` did.

    Adopting a Zarr format 2 store also sends one warning, because Firecube cannot append to it.

    Attributes:
        outcome: `"adopted"`, `"already-product"` when the store had a control plane, or
            `"dry-run"` when a preview found a store it would adopt.
        run_id: The recorded `adopt` run, or `None`.
        zarr_format: The format of the store, `2` or `3`, or `None` when nothing was adopted.
        label_recorded: Whether the store records the product label on return. A dry run
            reports `False` when a real run would record it.
        group_images: The groups below the root that hold their own consolidated metadata
            image, sorted. Adopt keeps each image. Empty when nothing was adopted.
    """

    outcome: Literal["adopted", "already-product", "dry-run"]
    run_id: str | None
    zarr_format: int | None
    label_recorded: bool
    group_images: tuple[str, ...] = ()


@dataclass(frozen=True)
class ZarrMetadataRevisionRun:
    """One recorded run that applied a Zarr metadata revision to a product.

    Attributes:
        run_id: The maintenance run id.
        status: The run status: `"started"`, `"complete"`, `"failed"` or `"abandoned"`.
        step_id: The metadata revision id.
        distribution: The metadata revision's distribution.
        version: The metadata revision's distribution version.
        outcome: `"executed"` or `"adopted"`.
        started_at: Unix time in seconds when the run started.
        ad_hoc: Whether an operator made the change ad hoc rather than a plugin shipping it.
        note: The free text stored beside the change, or `None`.
        changed_keys: Each `(node path, key)` the metadata revision sets or removes, sorted.
            The root is `""`. Firecube's own stamps are not listed.
        undone: Whether a later snapshot restore rewrote a key of the run to another value.
            Always `False` unless the caller asks for the mark.
        rewritten_keys: The `(node path, key)` pairs of the run that a snapshot restore
            rewrote to another value, sorted. Empty unless `undone`.
    """

    run_id: str
    status: str
    step_id: str
    distribution: str
    version: str
    outcome: str
    started_at: float
    ad_hoc: bool
    note: str | None
    changed_keys: tuple[tuple[str, str], ...]
    undone: bool = False
    rewritten_keys: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class MetadataConsolidationResult:
    """What `consolidate_zarr_metadata` did.

    Attributes:
        outcome: `"consolidated"` when the run wrote an image, `"current"` when every
            image matched already, `"no-image"` when no group carries one, or `"dry-run"`.
        run_id: The recorded maintenance run, or `None` when no run was recorded.
        documents: The paths written, or the paths a dry run would write.
    """

    outcome: Literal["consolidated", "current", "no-image", "dry-run"]
    run_id: str | None
    documents: tuple[str, ...]


@dataclass(frozen=True)
class SnapshotRestoreResult:
    """What `restore_snapshot_for_product` did.

    Attributes:
        outcome: `"restored"` when the run wrote or removed a document, `"current"` when the
            product holds the snapshot's documents already, or `"dry-run"`.
        run_id: The recorded maintenance run, or `None` when no run was recorded.
        snapshot: The id of the restored snapshot.
        before_snapshot: The snapshot the run took before its writes, or `None` without a run.
        documents: The paths written, or that a dry run would write, in write order.
        removed: The paths removed, or that a dry run would remove.
    """

    outcome: Literal["restored", "current", "dry-run"]
    run_id: str | None
    snapshot: str
    before_snapshot: str | None
    documents: tuple[str, ...]
    removed: tuple[str, ...]
