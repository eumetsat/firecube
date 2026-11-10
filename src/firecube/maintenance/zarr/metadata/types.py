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

"""Results, targets and the release-creator protocol that the Zarr metadata engine
returns and accepts.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, Protocol

from firecube.core.zarr.migration import ReleaseRecord

if TYPE_CHECKING:
    from zarr.abc.store import Store

    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.zarr.guard.metadata_authority import MetadataScope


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
class MetadataTarget:
    """The product a plan writes: its control plane and the Zarr store of its documents.

    Attributes:
        manager: The product's control plane.
        product: The logical product name.
        store: The Zarr store the documents are put into.
        scope: The metadata scope of `store`, bound to it.
    """

    manager: ChunkManager
    product: str
    store: Store
    scope: MetadataScope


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
        after_snapshot: The snapshot id after the metadata revision, or `None`.
        documents: The paths the plan writes, in write order.
        verdicts: The class of every attribute the metadata revision sets or removes.
        resumed_from: The interrupted run the run resumed, or `None`.
        release: The release the run created, or `None`.
    """

    outcome: Literal["executed", "adopted", "already-applied", "dry-run"]
    run_id: str | None
    step_id: str
    distribution: str
    version: str
    before_snapshot: str | None
    after_snapshot: str | None
    documents: tuple[str, ...]
    verdicts: tuple[AttributeVerdict, ...]
    resumed_from: str | None = None
    release: ReleaseRecord | None = None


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
    """

    outcome: Literal["adopted", "already-product", "dry-run"]
    run_id: str | None
    zarr_format: int | None
    label_recorded: bool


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
    """

    run_id: str
    status: str
    step_id: str
    distribution: str
    version: str
    outcome: str
    started_at: float


class ReleaseCreator(Protocol):
    """Creates the release a step names, inside the migration's claim and run.

    The creator resumes from its own checkpoints. It calls `take_snapshot` only when
    no record of `version` names a snapshot yet.
    """

    def __call__(
        self,
        *,
        manager: ChunkManager,
        product: str,
        version: str,
        run_id: str,
        take_snapshot: Callable[[], str],
    ) -> ReleaseRecord:
        """Record release `version` and return it; `take_snapshot` takes the after-snapshot."""
        ...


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
