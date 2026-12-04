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

"""The Zarr maintenance commands of an open product, with the metadata and index families.

The storage settings of a command come from the product's own binding. A command
that needs a plugin takes its class or its registered name and builds the instance.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

from firecube._api._plugin import (
    build_plugin,
    configure_plugin,
    require_direct_zarr,
    resolve_plugin,
    source_tuple,
)
from firecube.core.errors import ConfigurationError, Message, Param, SlotWindowError
from firecube.core.storage.session import storage_config_from_binding
from firecube.core.zarr.coord_consolidation import consolidate_time_coords
from firecube.core.zarr.layers import DEFAULT_MULTIRES_RESOLUTIONS
from firecube.core.zarr.multires import MultiresConfig, ZarrMultiresBuilder
from firecube.core.zarr.validation import validate_group_with_fs
from firecube.ingestor.registry.loader import load_zarr_metadata_revisions
from firecube.ingestor.runtime.index_record import rebuild_index_record, verify_index_record
from firecube.ingestor.runtime.preallocate import preallocate_product
from firecube.ingestor.runtime.producer import capture_producer
from firecube.ingestor.runtime.slot_plan import plan_slots
from firecube.ingestor.types.context import ExecutionParams
from firecube.maintenance.zarr.metadata import (
    apply_ad_hoc_zarr_metadata_revision,
    apply_zarr_metadata_revision,
    consolidate_zarr_metadata,
)
from firecube.maintenance.zarr.rechunk import rechunk_product
from firecube.maintenance.zarr.upgrade import upgrade_product

if TYPE_CHECKING:
    from firecube.core.config import StorageConfig
    from firecube.core.product.open import Product
    from firecube.core.storage.uri import StorageUri
    from firecube.core.zarr.coord_consolidation import ConsolidationSummary
    from firecube.core.zarr.layout import LayoutProfile
    from firecube.core.zarr.validation import ZarrValidationReport
    from firecube.ingestor.contracts.interfaces import Ingestor
    from firecube.ingestor.runtime.index_record import IndexRebuildResult, IndexVerification
    from firecube.ingestor.runtime.preallocate import PreallocateDryRunGroup
    from firecube.ingestor.runtime.slot_plan import GroupSlotPlan
    from firecube.ingestor.types.context import PluginContext
    from firecube.maintenance.zarr.metadata import (
        MetadataConsolidationResult,
        ZarrMetadataRevisionResult,
    )
    from firecube.maintenance.zarr.rechunk import RechunkResult
    from firecube.maintenance.zarr.upgrade import UpgradeResult

#: The logger `zarr preallocate` writes run-record and claim failures to by default.
_PREALLOCATE_LOG = logging.getLogger("firecube.ingestor.runtime.preallocate")

#: The logger an index rebuild writes its event log and run-record failures to by default.
_INDEX_LOG = logging.getLogger("firecube.ingestor.runtime.index_record")

_WRITE_MODES = ("staged", "direct")

#: The `on_timeout` values the CLI `zarr validate` takes.
_ON_TIMEOUT = ("warn", "fail")


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


def _require_write_mode(write_mode: str) -> None:
    """Refuse a write mode other than `staged` and `direct`.

    Raises:
        ValueError: `write_mode` is neither `"staged"` nor `"direct"`.
    """
    if write_mode not in _WRITE_MODES:
        raise ValueError(f"write_mode must be 'staged' or 'direct', not {write_mode!r}")


def _require_slot_pair(slot_start: int | None, slot_end: int | None) -> None:
    """Refuse a slot window that gives one bound without the other.

    Raises:
        SlotWindowError: Exactly one of `slot_start` and `slot_end` is `None`.
    """
    if (slot_start is None) ^ (slot_end is None):
        raise SlotWindowError(
            Message(
                "{start} and {end} must be provided together",
                start=Param("slot_start"),
                end=Param("slot_end"),
            )
        )


def _storage_config(product: Product) -> StorageConfig:
    """Return the storage settings of `product`, from the binding it opened with."""
    return storage_config_from_binding(product.session.binding)


@dataclass(frozen=True)
class ZarrValidation:
    """The read-only validation report of one Zarr array or group.

    Attributes:
        product: The product directory name.
        group: The validated array or group path.
        shape: The array shape.
        chunk_shape: The array chunk shape.
        expected_chunks: The expected chunk count along each dimension, keyed by dimension
            name for one scanned array and by `path:dimension` for several.
        max_indices: The highest chunk index found along each dimension, keyed like
            `expected_chunks`.
        extra_chunks: Chunk keys outside the expected grid.
        budget_exceeded: Whether the timeout or the chunk budget stopped the scan.
        chunks_processed: The number of chunks the scan visited.
        arrays_checked: The relative paths of the arrays the call checked.
        absent_chunk_indices: The missing linear chunk indices of each array, by relative path.
        info_notes: Notes that do not make the report invalid.
        validity_issues: The findings that make the report invalid.
        static_marker_failures: Static arrays that miss the static-written marker.
        is_valid: Whether the report holds no finding.
    """

    product: str
    group: str
    shape: tuple[int, ...]
    chunk_shape: tuple[int, ...]
    expected_chunks: Mapping[str, int]
    max_indices: Mapping[str, int]
    extra_chunks: tuple[str, ...]
    budget_exceeded: bool
    chunks_processed: int
    arrays_checked: tuple[str, ...]
    absent_chunk_indices: Mapping[str, tuple[int, ...]]
    info_notes: tuple[str, ...]
    validity_issues: tuple[str, ...]
    static_marker_failures: tuple[Mapping[str, str], ...]
    is_valid: bool

    def to_dict(self) -> dict[str, Any]:
        """Return the report as a JSON-ready dict, with lists for the sequences."""
        return {
            "product": self.product,
            "group": self.group,
            "shape": list(self.shape),
            "chunk_shape": list(self.chunk_shape),
            "expected_chunks": dict(self.expected_chunks),
            "max_indices": dict(self.max_indices),
            "extra_chunks": list(self.extra_chunks),
            "budget_exceeded": self.budget_exceeded,
            "chunks_processed": self.chunks_processed,
            "arrays_checked": list(self.arrays_checked),
            "absent_chunk_indices": {k: list(v) for k, v in self.absent_chunk_indices.items()},
            "info_notes": list(self.info_notes),
            "validity_issues": list(self.validity_issues),
            "static_marker_failures": [dict(item) for item in self.static_marker_failures],
            "is_valid": self.is_valid,
        }


@dataclass(frozen=True)
class MultiresResult:
    """The layers one multires build wrote.

    Attributes:
        product: The product label.
        group: The group that holds the dataset; empty for the root.
        store_uri: The URI of the store the layers went to.
        layers: The path of each layer the build wrote.
    """

    product: str
    group: str
    store_uri: str
    layers: tuple[str, ...]


@dataclass(frozen=True)
class MultiresPlanEntry:
    """One layer a multires dry run would write.

    Attributes:
        layer: The path of the layer.
        lat_factor: The coarsening factor along latitude.
        lon_factor: The coarsening factor along longitude.
        replaces_existing: Whether a layer at that path exists and the build would replace it.
    """

    layer: str
    lat_factor: int
    lon_factor: int
    replaces_existing: bool


@dataclass(frozen=True)
class MultiresPlan:
    """The layers a multires dry run would write; the dry run wrote nothing.

    Attributes:
        product: The product label.
        group: The group that holds the dataset; empty for the root.
        store_uri: The URI of the store the layers would go to.
        layers: The path of each planned layer.
        plan: One entry per planned layer.
    """

    product: str
    group: str
    store_uri: str
    layers: tuple[str, ...]
    plan: tuple[MultiresPlanEntry, ...]


def _validation_from_report(report: ZarrValidationReport) -> ZarrValidation:
    """Return the frozen public copy of an engine validation report."""
    return ZarrValidation(
        product=report.product,
        group=report.group,
        shape=tuple(report.shape),
        chunk_shape=tuple(report.chunk_shape),
        expected_chunks=MappingProxyType(dict(report.expected_chunks)),
        max_indices=MappingProxyType(dict(report.max_indices)),
        extra_chunks=tuple(report.extra_chunks),
        budget_exceeded=report.budget_exceeded,
        chunks_processed=report.chunks_processed,
        arrays_checked=tuple(report.arrays_checked),
        absent_chunk_indices=MappingProxyType(
            {k: tuple(v) for k, v in report.absent_chunk_indices.items()}
        ),
        info_notes=tuple(report.info_notes),
        validity_issues=tuple(report.validity_issues),
        static_marker_failures=tuple(
            MappingProxyType(dict(item)) for item in report.static_marker_failures
        ),
        is_valid=report.is_valid,
    )


class ProductZarr:
    """The Zarr maintenance commands of one open product.

    Reach it as `product.zarr`; do not construct it yourself. `metadata` and `index`
    hold the metadata revision and resolved-index commands. After the block of
    `open_product` ends, every member raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    @property
    def metadata(self) -> ProductZarrMetadata:
        """The Zarr metadata revision commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.zarr.metadata.consolidate(dry_run=True)
            ```
        """
        self._product._require_open()
        return ProductZarrMetadata(self._product)

    @property
    def index(self) -> ProductZarrIndex:
        """The resolved-index commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                print(product.zarr.index.verify().outcome)
            ```
        """
        self._product._require_open()
        return ProductZarrIndex(self._product)

    def upgrade(
        self,
        *,
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
    ) -> UpgradeResult:
        """Upgrade a Zarr v2 product to Zarr v3 in place, as one recorded maintenance run.

        The run never writes a chunk. A failed comparison of the two views removes the
        v3 documents it wrote. An unfinished run resumes from its journal.

        Args:
            dry_run: Plan, check chunk presence, admit and report; write nothing, take no claim.
            report: Receives progress and plan lines; `None` discards them.
            warn: Receives each bookkeeping warning line; `None` discards them.

        Returns:
            The outcome, the run, the before snapshot and the planned documents.

        Raises:
            ProductLabelMissingError: The store records no product label.
            CrosswalkRefusedError: A node cannot cross into v3.
            UpgradeRefusedError: The store's documents refuse the upgrade.
            UpgradeVerificationError: The two views differ; the v3 documents are removed.
            ExclusiveMaintenanceRefusedError: Another claim, an unfinished run or a damaged run blocks it.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.zarr.upgrade(dry_run=True)
                print(result.outcome, result.created)
            ```

            Preview the upgrade of the adopted Zarr v2 store; a dry run writes nothing:

            ```python
            # Example: preview
            import pathlib

            import firecube

            legacy = (pathlib.Path.cwd() / "out" / "legacy.zarr").as_uri()
            with firecube.open_product(legacy, format="zarr") as product:
                result = product.zarr.upgrade(dry_run=True, report=print)
                print(result.outcome)
            ```

            ```text
            write humidity_pct/zarr.json
            write latitude/zarr.json
            write longitude/zarr.json
            write temperature_c/zarr.json
            write timestamp/zarr.json
            write zarr.json
            delete humidity_pct/.zattrs
            delete humidity_pct/.zarray
            delete latitude/.zattrs
            delete latitude/.zarray
            delete longitude/.zattrs
            delete longitude/.zarray
            delete temperature_c/.zattrs
            delete temperature_c/.zarray
            delete timestamp/.zattrs
            delete timestamp/.zarray
            delete .zmetadata
            delete .zattrs
            delete .zgroup
            would write 6 v3 documents, compare the v2 and v3 views, then delete 13 v2 documents; nothing is written
            dry-run
            ```

            Upgrade the store to Zarr v3 in place:

            ```python
            # Example: run
            import pathlib

            import firecube

            legacy = (pathlib.Path.cwd() / "out" / "legacy.zarr").as_uri()
            with firecube.open_product(legacy, format="zarr") as product:
                result = product.zarr.upgrade(report=print)
                print(result.outcome, result.run_id)
            ```

            ```text
            before snapshot 958d0b73d0f5009ea6d2f877000ccffad8f2a2b6df02ea014e5d9366ae916373
            write humidity_pct/zarr.json
            write latitude/zarr.json
            write longitude/zarr.json
            write temperature_c/zarr.json
            write timestamp/zarr.json
            write zarr.json
            delete humidity_pct/.zattrs
            delete humidity_pct/.zarray
            delete latitude/.zattrs
            delete latitude/.zarray
            delete longitude/.zattrs
            delete longitude/.zarray
            delete temperature_c/.zattrs
            delete temperature_c/.zarray
            delete timestamp/.zattrs
            delete timestamp/.zarray
            delete .zmetadata
            delete .zattrs
            delete .zgroup
            wrote 6 of 6 v3 documents
            verified: the v2 and v3 views are equal on 5 arrays
            deleted 13 of 13 v2 documents
            upgraded product legacy_product to Zarr v3 in run upgrade-614de5e6-7baa-413e-b182-bd499933eb9a
            upgraded upgrade-614de5e6-7baa-413e-b182-bd499933eb9a
            ```

            Run the upgrade on a store that holds Zarr v3 only; nothing is left to do:

            ```python
            # Example: run-again
            import pathlib

            import firecube

            legacy = (pathlib.Path.cwd() / "out" / "legacy.zarr").as_uri()
            with firecube.open_product(legacy, format="zarr") as product:
                result = product.zarr.upgrade(report=print)
                print(result.outcome, result.run_id)
            ```

            ```text
            product legacy_product holds Zarr v3 metadata only; nothing to upgrade
            already-v3 None
            ```

            Run the upgrade again after a kill and after the release of the stale claim; the run carries on from its journal:

            ```python
            # Example: resume
            import pathlib

            import firecube

            legacy = (pathlib.Path.cwd() / "out" / "legacy.zarr").as_uri()
            with firecube.open_product(legacy, format="zarr") as product:
                result = product.zarr.upgrade(report=print)
                print(result.outcome, result.resumed_from)
            ```

            ```text
            resuming the plan of upgrade run upgrade-2f39a8a3-1081-431a-9e63-19c6e4986eb5
            wrote 0 of 6 v3 documents
            verified: the v2 and v3 views are equal on 5 arrays
            deleted 13 of 13 v2 documents
            upgraded product legacy_product to Zarr v3 in run upgrade-2f39a8a3-1081-431a-9e63-19c6e4986eb5
            upgraded None
            ```
        """
        self._product._require_open()
        return upgrade_product(
            self._product,
            dry_run=dry_run,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
        )

    def rechunk(
        self,
        *,
        target: StorageUri | str,
        profile: LayoutProfile,
        memory_budget: int,
        workers: int = 4,
        product_name: str | None = None,
        scratch: StorageUri | str | None = None,
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
    ) -> RechunkResult:
        """Copy the pinned product into a new Zarr product in the layout of `profile`.

        The run holds the exclusive maintenance claim of the source and of the target.
        It compares the target with the source bit for bit before it writes the
        completeness record.

        Args:
            target: The URI of the new product; it must not exist, unless it holds an
                unfinished rechunk of the same source and layout.
            profile: The target layout. Its Zarr format, 3 or 2, is the target's.
            memory_budget: Bytes the plan lets one array's copy hold.
            workers: Writer threads; unit `k` of an array is written by worker `k % workers`.
            product_name: The target's label; `None` keeps the source's label.
            scratch: Where a two-stage copy keeps its scratch arrays. `None` names a
                sibling of the target.
            dry_run: Plan and report; write nothing, take no claim, create no target.
            report: Receives progress and plan lines; `None` discards them.
            warn: Receives each bookkeeping warning line; `None` discards them.

        Returns:
            The outcome, the run, the source pin and the plan.

        Raises:
            ConfigurationError: The target or the scratch lies where it may not, or the
                source has no pin.
            LayoutRefusedError: The profile cannot be resolved or planned.
            RechunkRefusedError: The source changed since its pin, or the target holds other content.
            RechunkVerificationError: The target differs from the source.
            ExclusiveMaintenanceRefusedError: A claim or a run blocks the source or the target.

        Examples:
            ```python
            import firecube
            layout = firecube.ArrayLayout(chunks={"timestamp": 720, "lat": 90, "lon": 90})
            profile = firecube.LayoutProfile("series", (firecube.LayoutRule(layout, array="*"),))
            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.zarr.rechunk(
                    target="file:///data/products/MY_PRODUCT_SERIES.zarr", profile=profile,
                    memory_budget=8 * 2**30, dry_run=True,
                )
            ```

            Preview the copy into chunks of 2 time steps; a dry run writes nothing:

            ```python
            # Example: preview
            import pathlib

            import firecube

            out = pathlib.Path.cwd() / "out"
            layout = firecube.ArrayLayout(
                chunks={"timestamp": 2, "latitude": 2, "longitude": 3},
                shards=firecube.STORED,
            )
            profile = firecube.LayoutProfile("options", (firecube.LayoutRule(layout, array="*"),))
            with firecube.open_product((out / "quickstart_plugin_out.zarr").as_uri(), format="zarr") as product:
                result = product.zarr.rechunk(
                    target=(out / "series.zarr").as_uri(),
                    profile=profile,
                    memory_budget=2 * 2**30,
                    workers=4,
                    dry_run=True,
                    report=print,
                )
            ```

            ```text
            source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb; 4 workers
            array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
            array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
            array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
            array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
            plan: 4 workers, memory budget 2147483648 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb
            expected RSS: plan figure; source-side read buffers of the store library are not included
            would create the output; nothing is written
            ```

            Preview the same copy with 2 workers and a budget of 512 MiB:

            ```python
            # Example: preview-workers
            import pathlib

            import firecube

            out = pathlib.Path.cwd() / "out"
            layout = firecube.ArrayLayout(
                chunks={"timestamp": 2, "latitude": 2, "longitude": 3},
                shards=firecube.STORED,
            )
            profile = firecube.LayoutProfile("options", (firecube.LayoutRule(layout, array="*"),))
            with firecube.open_product((out / "quickstart_plugin_out.zarr").as_uri(), format="zarr") as product:
                result = product.zarr.rechunk(
                    target=(out / "series.zarr").as_uri(),
                    profile=profile,
                    memory_budget=512 * 2**20,
                    workers=2,
                    dry_run=True,
                    report=print,
                )
            ```

            ```text
            source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb; 2 workers
            array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
            array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
            array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
            array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
            plan: 2 workers, memory budget 536870912 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb
            expected RSS: plan figure; source-side read buffers of the store library are not included
            would create the output; nothing is written
            ```

            Copy the product into chunks of 2 time steps and verify the copy:

            ```python
            # Example: run
            import pathlib

            import firecube

            out = pathlib.Path.cwd() / "out"
            layout = firecube.ArrayLayout(
                chunks={"timestamp": 2, "latitude": 2, "longitude": 3},
                shards=firecube.STORED,
            )
            profile = firecube.LayoutProfile("options", (firecube.LayoutRule(layout, array="*"),))
            with firecube.open_product((out / "quickstart_plugin_out.zarr").as_uri(), format="zarr") as product:
                result = product.zarr.rechunk(
                    target=(out / "series.zarr").as_uri(),
                    profile=profile,
                    memory_budget=2 * 2**30,
                    workers=4,
                    report=print,
                )
            ```

            ```text
            source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb; 4 workers
            array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
            array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
            array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
            array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
            plan: 4 workers, memory budget 2147483648 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb
            expected RSS: plan figure; source-side read buffers of the store library are not included
            copied array default/firecube_timestamp_state: 2 units, band_pull
            copied array default/humidity_pct: 2 units, band_pull
            copied array default/latitude: 1 units, direct_pull
            copied array default/longitude: 1 units, direct_pull
            copied array default/temperature_c: 2 units, band_pull
            copied array default/timestamp: 2 units, band_pull
            wrote 8 of 8 documents, the root last
            verified: the output equals the source bit for bit on 6 arrays
            verified: the source matches snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3
            after snapshot 709f0844be5f258b26101ae13c9dd7c1d750dd55f26ee3ee7f9b3e4217381024
            completeness record .firecube/runs/rechunked-229a54e6-55ba-4a4c-b881-013939306e30/plan.json
            rechunked quickstart_plugin into file:///tmp/firecube-docs/out/series.zarr in run rechunk-229a54e6-55ba-4a4c-b881-013939306e30
            ```

            Run the same copy again; the output already holds it:

            ```python
            # Example: run-again
            import pathlib

            import firecube

            out = pathlib.Path.cwd() / "out"
            layout = firecube.ArrayLayout(
                chunks={"timestamp": 2, "latitude": 2, "longitude": 3},
                shards=firecube.STORED,
            )
            profile = firecube.LayoutProfile("options", (firecube.LayoutRule(layout, array="*"),))
            with firecube.open_product((out / "quickstart_plugin_out.zarr").as_uri(), format="zarr") as product:
                result = product.zarr.rechunk(
                    target=(out / "series.zarr").as_uri(),
                    profile=profile,
                    memory_budget=2 * 2**30,
                )
                print(result.outcome, result.run_id, result.completeness_record)
            ```

            ```text
            already-complete rechunk-69d01a86-5efb-447b-b224-91ecffca3d4e .firecube/runs/rechunked-69d01a86-5efb-447b-b224-91ecffca3d4e/plan.json
            ```

            Preview a rechunk of the finished copy, which a snapshot with an inventory pins:

            ```python
            # Example: preview-copy
            import pathlib

            import firecube

            out = pathlib.Path.cwd() / "out"
            layout = firecube.ArrayLayout(
                chunks={"timestamp": 4, "latitude": 2, "longitude": 3},
                shards=firecube.STORED,
            )
            profile = firecube.LayoutProfile("options", (firecube.LayoutRule(layout, array="*"),))
            with firecube.open_product((out / "series.zarr").as_uri(), format="zarr") as product:
                result = product.zarr.rechunk(
                    target=(out / "series_whole.zarr").as_uri(),
                    profile=profile,
                    memory_budget=2 * 2**30,
                    workers=4,
                    dry_run=True,
                    report=print,
                )
            ```

            ```text
            source file:///tmp/firecube-docs/out/series.zarr at snapshot cdf813e9e9bfed3a8b99899ba82db1ba4b3f28eb2ec29a2e1b75c2bdc85b639b, held by its inventory; 6 arrays, layout sha256:b34ebf057c8e591a7d93eaae8365bf8b656bc93bed5027a2dd71c1adc9532c0c; 4 workers
            array default/firecube_timestamp_state: direct_pull, 1 units of [4], band [4], 2 decodes (1.00 per source chunk), expected RSS 81 bytes, scratch 0 bytes
            array default/humidity_pct: direct_pull, 1 units of [4, 2, 3], band [4, 2, 3], 2 decodes (1.00 per source chunk), expected RSS 927 bytes, scratch 0 bytes
            array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
            array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
            array default/temperature_c: direct_pull, 1 units of [4, 2, 3], band [4, 2, 3], 2 decodes (1.00 per source chunk), expected RSS 927 bytes, scratch 0 bytes
            array default/timestamp: direct_pull, 1 units of [4], band [4], 2 decodes (1.00 per source chunk), expected RSS 207 bytes, scratch 0 bytes
            plan: 4 workers, memory budget 2147483648 bytes, expected RSS 927 bytes, scratch 0 bytes, 10 decodes (1.00 per source chunk), bytes read unknown, layout sha256:b34ebf057c8e591a7d93eaae8365bf8b656bc93bed5027a2dd71c1adc9532c0c
            expected RSS: plan figure; source-side read buffers of the store library are not included
            would create the output; nothing is written
            ```

            Preview the export of a Zarr v2 copy with the zstd codec at level 3:

            ```python
            # Example: export-v2-preview
            import pathlib

            import firecube

            out = pathlib.Path.cwd() / "out"
            zstd = {"name": "zstd", "configuration": {"level": 3}}
            layout = firecube.ArrayLayout(
                chunks={"timestamp": 2, "latitude": 2, "longitude": 3},
                shards=firecube.STORED,
                codecs=(
                    firecube.DtypeCodecs("*", ({"name": "bytes", "configuration": {"endian": "little"}}, zstd)),
                ),
                zarr_format=2,
            )
            profile = firecube.LayoutProfile("export", (firecube.LayoutRule(layout, array="*"),))
            with firecube.open_product((out / "quickstart_plugin_out.zarr").as_uri(), format="zarr") as product:
                product.zarr.rechunk(
                    target=(out / "export_v2.zarr").as_uri(),
                    profile=profile,
                    memory_budget=2 * 2**30,
                    dry_run=True,
                    report=print,
                )
            ```

            ```text
            source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:ae3ca9f44acb6c6d34765f8e5fb2435861fa27ba9be9596b9474db004158351b; 4 workers
            array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
            array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
            array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
            array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
            plan: 4 workers, memory budget 2147483648 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:ae3ca9f44acb6c6d34765f8e5fb2435861fa27ba9be9596b9474db004158351b
            expected RSS: plan figure; source-side read buffers of the store library are not included
            would create the output; nothing is written
            ```

            Write the Zarr v2 export:

            ```python
            # Example: export-v2
            import pathlib

            import firecube

            out = pathlib.Path.cwd() / "out"
            zstd = {"name": "zstd", "configuration": {"level": 3}}
            layout = firecube.ArrayLayout(
                chunks={"timestamp": 2, "latitude": 2, "longitude": 3},
                shards=firecube.STORED,
                codecs=(
                    firecube.DtypeCodecs("*", ({"name": "bytes", "configuration": {"endian": "little"}}, zstd)),
                ),
                zarr_format=2,
            )
            profile = firecube.LayoutProfile("export", (firecube.LayoutRule(layout, array="*"),))
            with firecube.open_product((out / "quickstart_plugin_out.zarr").as_uri(), format="zarr") as product:
                product.zarr.rechunk(
                    target=(out / "export_v2.zarr").as_uri(),
                    profile=profile,
                    memory_budget=2 * 2**30,
                    report=print,
                )
            ```

            ```text
            source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:ae3ca9f44acb6c6d34765f8e5fb2435861fa27ba9be9596b9474db004158351b; 4 workers
            array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
            array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
            array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
            array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
            array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
            plan: 4 workers, memory budget 2147483648 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:ae3ca9f44acb6c6d34765f8e5fb2435861fa27ba9be9596b9474db004158351b
            expected RSS: plan figure; source-side read buffers of the store library are not included
            copied array default/firecube_timestamp_state: 2 units, band_pull
            copied array default/humidity_pct: 2 units, band_pull
            copied array default/latitude: 1 units, direct_pull
            copied array default/longitude: 1 units, direct_pull
            copied array default/temperature_c: 2 units, band_pull
            copied array default/timestamp: 2 units, band_pull
            wrote 17 of 17 documents, the root last
            verified: the output equals the source bit for bit on 6 arrays
            verified: the source matches snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3
            after snapshot 8f0823ac91e9d1a65feae17ad0b2c0102cd2724a5a406a4e83a9723b1bc45044
            completeness record .firecube/runs/rechunked-f6c0d0f7-f97d-48d0-89f7-74a16d27f3a3/plan.json
            rechunked quickstart_plugin into file:///tmp/firecube-docs/out/export_v2.zarr in run rechunk-f6c0d0f7-f97d-48d0-89f7-74a16d27f3a3
            ```

            Run the copy again after a kill and after the release of the stale claims; the run carries on from its journal:

            ```python
            # Example: resume
            import pathlib

            import firecube

            out = pathlib.Path.cwd() / "out"
            layout = firecube.ArrayLayout(
                chunks={"timestamp": 2, "latitude": 2, "longitude": 3},
                shards=firecube.STORED,
            )
            profile = firecube.LayoutProfile("options", (firecube.LayoutRule(layout, array="*"),))
            with firecube.open_product((out / "quickstart_plugin_out.zarr").as_uri(), format="zarr") as product:
                result = product.zarr.rechunk(
                    target=(out / "series.zarr").as_uri(),
                    profile=profile,
                    memory_budget=2 * 2**30,
                    report=print,
                )
                print(result.outcome, result.resumed_from)
            ```

            ```text
            source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 6d067add6d0a15039a673b03a43b8364866a50d7edf12ddf43766cec6231ec1e, held by its inventory; 6 arrays, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb; 4 workers
            resuming the plan of rechunk run rechunk-70342252-3531-443f-a62c-9cbee64b8917
            copied array default/firecube_timestamp_state: 2 units, band_pull
            copied array default/humidity_pct: 2 units, band_pull
            copied array default/latitude: 1 units, direct_pull
            copied array default/longitude: 1 units, direct_pull
            copied array default/temperature_c: 2 units, band_pull
            copied array default/timestamp: 2 units, band_pull
            wrote 8 of 8 documents, the root last
            verified: the output equals the source bit for bit on 6 arrays
            verified: the source matches snapshot 6d067add6d0a15039a673b03a43b8364866a50d7edf12ddf43766cec6231ec1e
            after snapshot 025d4134ca52aaed99b48f26ccf0ea9f8e7e30cc6c64d7183d86e35599fa01ee
            completeness record .firecube/runs/rechunked-70342252-3531-443f-a62c-9cbee64b8917/plan.json
            rechunked quickstart_plugin into file:///tmp/firecube-docs/out/series.zarr in run rechunk-70342252-3531-443f-a62c-9cbee64b8917
            rechunked None
            ```
        """
        self._product._require_open()
        return rechunk_product(
            self._product,
            target=target,
            profile=profile,
            memory_budget=memory_budget,
            workers=workers,
            product_name=product_name,
            scratch=scratch,
            dry_run=dry_run,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
        )

    def preallocate(
        self,
        plugin: type[Ingestor] | str,
        *,
        write_mode: str,
        run_id: str | None = None,
        options: Mapping[str, object] | None = None,
        input_data: str | Sequence[str] | None = None,
        input_filters: list[str] | None = None,
        stac_search: dict[str, Any] | None = None,
        slot_start: int | None = None,
        slot_end: int | None = None,
        slot_group: str | None = None,
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
        on_dry_run_group: Callable[[PreallocateDryRunGroup], None] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        """Create every array the plugin declares at its full slot count.

        The call is idempotent: arrays that already match the plan stay as they are. It
        persists the plugin's resolved index and records the run as complete or failed.
        A real run records the plugin's producer.

        Args:
            plugin: The plugin class or its registered name; it must write Zarr in parallel.
            write_mode: `"staged"` or `"direct"`, recorded in telemetry. Required.
            run_id: The run id recorded in the control plane. `None` generates one that
                starts with `preallocate:`.
            options: Typed plugin and engine options, keyed by option name.
            input_data: One source URI or several. Engine-owned arrays and observed
                coordinates need it.
            input_filters: Input filter patterns handed to the plugin.
            stac_search: The STAC item search filter of a `stac://` source.
            slot_start: First slot of the window; give it with `slot_end`.
            slot_end: Slot after the last of the window; give it with `slot_start`.
            slot_group: The one group the window applies to; `None` applies it to every group.
            dry_run: Resolve and preview only; write nothing.
            report: Receives each progress line and the two JSON documents; `None` discards them.
            warn: Receives each warning line; `None` discards them.
            on_dry_run_group: Receives one preview per bounded group in a dry run.
            logger: Receives the run-record and claim failures; `None` selects the module logger `firecube.ingestor.runtime.preallocate`.

        Raises:
            TypeError: `plugin` is an instance, not a class or a name.
            ValueError: `plugin` names no registered plugin, `write_mode` is unknown, or
                an option key belongs to no configuration tier.
            RemovedConfigKeyError: `options` holds a removed key.
            ConfigurationError: The plugin does not write Zarr in parallel, or its
                index, schema or configuration is unusable.
            SlotWindowError: The slot window or slot group does not fit the resolved index.
            SchemaDriftError: An existing array disagrees with the plan.
            ProductUnderMaintenanceError: Another owner holds the exclusive maintenance claim.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                product.zarr.preallocate(
                    "my_plugin", write_mode="direct", input_data="file:///data/incoming"
                )
            ```

            Preview the preallocation of the test plugin on a new store. The call writes no array and no record:

            ```python
            # Example: preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(
                target, format="zarr", product_name="my_product", require_label=False
            ) as product:
                product.zarr.preallocate("my_plugin", write_mode="direct", dry_run=True, report=print)
            ```

            ```text
            {"identity_hash":"7a98a1f62a8088fd97b034e737020fc53963107d1ad40c2f1a4c5ddd13dee485","index":{"groups":{"data":{"kind":"regular_time","params":{"cadence_s":1,"epoch":"2024-01-01T00:00:00Z","mode":"exact"},"size":1000}},"name":"my_plugin_index_v1","schema_version":"v1"},"recorded_at":"dry-run","recorded_by_run_id":"dry-run","schema_version":"v1"}
            ```

            Preallocate the product. The first call records the product label:

            ```python
            # Example: run
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(
                target, format="zarr", product_name="my_product", require_label=False
            ) as product:
                product.zarr.preallocate("my_plugin", write_mode="direct", report=print)
            ```

            ```text
            resolved index: created
            array data/data: created
            array data/lat: created
            array data/timestamp: created (regular coord materialization)
            {
              "status": "ok",
              "plugin": "my_plugin",
              "product": "my_product",
              "target": "file:///tmp/firecube-docs/out/cube.zarr",
              "groups": {
                "data": 1000
              }
            }
            ```

            Preallocate a new store of a plugin that declares 1000 slots:

            ```python
            # Example: ownership-preallocate
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "demo.zarr").as_uri()
            with firecube.open_product(
                target, format="zarr", product_name="my_product", require_label=False
            ) as product:
                product.zarr.preallocate("my_plugin", write_mode="direct", report=print)
            ```

            ```text
            resolved index: created
            array data/data: created
            array data/lat: created
            array data/timestamp: created (regular coord materialization)
            {
              "status": "ok",
              "plugin": "my_plugin",
              "product": "my_product",
              "target": "file:///tmp/firecube-docs/out/demo.zarr",
              "groups": {
                "data": 1000
              }
            }
            ```

            Preallocate the store that parallel workers write:

            ```python
            # Example: run-preallocate
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "parallel.zarr").as_uri()
            with firecube.open_product(
                target, format="zarr", product_name="my_product", require_label=False
            ) as product:
                product.zarr.preallocate("my_plugin", write_mode="direct", report=print)
            ```

            ```text
            resolved index: created
            array data/data: created
            array data/lat: created
            array data/timestamp: created (regular coord materialization)
            {
              "status": "ok",
              "plugin": "my_plugin",
              "product": "my_product",
              "target": "file:///tmp/firecube-docs/out/parallel.zarr",
              "groups": {
                "data": 1000
              }
            }
            ```
        """
        self._product._require_open()
        _require_write_mode(write_mode)
        _require_slot_pair(slot_start, slot_end)
        product = self._product
        plugin_name, plugin_cls = resolve_plugin(plugin)
        ingestor = build_plugin(product, plugin_cls, with_control_plane=True)
        require_direct_zarr(ingestor, plugin_name=plugin_name, action="slot-range parallelism")
        sources = source_tuple(input_data)
        plugin_ctx = configure_plugin(
            ingestor,
            product,
            run_id="zarr-preallocate",
            options=options,
            sources=sources,
            input_filters=input_filters,
            stac_search=stac_search,
            execution=ExecutionParams(write_mode=write_mode),
        )
        # A dry run records no run, so it captures no producer.
        producer = (
            None
            if dry_run
            else capture_producer(
                plugin_name=plugin_name,
                plugin_cls=type(ingestor),
                configs={
                    "engine": ingestor.engine_config,
                    "template": ingestor.template_config,
                    "plugin": ingestor.plugin_config,
                },
            )
        )
        preallocate_product(
            product,
            ingestor,
            plugin_ctx=plugin_ctx,
            plugin_name=plugin_name,
            storage_config=_storage_config(product),
            write_mode=write_mode,
            run_id=run_id,
            input_data=sources or None,
            slot_start=slot_start,
            slot_end=slot_end,
            slot_group=slot_group,
            dry_run=dry_run,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
            on_dry_run_group=on_dry_run_group,
            logger=logger if logger is not None else _PREALLOCATE_LOG,
            producer=producer,
        )

    def slots(
        self,
        plugin: type[Ingestor] | str,
        *,
        write_mode: str,
        options: Mapping[str, object] | None = None,
        input_data: str | Sequence[str] | None = None,
        input_filters: list[str] | None = None,
        stac_search: dict[str, Any] | None = None,
        slot_size: int | None = None,
        resume: bool = True,
        allow_above_ceiling: bool = False,
        alignment_warnings: bool = True,
        warn: Callable[[str], None] | None = None,
    ) -> list[GroupSlotPlan]:
        """Return the slot plan of every group the plugin declares, in group order.

        The call reads the plugin's index and schema, the stored layout and, when
        resuming, the recorded coverage. It writes nothing.

        Args:
            plugin: The plugin class or its registered name; it must write Zarr in parallel.
            write_mode: `"staged"` or `"direct"`, handed to the plugin's context. Required.
            options: Typed plugin and engine options, keyed by option name.
            input_data: One source URI or several. A plugin with an AUTO axis needs it,
                unless it discovers its own source files.
            input_filters: Input filter patterns handed to the plugin.
            stac_search: The STAC item search filter of a `stac://` source.
            slot_size: The slot size of every group; `None` gives each group its time unit.
            resume: Leave out the slots the control plane records as covered.
            allow_above_ceiling: Return a plan with more ranges than the ceiling.
            alignment_warnings: Log the chunk-alignment warnings.
            warn: Receives each warning that the stored index records disagree with the plugin; `None` discards them.

        Returns:
            One plan per group of the resolved index, sorted by group name.

        Raises:
            TypeError: `plugin` is an instance, not a class or a name.
            ValueError: `plugin` names no registered plugin, `write_mode` is unknown, or
                an option key belongs to no configuration tier.
            ConfigurationError: The plugin does not write Zarr in parallel.
            SlotPlanBlockedError: Chunk alignment leaves remaining slots no window covers.
            SlotPlanCeilingError: The plan exceeds the range ceiling.
            SlotPlanError: The plugin's index, schema or slot size is unusable.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                plans = product.zarr.slots(
                    "my_plugin", write_mode="direct", input_data="file:///data/incoming", slot_size=24
                )
                for plan in plans:
                    print(plan.name, plan.total, plan.range_count)
            ```

            Print the slot plan of the preallocated product, one range for each stored unit:

            ```python
            # Example: plan
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct"):
                    for slot_start, slot_end in plan.ranges():
                        print(plan.name, slot_start, slot_end)
            ```

            ```text
            data 0 100
            data 100 200
            data 200 300
            data 300 400
            data 400 500
            data 500 600
            data 600 700
            data 700 800
            data 800 900
            data 900 1000
            ```

            Plan larger ranges with `slot_size`. The size must be a multiple of the stored unit:

            ```python
            # Example: plan-size
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct", slot_size=200):
                    for slot_start, slot_end in plan.ranges():
                        print(plan.name, slot_start, slot_end)
            ```

            ```text
            data 0 200
            data 200 400
            data 400 600
            data 600 800
            data 800 1000
            ```

            Read the static owner of each group, the range whose worker writes the static arrays:

            ```python
            # Example: static-owner
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct"):
                    print(plan.name, plan.static_owner)
            ```

            ```text
            data (0, 100)
            ```

            Plan again after two workers ended. The plan leaves out the ranges that completed runs cover:

            ```python
            # Example: plan-remaining
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct"):
                    for slot_start, slot_end in plan.ranges():
                        print(plan.name, slot_start, slot_end)
            ```

            ```text
            data 200 300
            data 300 400
            data 400 500
            data 500 600
            data 600 700
            data 700 800
            data 800 900
            data 900 1000
            ```

            Plan the ranges of a preallocated product that no worker has written:

            ```python
            # Example: fix-plan
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "fix.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct"):
                    for slot_start, slot_end in plan.ranges():
                        print(plan.name, slot_start, slot_end)
            ```

            ```text
            data 0 100
            data 100 200
            data 200 300
            data 300 400
            data 400 500
            data 500 600
            data 600 700
            data 700 800
            data 800 900
            data 900 1000
            ```

            Plan again after one worker wrote its range. The plan leaves out that range:

            ```python
            # Example: fix-remaining
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "fix.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct"):
                    for slot_start, slot_end in plan.ranges():
                        print(plan.name, slot_start, slot_end)
            ```

            ```text
            data 100 200
            data 200 300
            data 300 400
            data 400 500
            data 500 600
            data 600 700
            data 700 800
            data 800 900
            data 900 1000
            ```

            Print the planned ranges of the preallocated store. Each range covers one chunk:

            ```python
            # Example: ownership-plan
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "demo.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct"):
                    for slot_start, slot_end in plan.ranges():
                        print(plan.name, slot_start, slot_end)
            ```

            ```text
            data 0 100
            data 100 200
            data 200 300
            data 300 400
            data 400 500
            data 500 600
            data 600 700
            data 700 800
            data 800 900
            data 900 1000
            ```

            Print the planned ranges before any worker starts:

            ```python
            # Example: run-plan
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "parallel.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct"):
                    for slot_start, slot_end in plan.ranges():
                        print(plan.name, slot_start, slot_end)
            ```

            ```text
            data 0 100
            data 100 200
            data 200 300
            data 300 400
            data 400 500
            data 500 600
            data 600 700
            data 700 800
            data 800 900
            data 900 1000
            ```

            Print the planned ranges again after two workers ended. The plan leaves out the ranges that completed runs cover:

            ```python
            # Example: run-plan-remaining
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "parallel.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct"):
                    for slot_start, slot_end in plan.ranges():
                        print(plan.name, slot_start, slot_end)
            ```

            ```text
            data 200 300
            data 300 400
            data 400 500
            data 500 600
            data 600 700
            data 700 800
            data 800 900
            data 900 1000
            ```

            Plan the ranges again with the slot size of the workers. The plan leaves out the range that the worker of task index 1 wrote:

            ```python
            # Example: scheduler-plan
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "sched.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for plan in product.zarr.slots("my_plugin", write_mode="direct", slot_size=100):
                    for slot_start, slot_end in plan.ranges():
                        print(plan.name, slot_start, slot_end)
            ```

            ```text
            data 0 100
            data 200 300
            data 300 400
            data 400 500
            data 500 600
            data 600 700
            data 700 800
            data 800 900
            data 900 1000
            ```
        """
        self._product._require_open()
        _require_write_mode(write_mode)
        product = self._product
        plugin_name, plugin_cls = resolve_plugin(plugin)
        sources = source_tuple(input_data)
        # Source discovery needs the product's control plane; a plan without sources does not.
        ingestor = build_plugin(product, plugin_cls, with_control_plane=bool(sources))
        require_direct_zarr(ingestor, plugin_name=plugin_name, action="slot-range planning")
        plugin_ctx = configure_plugin(
            ingestor,
            product,
            run_id="zarr-slots",
            options=options,
            sources=sources,
            input_filters=input_filters,
            stac_search=stac_search,
            execution=ExecutionParams(write_mode=write_mode, slot_size=slot_size),
        )
        return plan_slots(
            product,
            ingestor,
            plugin_ctx=plugin_ctx,
            plugin_name=plugin_name,
            storage_config=_storage_config(product),
            coverage_storage_config=functools.partial(_storage_config, product),
            input_data=sources or None,
            slot_size=slot_size,
            resume=resume,
            allow_above_ceiling=allow_above_ceiling,
            alignment_warnings=alignment_warnings,
            warn=warn if warn is not None else _ignore_line,
        )

    def multires(
        self,
        *,
        resolutions: Sequence[float] | None = None,
        group: str = "",
        time_dim_name: str = "timestamp",
        lat_name: str = "lat",
        lon_name: str = "lon",
        dry_run: bool = False,
    ) -> MultiresResult | MultiresPlan:
        """Build multi-resolution layers of one dataset of the product, in place.

        Args:
            resolutions: The resolution of each layer; `None` or empty gives the default levels.
            group: The group that holds the dataset; empty names the root.
            time_dim_name: The time dimension of the dataset.
            lat_name: The 1-D latitude coordinate to coarsen.
            lon_name: The 1-D longitude coordinate to coarsen.
            dry_run: Make the same checks from reads only, write nothing and return a plan.

        Returns:
            A `MultiresResult` for a build, or a `MultiresPlan` for a dry run.

        Raises:
            ValueError: The dataset cannot be opened.
            ConfigurationError: A named coordinate is missing, not 1-D, or not on its own dimension.
            ZarrFormatRefusedError: The store holds Zarr v2 metadata.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                plan = product.zarr.multires(group="F024/FWI", dry_run=True)
                print(plan.layers)
            ```

            Preview one layer at 2 degrees for the dataset of the group `default`:

            ```python
            # Example: preview
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                plan = product.zarr.multires(
                    resolutions=[2.0], group="default", lat_name="latitude", lon_name="longitude", dry_run=True
                )
                print(plan.layers)
                for entry in plan.plan:
                    print(entry.layer, entry.lat_factor, entry.lon_factor, entry.replaces_existing)
            ```

            ```text
            ('default/multires/2.0deg',)
            default/multires/2.0deg 2 2 False
            ```

            Build the layer:

            ```python
            # Example: build
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                result = product.zarr.multires(
                    resolutions=[2.0], group="default", lat_name="latitude", lon_name="longitude"
                )
                print(result.layers)
            ```

            ```text
            ('default/multires/2.0deg',)
            ```
        """
        self._product._require_open()
        product = self._product
        config = MultiresConfig(
            product=product.label,
            group=group.strip("/"),
            resolutions=list(resolutions or DEFAULT_MULTIRES_RESOLUTIONS),
            time_dim_name=time_dim_name,
            lat_name=lat_name,
            lon_name=lon_name,
        )
        builder = ZarrMultiresBuilder(product, storage_config=_storage_config(product))
        built = builder.build(config, dry_run=dry_run)
        if dry_run:
            return MultiresPlan(
                product=built["product"],
                group=built["group"],
                store_uri=built["store_uri"],
                layers=tuple(built["layers"]),
                plan=tuple(
                    MultiresPlanEntry(
                        layer=entry["layer"],
                        lat_factor=entry["lat_factor"],
                        lon_factor=entry["lon_factor"],
                        replaces_existing=entry["replaces_existing"],
                    )
                    for entry in built["plan"]
                ),
            )
        return MultiresResult(
            product=built["product"],
            group=built["group"],
            store_uri=built["store_uri"],
            layers=tuple(built["layers"]),
        )

    def consolidate_time_coord(
        self,
        *,
        chunk_size: int | None = None,
        time_dim: str | None = None,
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
    ) -> ConsolidationSummary:
        """Rewrite each group's legacy per-slot time coordinate densely and seal it.

        The product must be local. The call repairs an interrupted earlier run first and
        records the consolidated groups in the control plane.

        Args:
            chunk_size: Chunk length of the rewritten coordinate; `None` derives it from the axis length.
            time_dim: Time-coordinate name for every group; `None` resolves it per group.
            dry_run: Report each proposal; change neither the coordinates nor the control plane.
            report: Receives each progress line; `None` discards them.

        Returns:
            The per-group outcome counts and the groups this run rewrote or recovered.

        Raises:
            ValueError: `chunk_size` is not a positive integer.
            ConfigurationError: The product is on s3, or a time coordinate cannot be resolved.
            ProductUnderMaintenanceError: Another owner holds the exclusive maintenance claim.
            SchemaDriftError: A group's store state forbids consolidation.
            ZarrFormatRefusedError: The store holds Zarr v2 metadata.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                summary = product.zarr.consolidate_time_coord(dry_run=True)
                print(summary.scanned, summary.eligible, summary.consolidated_groups)
            ```

            Preview the rewrite of the time coordinate; a dry run writes nothing:

            ```python
            # Example: preview
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "slot_time.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                summary = product.zarr.consolidate_time_coord(dry_run=True, report=print)
                print(summary.eligible, summary.already_sealed, summary.consolidated_groups)
            ```

            ```text
            Group /: no time coord, skipping
            Group /data/time:
              Current chunks: (1,)
              Current attrs: {}
              Proposed chunks: (8,)
              Markers to stamp: firecube_preallocated=True, firecube_consolidated_at=2026-12-04T10:17:49.745279+00:00
              Atomic strategy: local sibling rename
              Drift status: CLEAN (no reference index — value-preserving mode)
            1 0 ()
            ```

            Rewrite the time coordinate into dense chunks and seal the cube:

            ```python
            # Example: consolidate
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "slot_time.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                summary = product.zarr.consolidate_time_coord(report=print)
                print(summary.eligible, summary.already_sealed, summary.consolidated_groups)
            ```

            ```text
            Group /: no time coord, skipping
            Group /data: consolidated /data/time chunks (1,) -> (8,)
            1 0 ('data',)
            ```

            Run the command on a sealed cube; nothing is left to do:

            ```python
            # Example: again
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "slot_time.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                summary = product.zarr.consolidate_time_coord(report=print)
                print(summary.eligible, summary.already_sealed, summary.consolidated_groups)
            ```

            ```text
            Group /: no time coord, skipping
            Group /data: already sealed, skipping
            0 1 ()
            ```
        """
        self._product._require_open()
        if chunk_size is not None and chunk_size <= 0:
            raise ValueError(f"chunk_size must be a positive integer, not {chunk_size}")
        product = self._product
        return consolidate_time_coords(
            product,
            storage_config=_storage_config(product),
            chunk_size=chunk_size,
            time_dim=time_dim,
            dry_run=dry_run,
            report=report if report is not None else _ignore_line,
        )

    def validate(
        self,
        *,
        group: str,
        timeout: float | None = None,
        max_chunks: int | None = None,
        on_timeout: Literal["warn", "fail"] = "warn",
        time_dim: str | None = None,
    ) -> ZarrValidation:
        """Check the shapes, dtypes, chunk grid and static markers of one array or group.

        The call reads the store and writes nothing. An invalid store gives a report with
        `is_valid` false, not an error.

        Args:
            group: The array or group path inside the product, such as `F024/FWI`.
            timeout: Wall-clock seconds for the chunk scan; `None` sets no limit.
            max_chunks: Chunks to visit before the scan stops; `None` sets no limit.
            on_timeout: `"warn"` returns the partial report; `"fail"` raises when a budget runs out.
            time_dim: The time-dimension name that classifies arrays for the static-marker
                check; `None` detects it from the store.

        Returns:
            The report, with the findings that make it invalid.

        Raises:
            ConfigurationError: The product was not opened as `zarr`, or `on_timeout` is not
                `"warn"` or `"fail"`.
            FileNotFoundError: The group does not exist in the product.
            ValueError: The group cannot be validated.
            TimeoutError: `on_timeout` is `"fail"` and a budget ran out.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                report = product.zarr.validate(group="F024/FWI", time_dim="timestamp", timeout=60)
                print(report.is_valid, report.validity_issues)
            ```

            Validate a group of a public bucket without keys:

            ```python
            # Example: anonymous-validate
            import os

            import firecube
            from firecube import StorageDriverConfig

            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"], anonymous=True
            )
            with firecube.open_product(
                "s3://public-docs/products/quickstart_plugin_out.zarr", format="zarr", driver=driver
            ) as product:
                report = product.zarr.validate(group="default")
                print(report.is_valid, report.validity_issues)
            ```

            ```text
            True ()
            ```

            Validate a group and print the report:

            ```python
            # Example: validate
            import json
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                report = product.zarr.validate(group="default")
                print(json.dumps(report.to_dict(), indent=2))
            ```

            ```text
            {
              "product": "quickstart_plugin_out.zarr",
              "group": "default",
              "shape": [],
              "chunk_shape": [],
              "expected_chunks": {
                "default/firecube_timestamp_state:timestamp": 1,
                "default/humidity_pct:timestamp": 1,
                "default/humidity_pct:latitude": 1,
                "default/humidity_pct:longitude": 1,
                "default/temperature_c:timestamp": 1,
                "default/temperature_c:latitude": 1,
                "default/temperature_c:longitude": 1,
                "default/timestamp:timestamp": 1
              },
              "max_indices": {
                "default/firecube_timestamp_state:timestamp": 0,
                "default/humidity_pct:timestamp": 0,
                "default/humidity_pct:latitude": 0,
                "default/humidity_pct:longitude": 0,
                "default/temperature_c:timestamp": 0,
                "default/temperature_c:latitude": 0,
                "default/temperature_c:longitude": 0,
                "default/timestamp:timestamp": 0
              },
              "extra_chunks": [],
              "budget_exceeded": false,
              "chunks_processed": 0,
              "arrays_checked": [
                "default/firecube_timestamp_state",
                "default/humidity_pct",
                "default/temperature_c",
                "default/timestamp"
              ],
              "absent_chunk_indices": {
                "default/firecube_timestamp_state": [],
                "default/humidity_pct": [],
                "default/temperature_c": [],
                "default/timestamp": []
              },
              "info_notes": [],
              "validity_issues": [],
              "static_marker_failures": [],
              "is_valid": true
            }
            ```

            Stop the chunk scan of each array after 1 chunk. The report is partial:

            ```python
            # Example: validate-bounded
            import json
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                report = product.zarr.validate(group="default", max_chunks=1)
                summary = {
                    "budget_exceeded": report.budget_exceeded,
                    "chunks_processed": report.chunks_processed,
                    "is_valid": report.is_valid,
                }
                print(json.dumps(summary, indent=2))
            ```

            ```text
            {
              "budget_exceeded": true,
              "chunks_processed": 4,
              "is_valid": true
            }
            ```

            Raise an error when a budget runs out:

            ```python
            # Example: validate-gate
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                try:
                    product.zarr.validate(group="default", max_chunks=1, on_timeout="fail")
                except TimeoutError as error:
                    print(f"TimeoutError: {error}")
            ```

            ```text
            TimeoutError: validate_group_with_fs budget exceeded: 1 chunks processed (max_chunks=1, timeout_s=None)
            ```
        """
        self._product._require_open()
        product = self._product
        if product.identity.format != "zarr":
            raise ConfigurationError(
                "zarr.validate needs a product opened with format 'zarr'; "
                f"this product was opened with format {product.identity.format!r}."
            )
        if on_timeout not in _ON_TIMEOUT:
            raise ConfigurationError(f"on_timeout must be 'warn' or 'fail', not {on_timeout!r}.")
        report = validate_group_with_fs(
            product.session.fs(),
            product.identity.product_uri,
            group,
            timeout_s=timeout,
            max_chunks=max_chunks,
            on_timeout=on_timeout,
            time_dim_name=time_dim,
        )
        return _validation_from_report(report)


class ProductZarrMetadata:
    """The Zarr metadata revision commands of one open product.

    Reach it as `product.zarr.metadata`; do not construct it yourself. Applied
    revisions are listed through `product.records`. After the block of `open_product`
    ends, every method raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    def apply(
        self,
        step_id: str,
        *,
        step_options: Mapping[str, Any] | None = None,
        allow: Collection[str] = (),
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
    ) -> ZarrMetadataRevisionResult:
        """Apply one installed Zarr metadata revision as a recorded maintenance run.

        The installed revisions are read from their entry points. A revision already
        applied with the same version and options is not applied again.

        Args:
            step_id: The id of the metadata revision to apply.
            step_options: The options the metadata revision is built with.
            allow: Attribute classes the run may change beyond descriptive ones:
                `"interpretation"`, `"unknown"`, or both.
            dry_run: Report the plan and the classes, and write nothing.
            report: Receives progress and plan lines; `None` discards them.
            warn: Receives each bookkeeping warning line; `None` discards them.

        Returns:
            The outcome, the run, the before snapshot and the documents written.

        Raises:
            ValueError: `allow` names another class.
            StepIdentityError: The revision is not installed, or ran at another version.
            StepPreconditionError: A revision it depends on is not applied.
            AttributeClassError: The plan changes an attribute its class refuses.
            MigrationPlanError: The revision refuses its options or fails to plan.
            ExclusiveMaintenanceRefusedError: Another claim, an unfinished run or a damaged run blocks it.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.zarr.metadata.apply("my_revision", dry_run=True)
                print(result.outcome, result.documents)
            ```

            Preview a registered step. The plugin `my_plugin` is a placeholder for the plugin that registers the step:

            ```python
            # Example: preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.apply(
                    "my_plugin:set-attr",
                    step_options={"key": "title", "value": "Daily temperature"},
                    dry_run=True,
                    report=print,
                )
                print(result.outcome)
            ```

            ```text
            set /:title
            class /:title: descriptive, allowed
            write zarr.json
            planned outcome: executed
            dry-run
            ```

            Apply the step:

            ```python
            # Example: run
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.apply(
                    "my_plugin:set-attr",
                    step_options={"key": "title", "value": "Daily temperature"},
                    report=print,
                )
                print(result.outcome)
            ```

            ```text
            set /:title
            class /:title: descriptive, allowed
            write zarr.json
            outcome: executed
            before snapshot ddb5406ce409a766b154ad5af863dc20ebaf21e660b658727f4b45bb0ae5e8c1
            wrote 1 of 1 planned documents
            step my_plugin:set-attr executed in run zarr-metadata-revision-ad99e2bc-372d-4b63-9b64-5738529aabf8
            executed
            ```
        """
        self._product._require_open()
        return apply_zarr_metadata_revision(
            self._product,
            step_id=step_id,
            load_steps=load_zarr_metadata_revisions,
            step_options=step_options,
            allow=allow,
            dry_run=dry_run,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
        )

    def set(
        self,
        assignments: Mapping[str, Any],
        *,
        remove: Sequence[str] = (),
        node: str = "",
        note: str | None = None,
        allow: Collection[str] = (),
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
    ) -> ZarrMetadataRevisionResult:
        """Set and remove attributes of one node as an ad-hoc metadata revision.

        The run gets a generated unique id, so it never resumes an earlier run.

        Args:
            assignments: Attribute names and the JSON values to set.
            remove: Attribute names to remove.
            node: The node path; empty names the root group.
            note: Free text stored beside the record, or `None`.
            allow: Attribute classes the run may change beyond descriptive ones:
                `"interpretation"`, `"unknown"`, or both.
            dry_run: Report the plan and the classes, and write nothing.
            report: Receives progress and plan lines; `None` discards them.
            warn: Receives each bookkeeping warning line; `None` discards them.

        Returns:
            The result of the run; `producer_plugin` names the plugin that produced the store.

        Raises:
            ValueError: `allow` names another class.
            MigrationPlanError: The call changes nothing, a name is both set and removed,
                a value is not JSON, or the node does not exist.
            AttributeClassError: The plan changes an attribute its class refuses.
            MigrationRefusedError: A real run finds the store without a control plane.
            ExclusiveMaintenanceRefusedError: Another claim, an unfinished run or a damaged run blocks it.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.zarr.metadata.set(
                    {"title": "Fire weather index"}, node="F024/FWI", note="add a title"
                )
                print(result.outcome, result.documents)
            ```

            Preview the change of one descriptive attribute:

            ```python
            # Example: preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.set({"title": "Daily temperature"}, dry_run=True, report=print)
                print(result.outcome)
            ```

            ```text
            set /:title
            class /:title: descriptive, allowed
            write zarr.json
            planned outcome: executed
            dry-run
            ```

            Make the change:

            ```python
            # Example: run
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.set(
                    {"title": "Daily temperature"}, note="add the title", report=print
                )
                print(result.outcome)
            ```

            ```text
            set /:title
            class /:title: descriptive, allowed
            write zarr.json
            outcome: executed
            before snapshot 70e6a9947e551e4de4fb7eba7f958cfb50a3cd1835737e85feb8f418f11cbfca
            wrote 1 of 1 planned documents
            step firecube:ad-hoc-990fc530-9cf8-45ba-9426-93e1ad339993 executed in run zarr-metadata-revision-1000aaf8-6398-4702-99f7-b12199d5dfb2
            executed
            ```

            Change an interpretation attribute without `allow`. The call refuses:

            ```python
            # Example: refused
            import pathlib

            import firecube
            from firecube.errors import AttributeClassError

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                try:
                    product.zarr.metadata.set(
                        {"valid_range": [0, 400]}, node="default/temperature_c", dry_run=True, report=print
                    )
                except AttributeClassError as error:
                    print(error)
            ```

            ```text
            set default/temperature_c:valid_range
            class default/temperature_c:valid_range: interpretation, refused
            write default/temperature_c/zarr.json
            write zarr.json
            planned outcome: executed
            Step firecube:ad-hoc-c337314c-e919-476f-8a61-eae4035ea0e8 changes attributes it may not change: default/temperature_c:valid_range (interpretation). Pass allow='interpretation' to change them.
            ```

            Preview the same change with `allow=("interpretation",)`:

            ```python
            # Example: allow-preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.set(
                    {"valid_range": [0, 400]},
                    node="default/temperature_c",
                    allow=("interpretation",),
                    dry_run=True,
                    report=print,
                )
                print(result.outcome)
            ```

            ```text
            set default/temperature_c:valid_range
            class default/temperature_c:valid_range: interpretation, allowed
            write default/temperature_c/zarr.json
            write zarr.json
            planned outcome: executed
            dry-run
            ```

            Make the interpretation change:

            ```python
            # Example: allow-run
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.set(
                    {"valid_range": [0, 400]},
                    node="default/temperature_c",
                    allow=("interpretation",),
                    note="set the valid range",
                    report=print,
                )
                print(result.outcome)
            ```

            ```text
            set default/temperature_c:valid_range
            class default/temperature_c:valid_range: interpretation, allowed
            write default/temperature_c/zarr.json
            write zarr.json
            outcome: executed
            before snapshot 86fe75eb1dc881e944b5b44914fcf39f3934fb3780ad2402fa92924489316cf4
            wrote 2 of 2 planned documents
            step firecube:ad-hoc-7ecf2cc5-0720-4dd7-b176-9ebadb697a00 executed in run zarr-metadata-revision-544c150d-e4da-4950-b054-e43b8e8c6848
            executed
            ```

            Write the dataset version that a plugin names, before a release:

            ```python
            # Example: set-dataset-version
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "my_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                result = product.zarr.metadata.set(
                    {"dataset_version": "2.0.0"},
                    allow=["unknown"],
                    note="dataset version for release 2.0.0",
                )
                print(result.outcome)
            ```

            ```text
            executed
            ```

            Preview the change of the root attribute `title` of an adopted Zarr format 2 store:

            ```python
            # Example: adopted-preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "adopted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.set({"title": "Daily temperature"}, dry_run=True, report=print)
                print(result.outcome)
            ```

            ```text
            set /:title
            class /:title: descriptive, allowed
            write .zattrs
            write .zmetadata (consolidated image)
            planned outcome: executed
            dry-run
            ```

            Set the root attribute `title` of an adopted Zarr format 2 store:

            ```python
            # Example: adopted-set
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "adopted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.set({"title": "Daily temperature"}, note="add the title", report=print)
                print(result.outcome)
            ```

            ```text
            set /:title
            class /:title: descriptive, allowed
            write .zattrs
            write .zmetadata (consolidated image)
            outcome: executed
            before snapshot d11aad00adb118b0e7814572e2a24a94c2cd957ad43f5d0a2d7dbd4421d45261
            wrote 2 of 2 planned documents
            step firecube:ad-hoc-99c305fa-4eea-4002-811b-10d80c2808a4 executed in run zarr-metadata-revision-75205f1a-accb-4585-81b6-e721675a8874
            executed
            ```
        """
        self._product._require_open()
        return apply_ad_hoc_zarr_metadata_revision(
            self._product,
            assignments=assignments,
            remove=remove,
            node=node,
            note=note,
            allow=allow,
            dry_run=dry_run,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
        )

    def consolidate(
        self,
        *,
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
    ) -> MetadataConsolidationResult:
        """Rebuild every consolidated metadata image of the product from the live documents.

        A group without an image gets none. The run writes no other document.

        Args:
            dry_run: Report the documents a run would write; take no claim and write nothing.
            report: Receives progress and plan lines; `None` discards them.
            warn: Receives each bookkeeping warning line; `None` discards them.

        Returns:
            The outcome, the run and the documents written.

        Raises:
            MetadataConsolidationRefusedError: The store holds both Zarr formats, or has no control plane.
            MigrationPlanError: The store has no root group, or an image cannot be built.
            ExclusiveMaintenanceRefusedError: Another claim, an unfinished run or a damaged run blocks it.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.zarr.metadata.consolidate(dry_run=True)
                print(result.outcome, result.documents)
            ```

            Preview the consolidation of the metadata:

            ```python
            # Example: preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.consolidate(dry_run=True, report=print)
                print(result.outcome, result.documents)
            ```

            ```text
            would write zarr.json
            dry-run ('zarr.json',)
            ```

            Consolidate the metadata:

            ```python
            # Example: run
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.zarr.metadata.consolidate(report=print)
                print(result.outcome, result.documents)
            ```

            ```text
            wrote zarr.json in run zarr-metadata-consolidate-ae9cbb69-846b-40a3-984f-cc198aec0b4d
            consolidated ('zarr.json',)
            ```
        """
        self._product._require_open()
        return consolidate_zarr_metadata(
            self._product,
            dry_run=dry_run,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
        )


class ProductZarrIndex:
    """The resolved-index commands of one open product.

    Reach it as `product.zarr.index`; do not construct it yourself. After the block of
    `open_product` ends, every method raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    def _configurer(
        self, options: Mapping[str, object] | None
    ) -> Callable[[Any, str], PluginContext]:
        """Return the callable that configures a built plugin with `options` for one run id."""
        product = self._product

        def configure(ingestor: Any, run_id: str) -> PluginContext:
            return configure_plugin(ingestor, product, run_id=run_id, options=options)

        return configure

    def rebuild(
        self,
        plugin: type[Ingestor] | str,
        *,
        options: Mapping[str, object] | None = None,
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
        logger: logging.Logger | None = None,
    ) -> IndexRebuildResult:
        """Persist the resolved-index record the plugin declares, and mirror it on the root.

        Every refusal comes before the record is written. The call records its run as
        complete or failed.

        Args:
            plugin: The plugin class or its registered name.
            options: Typed plugin options, keyed by option name.
            dry_run: Make the refusals from reads only, report what would be written, write nothing.
            report: Receives the outcome line; `None` discards them.
            warn: Receives the conflict message; `None` discards them.
            logger: Receives the index-ensured event log and run-record failures; `None` selects the module logger `firecube.ingestor.runtime.index_record`.

        Returns:
            The outcome, the persisted identity hash and the run id.

        Raises:
            TypeError: `plugin` is an instance, not a class or a name.
            ValueError: `plugin` names no registered plugin.
            IndexRecordError: The plugin declares no index or a failing one.
            ResolvedIndexConflictError: The control plane holds a different record.
            ResolvedIndexAttrsConflictError: The root attribute disagrees with the stored record.
            ProductUnderMaintenanceError: Another owner holds the exclusive maintenance claim.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.zarr.index.rebuild("my_plugin", dry_run=True)
                print(result.outcome, result.identity_hash)
            ```

            Preview the rebuild of a store that holds no record. The call writes nothing and prints what a real run writes:

            ```python
            # Example: preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="indexed", require_label=False) as product:
                product.zarr.index.rebuild("my_plugin", dry_run=True, report=print)
            ```

            ```text
            Dry run: would write the index record and mirror it on the root attributes (identity_hash=e005a8267701c3fe) and record one rebuild run; nothing is written
            ```

            Rebuild the record of a store that holds none. The call writes the record, mirrors its hash on the root attributes and records one `rebuild` run:

            ```python
            # Example: rebuild
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="indexed", require_label=False) as product:
                product.zarr.index.rebuild("my_plugin", report=print)
            ```

            ```text
            Rebuilt index record: identity_hash=e005a8267701c3fe
            ```
        """
        self._product._require_open()
        product = self._product
        plugin_name, plugin_cls = resolve_plugin(plugin)
        ingestor = build_plugin(product, plugin_cls, with_control_plane=True)
        return rebuild_index_record(
            product,
            ingestor,
            plugin_name=plugin_name,
            logger=logger if logger is not None else _INDEX_LOG,
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
            configure=self._configurer(options),
            dry_run=dry_run,
        )

    def verify(
        self,
        plugin: type[Ingestor] | str | None = None,
        *,
        options: Mapping[str, object] | None = None,
    ) -> IndexVerification:
        """Compare the stored resolved-index record with its root attribute and, optionally, the plugin.

        The call writes nothing. It builds the plugin only after the record checks pass.

        Args:
            plugin: The plugin class or its registered name to compare against; `None`
                skips the comparison.
            options: Typed plugin options, keyed by option name. They need `plugin`.

        Returns:
            The verdict, with the hashes it compared.

        Raises:
            TypeError: `plugin` is an instance, not a class or a name.
            ValueError: `options` are given without `plugin`, or `plugin` names no registered plugin.
            IndexRecordError: The plugin declares no index or a failing one.
            ManifestError: The root attributes cannot be read.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                verdict = product.zarr.index.verify("my_plugin")
                print(verdict.outcome, verdict.detail)
            ```

            Verify the record of a product against its root attributes:

            ```python
            # Example: verify
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                verdict = product.zarr.index.verify()
                print(verdict.outcome, verdict.identity_hash[:16])
            ```

            ```text
            verified e005a8267701c3fe
            ```

            Verify the record, and compare it with the index that the plugin declares:

            ```python
            # Example: verify-plugin
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                verdict = product.zarr.index.verify("my_plugin")
                print(verdict.outcome, verdict.identity_hash[:16])
            ```

            ```text
            verified e005a8267701c3fe
            ```

            Verify a product whose root attribute differs from the record. The verdict is `attrs-drift`:

            ```python
            # Example: verify-attrs-drift
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                verdict = product.zarr.index.verify()
                print(verdict.outcome, verdict.identity_hash[:16], verdict.attrs_hash[:16])
            ```

            ```text
            attrs-drift e005a8267701c3fe 0000000000000000
            ```

            Verify a product whose record file is gone and whose root attribute holds a hash. The verdict is `attrs-without-record`:

            ```python
            # Example: verify-attrs-without-record
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                verdict = product.zarr.index.verify()
                print(verdict.outcome, verdict.attrs_hash[:16])
            ```

            ```text
            attrs-without-record e005a8267701c3fe
            ```

            Verify a product whose record file is not valid JSON. The verdict is `unreadable-record`:

            ```python
            # Example: verify-unreadable-record
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                verdict = product.zarr.index.verify()
                print(verdict.outcome)
                print(verdict.detail)
            ```

            ```text
            unreadable-record
            resolved-index record is not valid JSON: Expecting value: line 2 column 1 (char 19)
            ```

            Verify a cube that holds only the legacy slot-index record. The verdict is `legacy-record`:

            ```python
            # Example: verify-legacy-record
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                verdict = product.zarr.index.verify("my_plugin")
                print(verdict.outcome)
            ```

            ```text
            legacy-record
            ```
        """
        self._product._require_open()
        product = self._product
        if plugin is None:
            if options:
                raise ValueError("options need a plugin to configure")
            return verify_index_record(product)
        plugin_name = plugin if isinstance(plugin, str) else resolve_plugin(plugin)[0]

        def load_plugin() -> Any:
            return build_plugin(product, resolve_plugin(plugin)[1], with_control_plane=True)

        return verify_index_record(
            product,
            plugin_name=plugin_name,
            load_plugin=load_plugin,
            configure=self._configurer(options),
        )
