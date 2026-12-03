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

"""The product handle with its ingest and maintenance methods, the function that opens it,
and the function that lists the products under a base URI."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from firecube._api.advise import ProductAdvise
from firecube._api.archive import ProductArchive
from firecube._api.catalog import ProductCatalog
from firecube._api.chunks import ProductChunks
from firecube._api.ingest import run_ingest
from firecube._api.parquet import ProductParquet
from firecube._api.release import ProductRelease
from firecube._api.snapshot import ProductSnapshot
from firecube._api.zarr import ProductZarr
from firecube.core.product import open as _core_open
from firecube.core.product.identity import ProductIdentity
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.session import StorageSession
from firecube.core.storage.uri import StorageUri
from firecube.maintenance.zarr.metadata import adopt_product, list_applied_zarr_metadata_revisions

if TYPE_CHECKING:
    from firecube.core.product.records import ProductRecords
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.ingestor.contracts.interfaces import Ingestor
    from firecube.ingestor.types.context import IngestResult
    from firecube.maintenance.zarr.metadata import AdoptionResult, ZarrMetadataRevisionRun

# The path under the base URI that the scan opens; it names no product.
_SCAN_LABEL = "__firecube_controlplane__"


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


class Product:
    """An open product store, with its ingest and maintenance commands as methods.

    `open_product` builds it; do not construct it yourself. `ingest` runs a plugin
    into the store. The families mirror the command tree: `advise`, `archive`, `catalog`,
    `chunks`, `parquet`, `release`, `snapshot` and `zarr`. `records` reads the control-plane
    records.

    After the block of `open_product` ends, `identity` and `label` stay readable. Every
    other member raises `RuntimeError`, and so does every method of a family kept from the block.
    """

    __slots__ = ("_handle", "_named")

    def __init__(self, handle: _core_open.Product, *, named: bool) -> None:
        """Hold the core handle that `open_product` built.

        Args:
            handle: The core handle; the product reaches the store only through it.
            named: Whether the caller of `open_product` gave a product name.
        """
        self._handle = handle
        self._named = named

    def _core_handle(self) -> _core_open.Product:
        """Return the core handle, or refuse a product whose block has ended.

        Raises:
            RuntimeError: The block of `open_product` has ended.
        """
        self._handle._require_open()
        return self._handle

    def _bind_label(self, label: str) -> None:
        """Rebind the core handle to `label`, and close the manager it built under the old one."""
        handle = self._core_handle()
        identity = ProductIdentity.from_uri(
            handle.identity.product_uri, format=handle.identity.format, product_name=label
        )
        handle._session = StorageSession(
            StorageBinding(identity=identity, driver=handle._session.binding.driver)
        )
        handle.identity = identity
        manager, handle._manager = handle._manager, None
        if manager is not None:
            manager.close()

    @property
    def identity(self) -> ProductIdentity:
        """The product's URI, control root, format and label; readable after the block ends.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                identity = product.identity
            print(identity.product_name, identity.product_uri.to_str(), identity.format)
            ```
        """
        return self._handle.identity

    @property
    def label(self) -> str:
        """The product label of the store; readable after the block ends.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                label = product.label
            print(label)
            ```
        """
        return self._handle.label

    @property
    def records(self) -> ProductRecords:
        """The read view of the store's control-plane records.

        A question to a view kept from the block also raises `RuntimeError` after it ends.

        Raises:
            RuntimeError: The block of `open_product` has ended.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for run in product.records.list_runs(status="complete"):
                    print(run.run_id, run.status)
            ```
        """
        return self._core_handle().records

    @property
    def advise(self) -> ProductAdvise:
        """The read-only advice commands of the product; they need a product opened as zarr.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                print(product.advise.batch_size(group="F024/FWI").recommended)
            ```
        """
        return ProductAdvise(self._core_handle())

    @property
    def archive(self) -> ProductArchive:
        """The archive commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                plan = product.archive.create("file:///data/archives/MY_PRODUCT.zip", dry_run=True)
                print(plan.archive_format, plan.archive_path)
            ```
        """
        return ProductArchive(self._core_handle())

    @property
    def catalog(self) -> ProductCatalog:
        """The catalog commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                catalog = product.catalog.intake("my_plugin", collection_id="my-collection")
            ```
        """
        return ProductCatalog(self._core_handle())

    @property
    def chunks(self) -> ProductChunks:
        """The chunk record commands of the product: deletion, runs, claims and the checkpoint.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                plan = product.chunks.delete_plan(pattern=["F024/FWI/*"])
                print(plan.count)
            ```
        """
        return ProductChunks(self._core_handle())

    @property
    def parquet(self) -> ProductParquet:
        """The Parquet commands of the product; they need a product opened as parquet.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.parquet", format="parquet") as product:
                print(product.parquet.validate().is_valid)
            ```
        """
        return ProductParquet(self._core_handle())

    @property
    def release(self) -> ProductRelease:
        """The release commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                print(product.release.verify().holds)
            ```
        """
        return ProductRelease(self._core_handle())

    @property
    def snapshot(self) -> ProductSnapshot:
        """The metadata snapshot commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                preview = product.snapshot.take(trigger="check", consistency="observation", dry_run=True)
            ```
        """
        return ProductSnapshot(self._core_handle())

    @property
    def zarr(self) -> ProductZarr:
        """The Zarr maintenance commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                print(product.zarr.validate(group="F024/FWI", time_dim="timestamp").is_valid)
            ```
        """
        return ProductZarr(self._core_handle())

    def ingest(
        self,
        plugin: type[Ingestor] | str,
        *,
        sources: str | Sequence[str],
        write_mode: str,
        options: Mapping[str, object] | None = None,
        input_filters: list[str] | None = None,
        stac_search: dict[str, Any] | None = None,
        resume_existing: bool = False,
        force_reingest: bool = False,
        upload_workers: int = 4,
        workspace: str | None = None,
        cleanup_workspace: bool = False,
        in_memory: bool = False,
        slot_window: tuple[int, int] | None = None,
        slot_group: str | None = None,
        slot_size: int | None = None,
        suppress_static_emission_for_non_owner: bool = False,
        static_owner_slot_start: int | None = None,
        dry_run: bool = False,
    ) -> IngestResult:
        """Run `plugin` into the product as one recorded run, and return its result.

        The call builds one instance of the plugin and runs it with the keywords and
        `options`. Every refusal of the call itself comes before the instance exists.

        A store that records no label takes the plugin's `PRODUCT_NAME` when the handle
        was opened without a name. The handle is rebound to that label.

        Call it on the main thread. The engine records the run start there and raises
        `ManifestError` on any other thread.

        The run leaves its workspace directory in place. Set `cleanup_workspace` to
        remove it when the run ends.

        GenericZarr appends share one resume cache per process, keyed by store URI,
        group and time dimension. A run updates its entries and never clears the cache.

        Args:
            plugin: The plugin class or its registered name, never an instance.
            sources: One source URI or several, in order: `file://`, `s3://` or
                `stac://`, or a local path. Pass `()` to a plugin that finds its own.
            write_mode: `"direct"` writes the target in place; `"staged"` writes a
                workspace copy, then publishes it. Required.
            options: Typed plugin and engine options, keyed by option name.
            input_filters: Input-file filters. Positive globs add to the built-in
                formats; `!` globs exclude. `[]` restores the built-in selection.
            stac_search: The STAC item search of every `stac://` source.
            resume_existing: Continue a compatible incomplete or overlapping run. The
                engine decides what a repeated time step does.
            force_reingest: Re-process time steps that earlier runs wrote, and record
                the replacement.
            upload_workers: Upload workers of a staged run; at least 1.
            workspace: The workspace directory. `None` creates a temporary one.
            cleanup_workspace: Remove the workspace directory when the run ends.
            in_memory: Run the plugin's DuckDB in memory.
            slot_window: One `(slot_start, slot_end)` range that the plan of
                `zarr.slots` yields; half-open.
            slot_group: The group this run owns; pass the name of the plan the window
                came from.
            slot_size: The slot size the window was planned with; the run records it.
            suppress_static_emission_for_non_owner: Skip static arrays unless the
                window starts at `static_owner_slot_start`.
            static_owner_slot_start: The start of the window that writes static arrays,
                from the plan's `static_owner`.
            dry_run: Plan the run and report what would block it; write nothing.

        Returns:
            The run's result. Its `run_id` names the run record under
            `.firecube/runs/`. A plugin that overrides `run` returns its own result.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            TypeError: `plugin` is an instance, not a class or a name.
            ValueError: `plugin` names no registered plugin, `write_mode` is unknown,
                `upload_workers` is not an integer of at least 1, a source is empty,
                `options` holds a key that a parameter sets, or the slot window is
                invalid.
            FileNotFoundError: A local source does not exist.
            RemovedConfigKeyError: `options` holds a removed key.
            ConfigurationError: `dry_run` is set and the plugin overrides `run`, or the
                options or the plugin's declarations are unusable.
            MissingProductNameError: The store records no label, the handle has no name
                and the plugin declares no `PRODUCT_NAME`.
            ManifestError: The run starts on a thread other than the main thread.
            ResumeConflictError: The run would write time steps a finished run wrote,
                and neither `resume_existing` nor `force_reingest` is set.

        Examples:
            Open a new store with `require_label=False`, so the first run records the plugin's label:

            ```python
            import firecube

            uri = "file:///data/products/MY_PRODUCT.zarr"
            with firecube.open_product(uri, format="zarr", require_label=False) as product:
                result = product.ingest("my_plugin", sources="file:///data/incoming", write_mode="direct")
                print(result.run_id, product.label)
            ```
        """
        return run_ingest(
            self,
            plugin,
            sources=sources,
            write_mode=write_mode,
            options=options,
            input_filters=input_filters,
            stac_search=stac_search,
            resume_existing=resume_existing,
            force_reingest=force_reingest,
            upload_workers=upload_workers,
            workspace=workspace,
            cleanup_workspace=cleanup_workspace,
            in_memory=in_memory,
            slot_window=slot_window,
            slot_group=slot_group,
            slot_size=slot_size,
            suppress_static_emission_for_non_owner=suppress_static_emission_for_non_owner,
            static_owner_slot_start=static_owner_slot_start,
            dry_run=dry_run,
        )

    def adopt(
        self,
        *,
        dry_run: bool = False,
        report: Callable[[str], None] | None = None,
        warn: Callable[[str], None] | None = None,
    ) -> AdoptionResult:
        """Adopt the store's current metadata as the product's baseline.

        Args:
            dry_run: Report what the adoption would record, and write nothing.
            report: Receives each progress line; `None` discards them.
            warn: Receives each warning line; `None` discards them.

        Returns:
            What the adoption recorded, or would record in a dry run.

        Raises:
            RuntimeError: The block of `open_product` has ended.

        Examples:
            Open an unlabelled store under the label to record, then preview the adoption:

            ```python
            import firecube

            uri = "file:///data/products/MY_PRODUCT.zarr"
            with firecube.open_product(uri, format="zarr", product_name="MY_PRODUCT", require_label=False) as product:
                result = product.adopt(dry_run=True)
                print(result.outcome, result.label_recorded)
            ```
        """
        return adopt_product(
            self._core_handle(),
            report=report if report is not None else _ignore_line,
            warn=warn if warn is not None else _ignore_line,
            dry_run=dry_run,
        )


def _read_revisions(
    product: _core_open.Product, mark_undone: bool
) -> tuple[ZarrMetadataRevisionRun, ...]:
    """Read the metadata revision runs of `product`; the reader that `open_product` binds."""
    return list_applied_zarr_metadata_revisions(product, mark_undone=mark_undone)


@contextmanager
def open_product(
    target: StorageUri | str,
    *,
    format: str,
    driver: StorageDriverConfig | None = None,
    product_name: str | None = None,
    require_label: bool = True,
) -> Iterator[Product]:
    """Open the product at `target` and yield its handle for the block.

    The store's recorded label is read before the handle exists, so a refusal writes
    nothing. When the block ends, also on an exception, the manager the handle built is
    closed and the handle refuses further use. A setting given in `driver` is never
    overridden by the environment, and `open_product` exports nothing to it. With the
    `fsspec` driver, a setting left out of `driver` can come from the `AWS_*` environment.
    The handle's `records` can list the applied metadata revisions.

    Args:
        target: The product URI. A string is parsed as a `StorageUri`.
        format: The product format, one of `zarr`, `parquet` or `tensogram`.
        driver: The storage driver settings, built with `StorageDriverConfig.from_options`.
            `None` uses the defaults: `fsspec`, no endpoint, no credentials.
        product_name: The label the caller expects. A store that records another
            label is refused. A store that records none opens under this label.
        require_label: Refuse a store that records no label. When `False`, such a
            store opens under `product_name`, else under the normalised URI.

    Yields:
        The handle of the open product.

    Raises:
        ValueError: `target` is not a storage URI, `format` is unknown, or
            `product_name` is empty.
        ProductLabelMissingError: The store records no label and `require_label` is set.
        ProductLabelMismatchError: The store records a label other than `product_name`.
        ManifestError: The stamp or a control-plane record cannot be read.
        ProductLabelConflictError: An unstamped store's records name several labels.

    Examples:
        ```python
        import firecube

        with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
            print(product.label, product.identity.format)
        ```
    """
    with _core_open.open_product(
        target,
        format=format,
        driver=driver,
        product_name=product_name,
        require_label=require_label,
        revisions_reader=_read_revisions,
    ) as handle:
        # A given name is the caller's label, even when it equals the URI.
        yield Product(handle, named=product_name is not None)


@dataclass(frozen=True)
class ProductLocation:
    """One product store that `list_products` found.

    Attributes:
        uri: The URI of the store.
        label: The product label the store records, or `None` when it records none.
    """

    uri: StorageUri
    label: str | None


def list_products(
    base: StorageUri | str, *, driver: StorageDriverConfig | None = None
) -> tuple[ProductLocation, ...]:
    """Find every product store with a control plane under `base`; write nothing.

    A store that records no label is listed with label `None`; `open_product` refuses it
    unless `require_label` is `False`.

    Args:
        base: The URI to scan. A string is parsed as a `StorageUri`.
        driver: The storage driver settings. `None` uses the defaults: `fsspec`, no
            endpoint, no credentials.

    Returns:
        The stores found, each with the label it records.

    Raises:
        ValueError: `base` is not a storage URI.
        ManifestError: A store's stamp, run record or claim record cannot be read.
        ProductLabelConflictError: An unstamped store's records name several labels.

    Examples:
        ```python
        import firecube

        for found in firecube.list_products("file:///data/products"):
            print(found.uri.to_str(), found.label)
        ```
    """
    uri = base if isinstance(base, StorageUri) else StorageUri.parse(base)
    # The scan root names no product, so no label is expected of whatever is stored there.
    with _core_open.open_product(
        uri.join(_SCAN_LABEL), format="zarr", driver=driver, require_label=False
    ) as scan_root:
        return tuple(
            ProductLocation(uri=found, label=label)
            for found, label in scan_root.manager.discover_products()
        )
