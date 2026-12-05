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
from typing import TYPE_CHECKING, Any, cast

from firecube._api.advise import ProductAdvise
from firecube._api.archive import ProductArchive
from firecube._api.catalog import ProductCatalog
from firecube._api.chunks import ProductChunks
from firecube._api.ingest import run_ingest
from firecube._api.parquet import ProductParquet
from firecube._api.release import ProductRelease
from firecube._api.snapshot import ProductSnapshot
from firecube._api.zarr import ProductZarr
from firecube.core.controlplane.product_label import check_product_label
from firecube.core.filesystem import StorageFilesystemFull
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
        """Return the core handle; refuse a closed one, or one that settles a label still unstamped.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ProductLabelConflictError: The handle settles its label, and the store records
                several labels and no stamp.
        """
        handle = self._open_handle()
        if handle.settles_label:
            # Only adopt may act before the stamp; the ordinary check refuses every other use.
            fs = cast(StorageFilesystemFull, handle.session.fs())
            check_product_label(fs, handle.identity.control_root_uri, handle.label)
        return handle

    def _open_handle(self) -> _core_open.Product:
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

            Ingest the four sample files into a new store:

            ```python
            # Example: ingest
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "python_ingest.zarr").as_uri()
            with firecube.open_product(target, format="zarr", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="direct",
                )
                print(result.run_id)
                print(product.label)
            ```

            ```text
            quickstart_plugin-host-f1c00ccf7e9c479ca99b53e6db3a7f0d
            quickstart_plugin
            ```

            Repeat the delivery with `resume_existing=True`. The run skips the time steps that the product holds:

            ```python
            # Example: resume
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "python_ingest.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="direct",
                    resume_existing=True,
                )
                print(product.records.read_run(result.run_id).timestamps_skipped)
            ```

            ```text
            4
            ```

            Ingest the assets of one STAC collection that a search selects. The output comes from an example catalog with four items:

            ```python
            # Example: stac
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "stac.zarr").as_uri()
            with firecube.open_product(target, format="zarr", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources="stac://stac.example.com/v1/collections/example-collection",
                    write_mode="direct",
                    stac_search={"datetime": "2024-07-01T00:00:00Z/2024-07-01T06:00:00Z"},
                )
                print(result.run_id)
            ```

            ```text
            quickstart_plugin-host-f99180fe5402404088012b2bc0eaa9c8
            ```

            Keep only the assets whose file name matches a filter. The output comes from the same example catalog:

            ```python
            # Example: stac-filters
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "stac_filtered.zarr").as_uri()
            with firecube.open_product(target, format="zarr", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources="stac://stac.example.com/v1/collections/example-collection",
                    write_mode="direct",
                    input_filters=["sample0[34].nc"],
                )
                print(result.run_id)
            ```

            ```text
            quickstart_plugin-host-1e5801f8fc7d485f9e77b692445e0b77
            ```

            Ingest into an S3 bucket. The driver carries the endpoint and the keys:

            ```python
            # Example: s3-ingest
            import os
            import pathlib

            import firecube
            from firecube import StorageDriverConfig

            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            source = (pathlib.Path.cwd() / "sample_data").as_uri()
            with firecube.open_product(
                "s3://firecube-docs/products/quickstart_plugin_out.zarr",
                format="zarr",
                driver=driver,
                product_name="quickstart_plugin",
                require_label=False,
            ) as product:
                result = product.ingest("quickstart_plugin", sources=source, write_mode="staged")
                print(result.run_id)
            ```

            ```text
            quickstart_plugin-host-9a25e31c271f4089b03cf78d4de2233d
            ```

            Preview a run. The plan lists the batches and what blocks the run, and the call writes nothing:

            ```python
            # Example: preview
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                    dry_run=True,
                )
                print(json.dumps(result.manifest["plan"], indent=2))
            ```

            ```text
            {
              "batches": [
                {
                  "batch_id": "quickstart_plugin_batch_0000",
                  "files_count": 4,
                  "size_bytes": 40936,
                  "groups": [
                    "default"
                  ]
                }
              ],
              "batches_total": 1,
              "batches_truncated": false,
              "groups": [
                "default"
              ],
              "slot_range": null,
              "resume_guard": {
                "status": "pass",
                "reason": null
              },
              "fresh_output": {
                "status": "pass",
                "required": false,
                "reason": null
              },
              "maintenance": {
                "status": "pass",
                "reason": null
              },
              "index": {
                "status": "none",
                "reason": null
              },
              "blocked": []
            }
            ```

            Run the plan and print the summary of the run:

            ```python
            # Example: run
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                )
                print(json.dumps({key: result.manifest[key] for key in ["stored_at", "files", "run_id"]}, indent=2))
            ```

            ```text
            {
              "stored_at": "file:///tmp/firecube-docs/out/cube.zarr",
              "files": 14,
              "run_id": "quickstart_plugin-host-60c77b757eab4576847d553814287855"
            }
            ```

            Preview the same delivery again. The plan blocks the run and names the way out:

            ```python
            # Example: preview-repeat
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                    dry_run=True,
                )
                print(json.dumps(result.manifest["plan"]["resume_guard"], indent=2))
            ```

            ```text
            {
              "status": "blocked",
              "reason": "Existing entries for product 'quickstart_plugin' (plugin=quickstart_plugin) detected. Rerun with resume_existing=true to continue, or force_reingest=true to overwrite. Use validate_zarr=true to inspect storage (may be slow)."
            }
            ```

            Name the workspace and remove it when the run ends:

            ```python
            # Example: cleanup-workspace
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                    workspace=str(root / "scratch"),
                    cleanup_workspace=True,
                )
                print(result.manifest["stored_at"])
            ```

            ```text
            file:///tmp/firecube-docs/out/cube.zarr
            ```

            Save the manifest of a run and print its pipeline timings:

            ```python
            # Example: measure
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                )
                pathlib.Path("summary.json").write_text(json.dumps(result.manifest, indent=2))
                pipeline = result.manifest["metrics"]["pipeline"]
                keys = ["files_processed", "duration_total_s", "duration_pipeline_s", "duration_upload_s", "non_cpu_wait_s", "storage_client_errors", "batches_failed"]
                print(json.dumps({key: pipeline[key] for key in keys}, indent=2))
            ```

            ```text
            {
              "files_processed": 300,
              "duration_total_s": 3.054567337036133,
              "duration_pipeline_s": 3.054567337036133,
              "duration_upload_s": 0.0,
              "non_cpu_wait_s": 0.0,
              "storage_client_errors": 0,
              "batches_failed": 0
            }
            ```

            Ingest 300 files with the default batch size:

            ```python
            # Example: batch-default
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "batch-default.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                keys = ["workers", "batch_size", "batches_total", "duration_total_s", "cpu_utilization_estimate"]
                print(json.dumps({key: pipeline[key] for key in keys}, indent=2))
            ```

            ```text
            {
              "workers": 1,
              "batch_size": 10,
              "batches_total": 30,
              "duration_total_s": 3.060109853744507,
              "cpu_utilization_estimate": 1.0
            }
            ```

            Raise the batch size with `pipeline_batch_size`:

            ```python
            # Example: batch-larger
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "batch-larger.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    options={"pipeline_batch_size": 30},
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                keys = ["workers", "batch_size", "batches_total", "duration_total_s", "cpu_utilization_estimate"]
                print(json.dumps({key: pipeline[key] for key in keys}, indent=2))
            ```

            ```text
            {
              "workers": 1,
              "batch_size": 30,
              "batches_total": 10,
              "duration_total_s": 2.0281715393066406,
              "cpu_utilization_estimate": 1.0
            }
            ```

            Raise the worker count with `pipeline_workers`:

            ```python
            # Example: workers-raised
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "workers-raised.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    options={"pipeline_workers": 4, "pipeline_batch_size": 30},
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                keys = ["workers", "batch_size", "batches_total", "duration_total_s", "cpu_utilization_estimate"]
                print(json.dumps({key: pipeline[key] for key in keys}, indent=2))
            ```

            ```text
            {
              "workers": 4,
              "batch_size": 30,
              "batches_total": 10,
              "duration_total_s": 2.1183817386627197,
              "cpu_utilization_estimate": 0.3134912718446578
            }
            ```

            Use a batch size that does not divide the chunk size. Count the unaligned batches:

            ```python
            # Example: align-before
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "unaligned.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    options={"zarr_chunk_shape": {"timestamp": 10}, "pipeline_batch_size": 7},
                )
                zarr = result.manifest["metrics"]["zarr"]
                pipeline = result.manifest["metrics"]["pipeline"]
                print(json.dumps({"unaligned_batches": zarr["unaligned_batches"], "duration_total_s": pipeline["duration_total_s"]}, indent=2))
            ```

            ```text
            {
              "unaligned_batches": 42,
              "duration_total_s": 5.121503829956055
            }
            ```

            Use a batch size that equals the chunk size:

            ```python
            # Example: align-after
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "aligned.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    options={"zarr_chunk_shape": {"timestamp": 10}, "pipeline_batch_size": 10},
                )
                zarr = result.manifest["metrics"]["zarr"]
                pipeline = result.manifest["metrics"]["pipeline"]
                print(json.dumps({"unaligned_batches": zarr["unaligned_batches"], "duration_total_s": pipeline["duration_total_s"]}, indent=2))
            ```

            ```text
            {
              "unaligned_batches": 0,
              "duration_total_s": 3.616703748703003
            }
            ```

            Write small chunks:

            ```python
            # Example: chunks-small
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "small-chunks.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    options={"pipeline_batch_size": 10, "zarr_chunk_shape": {"timestamp": 2, "latitude": 50, "longitude": 75}},
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(json.dumps({"bytes": result.manifest["bytes"], "duration_total_s": pipeline["duration_total_s"]}, indent=2))
            ```

            ```text
            {
              "bytes": 276056722,
              "duration_total_s": 9.226762056350708
            }
            ```

            Group the small chunks into shards:

            ```python
            # Example: shard
            import json
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "sharded.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    options={
                        "pipeline_batch_size": 10,
                        "zarr_chunk_shape": {"timestamp": 2, "latitude": 50, "longitude": 75},
                        "zarr_sharding": True,
                        "zarr_shard_shape": {"timestamp": 10, "latitude": 200, "longitude": 300},
                    },
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(json.dumps({"bytes": result.manifest["bytes"], "duration_total_s": pipeline["duration_total_s"]}, indent=2))
            ```

            ```text
            {
              "bytes": 276137797,
              "duration_total_s": 4.591265678405762
            }
            ```

            Upload with one worker:

            ```python
            # Example: upload-1-worker
            import json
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
            target = "s3://my-bucket/products/upload-1.zarr"
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False, driver=driver) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    upload_workers=1,
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                keys = ["duration_pipeline_s", "duration_upload_s"]
                print(json.dumps({key: pipeline[key] for key in keys}, indent=2))
            ```

            ```text
            {
              "duration_pipeline_s": 5.467483043670654,
              "duration_upload_s": 4.798781394958496
            }
            ```

            Upload with the default of four workers:

            ```python
            # Example: upload-default
            import json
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
            target = "s3://my-bucket/products/upload-4.zarr"
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False, driver=driver) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                keys = ["duration_pipeline_s", "duration_upload_s"]
                print(json.dumps({key: pipeline[key] for key in keys}, indent=2))
            ```

            ```text
            {
              "duration_pipeline_s": 5.885899543762207,
              "duration_upload_s": 2.2694690227508545
            }
            ```

            Upload with 16 workers:

            ```python
            # Example: upload-16-workers
            import json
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
            target = "s3://my-bucket/products/upload-16.zarr"
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False, driver=driver) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    upload_workers=16,
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                keys = ["duration_pipeline_s", "duration_upload_s"]
                print(json.dumps({key: pipeline[key] for key in keys}, indent=2))
            ```

            ```text
            {
              "duration_pipeline_s": 5.89229941368103,
              "duration_upload_s": 2.2623403072357178
            }
            ```

            Print the peak memory of a run with four workers and a batch size of 100:

            ```python
            # Example: peak-memory
            import pathlib
            import resource

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "memory-base.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    options={"pipeline_workers": 4, "pipeline_batch_size": 100},
                )
                print(f"Maximum resident set size (kbytes): {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}")
            ```

            ```text
            Maximum resident set size (kbytes): 606912
            ```

            Print the peak memory with a batch size of 10:

            ```python
            # Example: peak-memory-batch
            import pathlib
            import resource

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "memory-batch.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    options={"pipeline_workers": 4, "pipeline_batch_size": 10},
                )
                print(f"Maximum resident set size (kbytes): {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}")
            ```

            ```text
            Maximum resident set size (kbytes): 308576
            ```

            Print the peak memory with one worker and a batch size of 10:

            ```python
            # Example: peak-memory-workers
            import pathlib
            import resource

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "memory-workers.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "big_data").as_uri(),
                    write_mode="staged",
                    options={"pipeline_workers": 1, "pipeline_batch_size": 10},
                )
                print(f"Maximum resident set size (kbytes): {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}")
            ```

            ```text
            Maximum resident set size (kbytes): 263988
            ```

            Run an ingest with the metrics push configured in the environment:

            ```python
            # Example: push-metrics
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="quickstart_plugin", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                )
                print(result.manifest["stored_at"])
            ```

            ```text
            file:///tmp/firecube-docs/out/cube.zarr
            ```

            Run the worker of the first slot range of a preallocated product, then print the files it processed and the batches that failed:

            ```python
            # Example: worker-first
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "my_plugin", sources=(), write_mode="direct", slot_window=(0, 100), slot_group="data"
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(pipeline["files_processed"], pipeline["batches_failed"])
            ```

            ```text
            100 0
            ```

            Run the worker of the second slot range. The ranges are disjoint, so a worker can run beside the first:

            ```python
            # Example: worker-second
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "my_plugin", sources=(), write_mode="direct", slot_window=(100, 200), slot_group="data"
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(pipeline["files_processed"], pipeline["batches_failed"])
            ```

            ```text
            100 0
            ```

            Run the worker whose range starts at the static owner. It writes the static arrays:

            ```python
            # Example: static-owner-worker
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "static.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "my_plugin",
                    sources=(),
                    write_mode="direct",
                    slot_window=(0, 100),
                    slot_group="data",
                    suppress_static_emission_for_non_owner=True,
                    static_owner_slot_start=0,
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(pipeline["files_processed"], pipeline["batches_failed"])
            ```

            ```text
            100 0
            ```

            Run another worker with the same owner value. It skips the static arrays:

            ```python
            # Example: static-other-worker
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "static.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "my_plugin",
                    sources=(),
                    write_mode="direct",
                    slot_window=(100, 200),
                    slot_group="data",
                    suppress_static_emission_for_non_owner=True,
                    static_owner_slot_start=0,
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(pipeline["files_processed"], pipeline["batches_failed"])
            ```

            ```text
            100 0
            ```

            Run one planned range of a preallocated product:

            ```python
            # Example: fix-worker
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "fix.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "my_plugin",
                    sources=(),
                    write_mode="direct",
                    slot_window=(0, 100),
                    slot_group="data",
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(pipeline["files_processed"], pipeline["batches_failed"])
            ```

            ```text
            100 0
            ```

            ```python
            # Example: resume-after-crash
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "crash.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                    resume_existing=True,
                )
                print(result.run_id)
            ```

            ```text
            quickstart_plugin-host-de0fa8e6d37048eda29679212f1654af
            ```

            ```python
            # Example: resume-after-abandon
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "stuck.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                    resume_existing=True,
                )
                print(result.run_id)
            ```

            ```text
            quickstart_plugin-host-85b3dab4f8904c4f91cd9df8b5b27598
            ```

            ```python
            # Example: resume-after-failed-batch
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "failed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "batches").as_uri(),
                    write_mode="direct",
                    options={"pipeline_batch_size": 2},
                    resume_existing=True,
                )
                print(result.run_id)
            ```

            ```text
            quickstart_plugin-host-895a398c214e4f54b87b29d9afdb815f
            ```

            ```python
            # Example: resume-after-damaged-run
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "damaged.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                    resume_existing=True,
                )
                print(result.run_id)
            ```

            ```text
            quickstart_plugin-host-b0ae0643f2694680ae13468c1be83f28
            ```

            Write the data of the range again over the stored time steps. The run records the status complete:

            ```python
            # Example: reingest
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "scratch.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(pathlib.Path.cwd() / "sample_data").as_uri(),
                    write_mode="direct",
                    force_reingest=True,
                )
                print(product.records.read_run(result.run_id).status)
            ```

            ```text
            complete
            ```

            Run a worker for a range that splits a stored chunk. The call raises [`ConfigurationError`][firecube.errors.ConfigurationError] before it writes:

            ```python
            # Example: ownership-refusal
            import pathlib

            import firecube
            from firecube.errors import ConfigurationError

            target = (pathlib.Path.cwd() / "out" / "demo.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                try:
                    product.ingest(
                        "my_plugin", sources=(), write_mode="direct", slot_window=(0, 150), slot_group="data"
                    )
                except ConfigurationError as error:
                    print(error)
            ```

            ```text
            Group 'data' chunk_shapes=[(100, 10)]; slot range [0, 150) misaligned. Suggested aligned range: [0, 200)
            ```

            Run the worker of the first planned range, then print the files it processed and the batches that failed:

            ```python
            # Example: ownership-run
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "demo.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "my_plugin", sources=(), write_mode="direct", slot_window=(0, 100), slot_group="data"
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(pipeline["files_processed"], pipeline["batches_failed"])
            ```

            ```text
            100 0
            ```

            Run the worker of the first range of the store, then print the files it processed and the batches that failed:

            ```python
            # Example: run-worker-first
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "parallel.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "my_plugin", sources=(), write_mode="direct", slot_window=(0, 100), slot_group="data"
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(pipeline["files_processed"], pipeline["batches_failed"])
            ```

            ```text
            100 0
            ```

            Run the worker of the second range. The ranges are disjoint, so this worker can run beside the first:

            ```python
            # Example: run-worker-second
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "parallel.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "my_plugin", sources=(), write_mode="direct", slot_window=(100, 200), slot_group="data"
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(pipeline["files_processed"], pipeline["batches_failed"])
            ```

            ```text
            100 0
            ```

            Ingest the first two source files into a new store, then print the number of files that the run processed:

            ```python
            # Example: backup-first-files
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "backup.zarr").as_uri()
            with firecube.open_product(target, format="zarr", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "backup_source").as_uri(),
                    write_mode="direct",
                )
                print(result.manifest["metrics"]["pipeline"]["files_processed"])
            ```

            ```text
            2
            ```

            Ingest the source directory again with `resume_existing=True`, then print the time steps that the run skipped:

            ```python
            # Example: backup-more-files
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "backup.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "backup_source").as_uri(),
                    write_mode="direct",
                    resume_existing=True,
                )
                print(product.records.read_run(result.run_id).timestamps_skipped)
            ```

            ```text
            2
            ```

            Install the OpenTelemetry provider of the host before the call. Firecube adds no exporter to it and sends its spans there. The example prints the name of each span as it ends. Replace the console exporter with an `OTLPSpanExporter` to send the spans to a collector:

            ```python
            # Example: host-traces
            import pathlib

            import firecube
            from opentelemetry import trace
            from opentelemetry.sdk.resources import Resource
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor

            provider = TracerProvider(resource=Resource.create({"service.name": "nightly-job"}))
            provider.add_span_processor(
                SimpleSpanProcessor(ConsoleSpanExporter(formatter=lambda span: f"{span.name}\\n"))
            )
            trace.set_tracer_provider(provider)

            root = pathlib.Path.cwd()
            target = (root / "out" / "traced.zarr").as_uri()
            with firecube.open_product(target, format="zarr", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="direct",
                )
            print(result.run_id)
            ```

            ```text
            firecube.batch.prepare
            firecube.batch.zarr_write
            firecube.batch
            firecube.finalize
            firecube.ingest
            quickstart_plugin-host-2f458c24bd0f47a29e5e5dfe85724f7c
            ```

            Configure the standard `logging` module of the host. Firecube logs to the loggers under `firecube` and installs no handler. The example uses the plain layout of the CLI and prints the first 2 lines of the log:

            ```python
            # Example: log-plain
            import logging
            import pathlib

            import firecube

            logging.basicConfig(
                filename="job.log",
                level=logging.INFO,
                format="[%(asctime)s] [%(levelname)s] [%(name)s:%(lineno)d] %(message)s",
                datefmt="%H:%M:%S",
            )

            root = pathlib.Path.cwd()
            target = (root / "out" / "plain.zarr").as_uri()
            with firecube.open_product(target, format="zarr", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                )
            print(result.manifest["stored_at"])
            print(*pathlib.Path("job.log").read_text().splitlines()[:2], sep="\\n")
            ```

            ```text
            file:///tmp/firecube-docs/out/plain.zarr
            [12:49:46] [INFO] [firecube.ingestor.quickstart_plugin:150] resume-guard: duration=0.0003s runs_enumerated=0 spans_scanned=0 product=quickstart_plugin
            [12:49:46] [INFO] [firecube.ingestor.quickstart_plugin:636] Found 4 files
            ```

            Pass `no_progress` in `options` to silence the progress lines of a run with 2 or more pipeline workers. The example counts the log lines of a run without and with the option:

            ```python
            # Example: log-no-progress
            import logging
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            for name, extra in (("progress", {}), ("quiet", {"no_progress": True})):
                log = pathlib.Path(f"job-{name}.log")
                logging.basicConfig(filename=log, level=logging.INFO, force=True)
                target = (root / "out" / f"{name}.zarr").as_uri()
                with firecube.open_product(target, format="zarr", require_label=False) as product:
                    product.ingest(
                        "quickstart_plugin",
                        sources=(root / "sample_data").as_uri(),
                        write_mode="staged",
                        options={"pipeline_workers": 2, "pipeline_batch_size": 2, **extra},
                    )
                print(name, len(log.read_text().splitlines()))
            ```

            ```text
            progress 7
            quiet 5
            ```

            Set `KFP_RUN_ID` in the environment of the process. The call reads it and tags every span of the run. The example collects the spans with the exporter of the host, then reads the run ID of Firecube from the span `firecube.ingest` and from the records:

            ```python
            # Example: run-identifier
            import os
            import pathlib

            import firecube
            from opentelemetry import trace
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.trace.export import SimpleSpanProcessor
            from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

            os.environ["KFP_RUN_ID"] = "nightly-0042"
            exporter = InMemorySpanExporter()
            provider = TracerProvider()
            provider.add_span_processor(SimpleSpanProcessor(exporter))
            trace.set_tracer_provider(provider)

            root = pathlib.Path.cwd()
            target = (root / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr", require_label=False) as product:
                result = product.ingest(
                    "quickstart_plugin",
                    sources=(root / "sample_data").as_uri(),
                    write_mode="staged",
                )
                spans = exporter.get_finished_spans()
                tagged = [s.name for s in spans if s.attributes.get("kfp_run_id") == "nightly-0042"]
                print(len(tagged), "of", len(spans), "spans carry kfp_run_id")
                ingest_span = next(s for s in spans if s.name == "firecube.ingest")
                print(ingest_span.attributes["firecube.run_id"])
                for run in product.records.list_runs():
                    print(run.run_id, run.status, run.parts, run.events)
            ```

            ```text
            5 of 5 spans carry kfp_run_id
            quickstart_plugin-host-3647ac32a19d4e96a8d9d0bf7b91c577
            quickstart_plugin-host-3647ac32a19d4e96a8d9d0bf7b91c577 complete 2 3
            ```

            Derive the range of a worker from the task index of the scheduler. The call reads no environment variable, so the example reads `JOB_COMPLETION_INDEX` itself. The default `1` lets the example run outside a scheduler:

            ```python
            # Example: scheduler-index
            import os
            import pathlib

            import firecube

            task_index = int(os.environ.get("JOB_COMPLETION_INDEX", "1"))
            slot_size = 100
            window = (task_index * slot_size, (task_index + 1) * slot_size)

            target = (pathlib.Path.cwd() / "out" / "sched.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.ingest(
                    "my_plugin",
                    sources=(),
                    write_mode="direct",
                    slot_window=window,
                    slot_group="data",
                    slot_size=slot_size,
                )
                pipeline = result.manifest["metrics"]["pipeline"]
                print(pipeline["files_processed"], pipeline["batches_failed"])
            ```

            ```text
            100 0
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

        Opened with `settle_label`, it stamps the label on a store whose runs name several
        labels, after admission under that label. It rewrites no run; every run is read
        under the stamp. A held claim of another label refuses it.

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

            Preview the adoption of a store that xarray wrote. The call writes nothing and prints what a real run records:

            ```python
            # Example: preview
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "foreign.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="foreign", require_label=False) as product:
                product.adopt(dry_run=True, report=print, warn=print)
            ```

            ```text
            would adopt the store as product foreign in one adopt run (Zarr format 3); nothing is written
            product label foreign would be recorded
            ```

            Adopt the store. The call writes one `adopt` run and records the label:

            ```python
            # Example: adopt
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "foreign.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="foreign", require_label=False) as product:
                product.adopt(report=print, warn=print)
            ```

            ```text
            adopted the store as product foreign (run adopt-10c639ff-1bd6-41b4-a4fa-b84ce5391c7d, Zarr format 3)
            ```

            Adopt a Zarr v2 store under a new label:

            ```python
            # Example: adopt-v2-store
            import pathlib

            import firecube

            legacy = (pathlib.Path.cwd() / "out" / "legacy.zarr").as_uri()
            with firecube.open_product(legacy, format="zarr", product_name="legacy_product", require_label=False) as product:
                result = product.adopt(report=print, warn=print)
                print(result.outcome, result.run_id, result.zarr_format)
            ```

            ```text
            adopted the store as product legacy_product (run adopt-a3e76af4-711e-4f53-8754-eeab98e34223, Zarr format 2)
            Warning: the store of product legacy_product is Zarr format 2. Firecube cannot append to it, so ingest and preallocate do not support this store. Upgrade it to Zarr format 3 with upgrade_product before you ingest into it.
            adopted adopt-a3e76af4-711e-4f53-8754-eeab98e34223 2
            ```

            Adopt a Zarr format 2 store that xarray wrote. The call records the label `my_product`:

            ```python
            # Example: adopted-adopt
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "adopted.zarr").as_uri()
            with firecube.open_product(target, format="zarr", product_name="my_product", require_label=False) as product:
                product.adopt(report=print, warn=print)
            ```

            ```text
            adopted the store as product my_product (run adopt-9cd64078-b7ec-48e7-b60d-eb187a4b4e13, Zarr format 2)
            Warning: the store of product my_product is Zarr format 2. Firecube cannot append to it, so ingest and preallocate do not support this store. Upgrade it to Zarr format 3 with upgrade_product before you ingest into it.
            ```
        """
        return adopt_product(
            self._open_handle(),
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
    settle_label: bool = False,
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
        settle_label: Open an unstamped store whose run records name several labels,
            `product_name` among them, so that `Product.adopt` stamps `product_name`.
            Until the stamp exists, every member except `adopt`, `identity` and `label`
            raises `ProductLabelConflictError`.

    Yields:
        The handle of the open product.

    Raises:
        ValueError: `target` is not a storage URI, `format` is unknown, `product_name`
            is empty, or `settle_label` is set without `product_name`.
        ProductLabelMissingError: The store records no label and `require_label` is set.
        ProductLabelMismatchError: The store records a label other than `product_name`.
        ManifestError: The stamp or a control-plane record cannot be read.
        ProductLabelConflictError: An unstamped store's records name several labels, and
            `settle_label` is unset or `product_name` is not one of them.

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
        settle_label=settle_label,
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
