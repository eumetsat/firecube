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

"""The read view of a product's control-plane records.

`Product.records` returns it. The package `__init__` does not re-export this module, for
the reason `open.py` gives.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any, Literal, Protocol

from firecube.core.errors import ConfigurationError

if TYPE_CHECKING:
    from datetime import datetime

    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.metadata_snapshots import Snapshot, SnapshotRecord
    from firecube.core.controlplane.releases import StoredRelease
    from firecube.core.controlplane.types import (
        ClaimInfo,
        ResolvedIndexRecord,
        RunInfo,
        RunProducer,
        SpanInfo,
        SpanListing,
        UnfinishedRuns,
    )
    from firecube.core.product.open import Product
    from firecube.core.zarr.migration import ReleaseRecord


class RevisionRun(Protocol):
    """The fields a caller reads of a recorded Zarr metadata revision run."""

    @property
    def run_id(self) -> str: ...
    @property
    def status(self) -> str: ...
    @property
    def step_id(self) -> str: ...
    @property
    def distribution(self) -> str: ...
    @property
    def version(self) -> str: ...
    @property
    def outcome(self) -> str: ...
    @property
    def started_at(self) -> float: ...
    @property
    def ad_hoc(self) -> bool: ...
    @property
    def note(self) -> str | None: ...
    @property
    def changed_keys(self) -> tuple[tuple[str, str], ...]: ...
    @property
    def undone(self) -> bool: ...
    @property
    def rewritten_keys(self) -> tuple[tuple[str, str], ...]: ...


type RevisionsReader = Callable[[Product, bool], tuple[RevisionRun, ...]]
"""Reads the recorded metadata revision runs of a product; the second argument is `mark_undone`."""


class RevisionReaderNotBoundError(ConfigurationError):
    """The product was opened without the reader of metadata revision runs.

    Open the product with `firecube.open_product` to list its revisions.
    """

    def __init__(self) -> None:
        super().__init__(
            "This product was opened without the reader of metadata revision runs. "
            "Open it with firecube.open_product."
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return (type(self), (), self.__dict__)


def _oldest_first[T](records: Iterable[T], age: Callable[[T], float]) -> tuple[T, ...]:
    """Return `records` as a tuple, oldest first; records of one age keep their order."""
    return tuple(sorted(records, key=age))


def _public_release(stored: StoredRelease) -> ReleaseRecord:
    """Return the public record of a stored release."""
    from firecube.core.zarr.migration import ReleaseRecord

    return ReleaseRecord(
        version=stored.version,
        created_at=stored.created_at,
        kind=stored.kind,
        snapshot=stored.snapshot,
        inventory=stored.inventory,
        artifact=stored.artifact,
        metadata_revisions=stored.metadata_revisions,
        note=stored.note,
        created_by_run=stored.created_by_run,
    )


class ManagerOwner(Protocol):
    """What the view reads through: a label and the control-plane manager bound to it."""

    @property
    def manager(self) -> ChunkManager: ...

    @property
    def label(self) -> str: ...


class ProductRecords:
    """Read the control-plane records of an open product; write nothing.

    A sequence is a tuple, oldest first by the time each record carries. Do not construct it;
    `Product.records` builds it. A call after the `open_product` block ends raises `RuntimeError`.
    """

    __slots__ = ("_product", "_revisions_reader")

    def __init__(
        self,
        product: ManagerOwner,
        revisions_reader: Callable[[bool], tuple[RevisionRun, ...]] | None = None,
    ) -> None:
        """Bind the view to the manager and label of `product`.

        Args:
            product: The open product the view reads.
            revisions_reader: Reads the metadata revision runs; takes `mark_undone`. `None`
                leaves `list_applied_metadata_revisions` unavailable.
        """
        self._product = product
        self._revisions_reader = revisions_reader

    def list_runs(
        self,
        *,
        status: str | None = None,
        order: Literal["oldest_first", "listing"] = "oldest_first",
    ) -> tuple[RunInfo, ...]:
        """Return the runs of the product, of one `status` when it is given.

        On a store with a ledger, each run has the outcome that the ledger holds. A later
        attempt that failed without a ledger entry keeps the run's earlier outcome. A failed run
        with no ledger entry and no unfinished attempt is not listed; `read_run` returns it.

        `order="listing"` keeps the store's own enumeration; the default sorts by start time.

        Args:
            status: Keep only runs of this status, such as `"complete"`. `None` keeps every listed run.
            order: `"oldest_first"` sorts by start time; `"listing"` keeps the store's order.

        Returns:
            The matching runs.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for run in product.records.list_runs(status="complete"):
                    print(run.run_id, run.started_at)
            ```

            List the runs of the product that [`Product.ingest`][firecube.Product.ingest] wrote in its examples, oldest first:

            ```python
            # Example: list-runs
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "python_ingest.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status, run.parts, run.events, run.timestamps_skipped)
            ```

            ```text
            quickstart_plugin-host-f1c00ccf7e9c479ca99b53e6db3a7f0d complete 2 3 0
            quickstart_plugin-host-b6ecce440e40427894d13733ac0e0846 complete 2 3 4
            ```

            List the runs of the product that the `stac` example of [`Product.ingest`][firecube.Product.ingest] wrote:

            ```python
            # Example: list-stac-runs
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "stac.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status, run.parts, run.events, run.timestamps_skipped)
            ```

            ```text
            quickstart_plugin-host-f99180fe5402404088012b2bc0eaa9c8 complete 2 3 0
            ```

            List the runs of the product after the preallocation. The run id starts with `preallocate:`:

            ```python
            # Example: list-preallocate-runs
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status)
            ```

            ```text
            preallocate:cb617f7f6bd44883 complete
            ```

            List the runs of the product after two workers and the preallocation:

            ```python
            # Example: list-worker-runs
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status)
            ```

            ```text
            preallocate:cb617f7f6bd44883 complete
            my_plugin-host-4a987bfe8de9489690909dd5ff23eb24__group=data__slot=0-100 complete
            my_plugin-host-863bb88360644e8c83b387e55cea9be6__group=data__slot=100-200 complete
            ```

            List the runs of a store that [`Product.adopt`][firecube.Product.adopt] adopted. The list holds the `adopt` run:

            ```python
            # Example: list-adopt-runs
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "foreign.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status)
            ```

            ```text
            adopt-10c639ff-1bd6-41b4-a4fa-b84ce5391c7d complete
            ```

            List the runs of the output of a rechunk:

            ```python
            # Example: list-rechunk-runs
            import pathlib

            import firecube

            copy = (pathlib.Path.cwd() / "out" / "series.zarr").as_uri()
            with firecube.open_product(copy, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status, run.parts, run.events)
            ```

            ```text
            rechunk-69d01a86-5efb-447b-b224-91ecffca3d4e complete 2 2
            ```

            List the runs of the output that a kill stopped:

            ```python
            # Example: list-stopped-rechunk-runs
            import pathlib

            import firecube

            copy = (pathlib.Path.cwd() / "out" / "series.zarr").as_uri()
            with firecube.open_product(copy, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status)
            ```

            ```text
            rechunk-70342252-3531-443f-a62c-9cbee64b8917 started
            ```

            List the runs of the store that a kill stopped during an upgrade:

            ```python
            # Example: list-stopped-upgrade-runs
            import pathlib

            import firecube

            legacy = (pathlib.Path.cwd() / "out" / "legacy.zarr").as_uri()
            with firecube.open_product(legacy, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status)
            ```

            ```text
            adopt-7a5a1409-50da-4fc4-a9ca-2a853371925e complete
            upgrade-2f39a8a3-1081-431a-9e63-19c6e4986eb5 started
            ```

            List the runs of a cube whose first run failed and whose second run resumed it:

            ```python
            # Example: list-failed-and-resumed-runs
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status, run.parts, run.events, run.timestamps_skipped)
            ```

            ```text
            quickstart_plugin-host-4d2d7df8b2ee45f79cff9ff6874de857 failed 2 4 0
            quickstart_plugin-host-2790fa444fb041078b01e69bf39430da complete 2 4 2
            ```

            List the failed runs of the same cube:

            ```python
            # Example: list-failed-runs
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs(status="failed"):
                    print(run.run_id, run.status, run.stale)
            ```

            ```text
            quickstart_plugin-host-4d2d7df8b2ee45f79cff9ff6874de857 failed False
            ```

            ```python
            # Example: list-started-runs
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "crash.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs(status="started"):
                    print(run.run_id, run.status, "stale" if run.stale else "active", run.parts, run.events)
            ```

            ```text
            quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd started stale 1 1
            ```

            ```python
            # Example: verify-clean
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "crash.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                print("started runs:", len(product.records.list_runs(status="started")))
                print("damaged runs:", len(product.records.list_runs(status="damaged")))
                print("held claims:", len(product.records.held_claims()))
            ```

            ```text
            started runs: 0
            damaged runs: 0
            held claims: 0
            ```

            ```python
            # Example: list-runs-after-recovery
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "crash.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                runs = product.records.list_runs()
                for run in sorted(runs, key=lambda run: (run.started_at, run.status)):
                    print(run.run_id, run.status)
            ```

            ```text
            quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd abandoned
            quickstart_plugin-host-de0fa8e6d37048eda29679212f1654af complete
            ```

            ```python
            # Example: list-killed-run
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "killed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs(status="started"):
                    print(run.run_id, run.status, "stale" if run.stale else "active")
            ```

            ```text
            release-8b855209-519f-4410-adc3-7f2f98c31c7d started stale
            ```

            ```python
            # Example: list-stuck-run
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "stuck.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs(status="started"):
                    print(run.run_id, run.status, "stale" if run.stale else "active")
            ```

            ```text
            quickstart_plugin-host-808bdac37c824e96954a9aa6f7dd5931 started stale
            ```

            ```python
            # Example: list-abandoned-run
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "stuck.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status)
            ```

            ```text
            quickstart_plugin-host-808bdac37c824e96954a9aa6f7dd5931 abandoned
            ```

            ```python
            # Example: list-damaged-run
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "damaged.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs(status="damaged"):
                    print(run.run_id, run.status, run.error, run.parts)
            ```

            ```text
            quickstart_plugin-host-6eb99aed1267420696af7e6a2c67f5df damaged unreadable_run_meta 1
            ```

            ```python
            # Example: verify-damaged-abandoned
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "damaged.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status)
                print("held claims:", len(product.records.held_claims()))
            ```

            ```text
            quickstart_plugin-host-6eb99aed1267420696af7e6a2c67f5df abandoned
            held claims: 0
            ```

            ```python
            # Example: list-failed-run
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "failed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs(status="failed"):
                    print(run.run_id, run.status, run.parts, run.events)
            ```

            ```text
            quickstart_plugin-host-9fc63f20805d41ff87ae556f64856104 failed 2 4
            ```

            ```python
            # Example: list-resumed-runs
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "failed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status, run.timestamps_skipped)
            ```

            ```text
            quickstart_plugin-host-9fc63f20805d41ff87ae556f64856104 failed 0
            quickstart_plugin-host-895a398c214e4f54b87b29d9afdb815f complete 2
            ```

            ```python
            # Example: list-before-rebuild
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "checkpoint.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                print("started runs:", len(product.records.list_runs(status="started")))
                print("damaged runs:", len(product.records.list_runs(status="damaged")))
                print("held claims:", len(product.records.held_claims()))
            ```

            ```text
            started runs: 0
            damaged runs: 0
            held claims: 0
            ```

            List the runs of a restored product. The restore appears as a `complete` run:

            ```python
            # Example: list-restore-run
            import pathlib

            import firecube

            cwd = pathlib.Path.cwd()
            target = (cwd / "restored" / "quickstart_plugin.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status, run.parts, run.events)
            ```

            ```text
            quickstart_plugin-host-90c757e20a4d43a781b129a22c4c7437 complete 2 3
            release-28043b1a-a71e-4b3a-b326-d7226d886aa7 complete 2 2
            quickstart_plugin-host-caedfcb649bd4cd291d3d89345ff75ba complete 2 3
            archive-restore-d0475b1f-1f70-4871-ad62-adda5dd106cd complete 3 3
            ```

            List the runs of a store that a restore with `overwrite=True` replaced:

            ```python
            # Example: list-replaced-run
            import pathlib

            import firecube

            cwd = pathlib.Path.cwd()
            target = (cwd / "restored" / "quickstart_plugin.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status, run.parts, run.events)
            ```

            ```text
            quickstart_plugin-host-90c757e20a4d43a781b129a22c4c7437 complete 2 3
            release-28043b1a-a71e-4b3a-b326-d7226d886aa7 complete 2 2
            quickstart_plugin-host-caedfcb649bd4cd291d3d89345ff75ba complete 2 3
            archive-create-15af66a4-175e-46f0-b6cb-81a987efee5f complete 2 2
            archive-create-3bc4c4d5-0650-4117-8b93-c0f6bd58ba7d complete 2 2
            archive-create-eaef41a6-11e4-402f-bc15-84343cfe659d complete 2 2
            archive-restore-a0c1934c-40da-4c85-980c-9bf2b9b632bc complete 3 3
            ```

            List the runs that a killed restore left in the `started` status:

            ```python
            # Example: list-interrupted-run
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "restored" / "interrupted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs(status="started"):
                    print(run.run_id, run.status, "stale" if run.stale else "active")
            ```

            ```text
            archive-restore-dc79d150-30f8-48cf-8691-2dabe7a5850b started stale
            ```

            List the runs of the target after the sweep and the second restore:

            ```python
            # Example: list-restored-runs
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "restored" / "interrupted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs(order="listing"):
                    print(run.run_id, run.status)
            ```

            ```text
            archive-restore-dc79d150-30f8-48cf-8691-2dabe7a5850b abandoned
            quickstart_plugin-host-c59276702f94441988d36e6bdc44e97b complete
            archive-restore-a6f6bb2d-a33d-433d-b74d-c4f4b3c07139 complete
            release-9df4d712-567f-40f0-a0fa-2ea0d09944fa complete
            quickstart_plugin-host-282f1bbba9994af5a5859c9ca0ccc4fb complete
            ```

            List the runs of the store after the preallocation and two workers:

            ```python
            # Example: run-list-runs
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "parallel.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_runs():
                    print(run.run_id, run.status)
            ```

            ```text
            preallocate:fc192f1851614106 complete
            my_plugin-host-58248ea61c414b3792b5b48718c4c85e__group=data__slot=0-100 complete
            my_plugin-host-10898c9aeaa34866bc05be13a076efe1__group=data__slot=100-200 complete
            ```

            ```python
            # Example: list-runs-after-upgrade-recovery
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "interrupted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                runs = product.records.list_runs()
                for run in sorted(runs, key=lambda run: (run.started_at, run.run_id)):
                    print(run.run_id, run.status)
            ```

            ```text
            quickstart_plugin-host-b33032d9d8f7428da03fa42add6513c7 complete
            quickstart_plugin-host-3fed381b81344b459e4be5ba2ef82d23 complete
            ledger-upgrade complete
            ```
        """
        runs = self._product.manager.list_runs(product=self._product.label, status=status)
        return tuple(runs) if order == "listing" else _oldest_first(runs, lambda r: r.started_at)

    def read_run(self, run_id: str) -> RunInfo:
        """Return run `run_id`.

        Args:
            run_id: The id of the run.

        Returns:
            The run.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.
            ManifestError: The run is not recorded for the product.
            ControlPlaneCorruptionError: Storage cannot read the run.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                run = product.records.read_run("RUN_ID")
                print(run.status, run.is_terminal)
            ```
        """
        return self._product.manager.read_run(product=self._product.label, run_id=run_id)

    def unfinished_runs(self) -> UnfinishedRuns:
        """Return the started and damaged runs by start time, and the unreadable ones.

        Returns:
            The runs, oldest first, and the `(run_id, error)` pair of each run storage could not read.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                unfinished = product.records.unfinished_runs()
                print([run.run_id for run in unfinished.runs], unfinished.unreadable)
            ```
        """
        from firecube.core.controlplane.types import UnfinishedRuns

        found = self._product.manager.unfinished_runs(product=self._product.label)
        return UnfinishedRuns(
            runs=_oldest_first(found.runs, lambda run: run.started_at),
            unreadable=tuple(found.unreadable),
        )

    def stale_runs(self) -> tuple[RunInfo, ...]:
        """Return the started runs whose record is stale, by start time.

        Returns:
            The stale runs, oldest first.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.
            ControlPlaneCorruptionError: A run of the product cannot be read.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for run in product.records.stale_runs():
                    print(run.run_id, run.updated_at)
            ```
        """
        runs = self._product.manager.stale_runs(product=self._product.label)
        return _oldest_first(runs, lambda run: run.started_at)

    def has_runs(self) -> bool:
        """Tell whether the product records any run, whatever its state.

        Returns:
            `True` when the product records at least one run.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                print(product.records.has_runs())
            ```
        """
        return self._product.manager.has_runs(product=self._product.label)

    def latest_producer(self) -> RunProducer | None:
        """Return the producer of the latest-started run that records one, or `None`.

        Returns:
            The producer, or `None` when no run records one.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ManifestError: A run cannot be read.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                producer = product.records.latest_producer()
                print(producer.plugin if producer else None)
            ```
        """
        return self._product.manager.latest_producer(product=self._product.label)

    def list_spans(
        self,
        *,
        group: str | None = None,
        plugin: str | None = None,
        time_overlaps: tuple[str, str] | None = None,
        include_replaced: bool = False,
        pattern: str | None = None,
        before: datetime | None = None,
        after: datetime | None = None,
        chunk_type: str | None = None,
        meta: dict[str, Any] | None = None,
        refuse_unparseable: bool = False,
    ) -> tuple[SpanInfo, ...]:
        """Return the records that every filter admits, by span time.

        `pattern`, `before`, `after`, `chunk_type`, `meta` and `refuse_unparseable` serve
        the command-line listing.

        Args:
            group: Keep only records of this group.
            plugin: Keep only records of this plugin.
            time_overlaps: Keep only spans whose data time overlaps `(start, end)`, ISO 8601.
            include_replaced: Keep records already marked replaced too.
            pattern: A glob over the record keys.
            before: Keep only records written before this time.
            after: Keep only records written after this time.
            chunk_type: Keep only records of this type, such as `span` or `chunk`.
            meta: Keep only records whose metadata holds each of these values.
            refuse_unparseable: Raise on span bounds that do not parse instead of leaving them out.

        Returns:
            The matching records, oldest first by span time.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: A read of the current state meets a `schema.json` that names an
                unknown layout or does not parse. `include_replaced=True` reads the run history
                and does not check the layout.
            UnparseableSpanBoundsError: `refuse_unparseable` is set and a time filter meets
                span bounds that do not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                spans = product.records.list_spans(group="F024/FWI", time_overlaps=("2025-01-01", "2025-02-01"))
                print(len(spans))
            ```

            List the records of a product in a bucket. The driver carries the endpoint and the keys:

            ```python
            # Example: s3-list
            import os

            import firecube
            from firecube import StorageDriverConfig

            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"],
                access_key=os.environ["FIRECUBE_ACCESS_KEY"],
                secret_key=os.environ["FIRECUBE_SECRET_KEY"],
                region=os.environ["FIRECUBE_REGION"],
            )
            with firecube.open_product(
                "s3://firecube-docs/products/quickstart_plugin_out.zarr", format="zarr", driver=driver
            ) as product:
                for span in product.records.list_spans():
                    print(span.chunk_type, span.key)
            ```

            ```text
            span span_quickstart_plugin-host-9a25e31c271f4089b03cf78d4de2233d_quickstart_plugin_batch_0000_default
            ```

            List the records of a public bucket without keys:

            ```python
            # Example: anonymous-list
            import os

            import firecube
            from firecube import StorageDriverConfig

            driver = StorageDriverConfig.from_options(
                endpoint_url=os.environ["FIRECUBE_ENDPOINT_URL"], anonymous=True
            )
            with firecube.open_product(
                "s3://public-docs/products/quickstart_plugin_out.zarr", format="zarr", driver=driver
            ) as product:
                for span in product.records.list_spans():
                    print(span.chunk_type, span.key)
            ```

            ```text
            span span_quickstart_plugin-host-0a377d83a68c4dc59ce348b2afaa2096_quickstart_plugin_batch_0000_default
            ```

            List the records of the cube whose first run failed and whose second run resumed it. The listing holds the spans of completed runs:

            ```python
            # Example: list-spans
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for span in product.records.list_spans():
                    print(span.chunk_type, span.key)
            ```

            ```text
            span span_quickstart_plugin-host-2790fa444fb041078b01e69bf39430da_quickstart_plugin_batch_0000_default
            span span_quickstart_plugin-host-2790fa444fb041078b01e69bf39430da_quickstart_plugin_batch_0001_default
            ```

            List the records whose data time overlaps a window. A record without `time_min` and `time_max` is left out:

            ```python
            # Example: list-spans-time-range
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                window = ("2024-07-01T12:00:00", "2024-07-01T18:00:00")
                for span in product.records.list_spans(time_overlaps=window):
                    print(span.chunk_type, span.key)
            ```

            ```text
            span span_quickstart_plugin-host-2790fa444fb041078b01e69bf39430da_quickstart_plugin_batch_0001_default
            ```

            List every recorded span, including the spans of failed runs and replaced spans:

            ```python
            # Example: list-spans-include-replaced
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                spans = product.records.list_spans(include_replaced=True)
                for span in sorted(spans, key=lambda span: (span.timestamp, span.key)):
                    print(span.chunk_type, span.key)
            ```

            ```text
            span span_quickstart_plugin-host-4d2d7df8b2ee45f79cff9ff6874de857_quickstart_plugin_batch_0000_default
            span span_quickstart_plugin-host-4d2d7df8b2ee45f79cff9ff6874de857_quickstart_plugin_batch_0001_default
            span span_quickstart_plugin-host-2790fa444fb041078b01e69bf39430da_quickstart_plugin_batch_0000_default
            span span_quickstart_plugin-host-2790fa444fb041078b01e69bf39430da_quickstart_plugin_batch_0001_default
            ```

            Print the newest record as JSON. The field `meta` of [`SpanInfo`][firecube.SpanInfo] holds the tracked metadata:

            ```python
            # Example: read-newest-span
            import json
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                newest = product.records.list_spans()[-1]
                record = {"key": newest.key, "type": newest.chunk_type, "size": newest.size, "meta": newest.meta}
                print(json.dumps(record, indent=2))
            ```

            ```text
            {
              "key": "span_quickstart_plugin-host-2790fa444fb041078b01e69bf39430da_quickstart_plugin_batch_0001_default",
              "type": "span",
              "size": 0,
              "meta": {
                "plugin": "quickstart_plugin",
                "run_id": "quickstart_plugin-host-2790fa444fb041078b01e69bf39430da",
                "time_min": "2024-07-01T12:00:00",
                "time_max": "2024-07-01T18:00:00",
                "group": "default",
                "batch_id": "quickstart_plugin_batch_0001"
              }
            }
            ```

            Count the records of the product after a deletion removed them all:

            ```python
            # Example: list-deleted
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "scratch.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                print(len(product.records.list_spans()))
            ```

            ```text
            0
            ```

            List the run and the batch of each record:

            ```python
            # Example: list-batches
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "scratch.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                for span in product.records.list_spans():
                    print(span.meta["run_id"], span.meta["batch_id"])
            ```

            ```text
            quickstart_plugin-host-02e11731f1614ae997541edb74b740de quickstart_plugin_batch_0000
            ```

            List the records whose data time overlaps one day:

            ```python
            # Example: list-range
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "scratch.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                spans = product.records.list_spans(time_overlaps=("2024-07-01T00:00:00", "2024-07-01T23:59:59"))
                for span in spans:
                    print(span.meta["run_id"], span.meta["batch_id"])
            ```

            ```text
            quickstart_plugin-host-7488c87a80b34debbaa1bf0602bcf39c quickstart_plugin_batch_0000
            ```

            Count the records of the product after a forced ingest wrote the cleared range again:

            ```python
            # Example: list-reingested
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "scratch.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                print(len(product.records.list_spans()))
            ```

            ```text
            1
            ```
        """
        spans = self._product.manager.list_spans(
            product=self._product.label,
            group=group,
            plugin=plugin,
            time_overlaps=time_overlaps,
            include_replaced=include_replaced,
            pattern=pattern,
            before=before,
            after=after,
            chunk_type=chunk_type,
            meta=meta,
            refuse_unparseable=refuse_unparseable,
        )
        return _oldest_first(spans, lambda span: span.timestamp)

    def spans_overlapping(self, group: str, start: int, end: int) -> tuple[SpanInfo, ...]:
        """Return the active spans of `group` that store a slot in `[start, end)`.

        An empty or inverted range overlaps no span.

        Args:
            group: The group name.
            start: The first slot of the range.
            end: The slot after the last of the range.

        Returns:
            The overlapping active spans, oldest first.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                spans = product.records.spans_overlapping("F024/FWI", 0, 24)
                print([span.key for span in spans])
            ```
        """
        spans = self._product.manager.spans_overlapping(
            product=self._product.label, group=group, start=start, end=end
        )
        return _oldest_first(spans, lambda span: span.timestamp)

    def spans_of_run(self, run_id: str) -> tuple[SpanInfo, ...]:
        """Return every active span that run `run_id` recorded.

        Args:
            run_id: The id of the run.

        Returns:
            The run's active spans, oldest first.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                spans = product.records.spans_of_run("RUN_ID")
                print(len(spans))
            ```
        """
        spans = self._product.manager.spans_of_run(product=self._product.label, run_id=run_id)
        return _oldest_first(spans, lambda span: span.timestamp)

    def list_spans_with_duplicates(
        self,
        *,
        group: str | None = None,
        plugin: str | None = None,
        time_overlaps: tuple[str, str] | None = None,
        include_replaced: bool = False,
        pattern: str | None = None,
        before: datetime | None = None,
        after: datetime | None = None,
        chunk_type: str | None = None,
        meta: dict[str, Any] | None = None,
        refuse_unparseable: bool = False,
    ) -> SpanListing:
        """Return the records `list_spans` returns and the duplicate active spans, from one read.

        Two active spans of one group that store a common slot are duplicates.
        `list_spans` can leave one of the two out; `duplicates` names both.
        The duplicates are searched among the spans that every filter except `pattern` admits.
        `pattern` narrows the listing only, so a pair is named even when it matches one span.
        With `include_replaced`, a later overwrite trims a span's slots before the comparison.

        Args:
            group: Keep only records of this group.
            plugin: Keep only records of this plugin.
            time_overlaps: Keep only spans whose data time overlaps `(start, end)`, ISO 8601.
            include_replaced: Keep records already marked replaced too.
            pattern: A glob over the record keys of the listing.
            before: Keep only records written before this time.
            after: Keep only records written after this time.
            chunk_type: Keep only records of this type, such as `span` or `chunk`.
            meta: Keep only records whose metadata holds each of these values.
            refuse_unparseable: Raise on span bounds that do not parse instead of leaving them out.

        Returns:
            The listing, oldest first, and the duplicate pairs, each older span first.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: A read of the current state meets a `schema.json` that names an
                unknown layout or does not parse. `include_replaced=True` reads the run history
                and does not check the layout.
            UnparseableSpanBoundsError: `refuse_unparseable` is set and a time filter meets
                span bounds that do not parse.

        Examples:
            Count the records and name each pair of duplicate active spans:

            ```python
            # Example: list-spans-with-duplicates
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                listing = product.records.list_spans_with_duplicates()
                print(len(listing.spans), len(listing.duplicates))
                for older, newer in listing.duplicates:
                    print(older.meta["group"], older.meta["run_id"], newer.meta["run_id"])
            ```
        """
        from firecube.core.controlplane.types import SpanListing

        spans, pairs = self._product.manager.list_spans_with_duplicates(
            product=self._product.label,
            group=group,
            plugin=plugin,
            time_overlaps=time_overlaps,
            include_replaced=include_replaced,
            pattern=pattern,
            before=before,
            after=after,
            chunk_type=chunk_type,
            meta=meta,
            refuse_unparseable=refuse_unparseable,
        )
        return SpanListing(
            spans=_oldest_first(spans, lambda span: span.timestamp),
            duplicates=_oldest_first(pairs, lambda pair: pair[0].timestamp),
        )

    def has_active_spans(self, *, plugin: str | None = None) -> bool:
        """Tell whether the product holds an active span, of `plugin` when it is given.

        Args:
            plugin: Count only spans of this plugin. `None` counts every span.

        Returns:
            `True` when at least one active span matches.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                print(product.records.has_active_spans(plugin="my_plugin"))
            ```
        """
        return self._product.manager.has_active_spans(product=self._product.label, plugin=plugin)

    def slot_coverage(self, group: str | None = None) -> Mapping[str, tuple[tuple[int, int], ...]]:
        """Return, per group, the merged half-open slot ranges that active spans store.

        Args:
            group: Report only this group. `None` reports every group.

        Returns:
            The `(start, end)` ranges by group name; a group without a span is absent.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for name, ranges in product.records.slot_coverage().items():
                    print(name, ranges)
            ```
        """
        return self._product.manager.slot_coverage(product=self._product.label, group=group)

    def held_claims(
        self, *, order: Literal["oldest_first", "listing"] = "oldest_first"
    ) -> tuple[ClaimInfo, ...]:
        """Return every held write claim, stale ones included.

        `order="listing"` keeps the store's own enumeration; the default sorts by acquisition time.

        Args:
            order: `"oldest_first"` sorts by acquisition time; `"listing"` keeps the store's order.

        Returns:
            The held claims.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            LayoutUnknownError: `schema.json` names a layout this version does not know, or does not parse.
            ControlPlaneCorruptionError: A claim file cannot be read or parsed.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for claim in product.records.held_claims():
                    print(claim.domain, claim.owner_id, claim.stale)
            ```

            List the claims that a writer holds on the cube:

            ```python
            # Example: list-held-claims
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for claim in product.records.held_claims():
                    print(claim.domain, claim.owner_id, claim.stale)
            ```

            ```text
            quickstart_plugin:maintenance:exclusive holder False
            ```

            ```python
            # Example: list-killed-claim
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "killed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for claim in product.records.held_claims():
                    print(claim.domain, claim.owner_id, "stale" if claim.stale else "active")
            ```

            ```text
            quickstart_plugin:maintenance:exclusive release-8b855209-519f-4410-adc3-7f2f98c31c7d stale
            ```

            ```python
            # Example: list-blocking-claim
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "blocked.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for claim in product.records.held_claims():
                    print(claim.domain, claim.owner_id, "stale" if claim.stale else "active")
            ```

            ```text
            quickstart_plugin:maintenance:archive_create archive-create-ad0ff0a2-6da3-47dd-8d4b-1c6f0e52ee22 stale
            ```

            ```python
            # Example: verify-claim-cleared
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "blocked.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                print("held claims:", len(product.records.held_claims()))
            ```

            ```text
            held claims: 0
            ```

            List the claim that a killed restore left:

            ```python
            # Example: list-interrupted-claim
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "restored" / "interrupted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for claim in product.records.held_claims():
                    print(claim.domain, claim.owner_id, "stale" if claim.stale else "active")
            ```

            ```text
            quickstart_plugin:maintenance:exclusive archive-restore-dc79d150-30f8-48cf-8691-2dabe7a5850b stale
            ```

            ```python
            # Example: list-held-claims-after-crash
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "crash.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for claim in product.records.held_claims():
                    print(claim.domain, claim.owner_id, "stale" if claim.stale else "active")
            ```

            ```text
            quickstart_plugin:zarr_append:default quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd:default stale
            ```
        """
        claims = self._product.manager.held_claims(product=self._product.label)
        return (
            tuple(claims) if order == "listing" else _oldest_first(claims, lambda c: c.acquired_at)
        )

    def stale_claims(self) -> tuple[ClaimInfo, ...]:
        """Return the write claims whose heartbeat is stale, by acquisition time.

        Returns:
            The stale claims, oldest first.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ControlPlaneCorruptionError: A claim file cannot be read or parsed.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for claim in product.records.stale_claims():
                    print(claim.domain, claim.last_heartbeat_at)
            ```
        """
        claims = self._product.manager.stale_claims(product=self._product.label)
        return _oldest_first(claims, lambda claim: claim.acquired_at)

    def find_claim(self, domain_id: str) -> ClaimInfo | None:
        """Return the claim on `domain_id`, or `None` when nobody holds it.

        Args:
            domain_id: The write-domain identifier, `product:category:name`.

        Returns:
            The claim, or `None` when nobody holds it.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ValueError: `domain_id` does not have the form `product:category:name`.
            ControlPlaneCorruptionError: The claim record cannot be read or parsed.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                claim = product.records.find_claim("MY_PRODUCT:maintenance:exclusive")
                print(claim.owner_id if claim else None)
            ```
        """
        return self._product.manager.find_claim(product=self._product.label, domain_id=domain_id)

    def find_index_record(self) -> ResolvedIndexRecord | None:
        """Return the stored resolved-index record, or `None` when the product has none.

        Returns:
            The record, or `None` when the product has none.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ManifestError: The stored record is not valid.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                record = product.records.find_index_record()
                print(record.identity_hash if record else None)
            ```

            Print the resolved-index record of a product that `firecube zarr preallocate` created:

            ```python
            # Example: show
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                record = product.records.find_index_record()
                print("schema_version:", record.schema_version)
                print("recorded_at:", record.recorded_at)
                print("recorded_by_run_id:", record.recorded_by_run_id)
                print("identity_hash:", record.identity_hash)
                for name, group in sorted(record.index["groups"].items()):
                    print(name, group["kind"], group["size"])
            ```

            ```text
            schema_version: v1
            recorded_at: 2026-12-04T10:49:31.023958Z
            recorded_by_run_id: preallocate:64170de6371c4cd7
            identity_hash: e005a8267701c3fe617b7b3107cd2e6d195bbb0c5f549e22ce656e472742bf2f
            data regular_time 12
            ```

            Print the same record as one JSON document:

            ```python
            # Example: show-json
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "indexed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                record = product.records.find_index_record()
                print(record.to_json_bytes().decode("utf-8"))
            ```

            ```text
            {"identity_hash":"e005a8267701c3fe617b7b3107cd2e6d195bbb0c5f549e22ce656e472742bf2f","index":{"groups":{"data":{"kind":"regular_time","params":{"cadence_s":300,"epoch":"2024-01-01T00:00:00Z","mode":"exact"},"size":12}},"name":"index_spec_single_v1","schema_version":"v1"},"recorded_at":"2026-12-04T10:49:31.023958Z","recorded_by_run_id":"preallocate:64170de6371c4cd7","schema_version":"v1"}
            ```
        """
        return self._product.manager.find_index_record(product=self._product.label)

    def list_releases(self) -> tuple[ReleaseRecord, ...]:
        """Return every release of the product, by creation time.

        Returns:
            The release records, oldest first.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ControlPlaneCorruptionError: A record does not parse or sits under another version's key.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for release in product.records.list_releases():
                    print(release.version, release.kind, release.created_at)
            ```

            List the releases and mark the current one:

            ```python
            # Example: list-releases
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                current = product.records.current_release()
                for release in product.records.list_releases():
                    mark = "*" if current is not None and release.version == current.version else " "
                    print(mark, release.version, release.kind, release.snapshot)
            ```

            ```text
            * 1.0.0 copied 445b1e015e5dcb297574874a6222f2ee862971307af8af2fed55c5c7ed285ba7
            ```

            List two releases:

            ```python
            # Example: list-two-releases
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                current = product.records.current_release()
                for release in product.records.list_releases():
                    mark = "*" if current is not None and release.version == current.version else " "
                    print(mark, release.version, release.kind, release.snapshot)
            ```

            ```text
              1.0.0 copied ed14fad6dde9795abc43d8007cfd0f7ecfcb12e9829bb0213b4660b215d8c132
            * 1.1.0 copied 95dfb455d367bcf65e5a1f121fcca43064d578a9394291ee2e2356221fc7cfa9
            ```

            List a release that is recorded and not current:

            ```python
            # Example: list-unpublished-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                current = product.records.current_release()
                print("Current:", current)
                for release in product.records.list_releases():
                    print(release.version, release.kind)
            ```

            ```text
            Current: None
            1.0.0 copied
            ```
        """
        releases = self._product.manager.list_releases(self._product.label)
        return _oldest_first(map(_public_release, releases), lambda release: release.created_at)

    def read_release(self, version: str) -> ReleaseRecord:
        """Return release `version`.

        Args:
            version: The release name.

        Returns:
            The release record.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ReleaseNotFoundError: The product has no release `version`.
            ControlPlaneCorruptionError: The record does not parse or names another version.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                release = product.records.read_release("2026.1")
                print(release.snapshot, release.artifact, release.note)
            ```

            Read the record of a copied release:

            ```python
            # Example: show-first-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            cube = (root / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                release = product.records.read_release("1.0.0")
                print("Release:", release.version)
                print("Kind:", release.kind)
                print("Artifact:", release.artifact)
                print("Note:", release.note)
                print("Metadata revisions:", len(release.metadata_revisions))
            ```

            ```text
            Release: 1.0.0
            Kind: copied
            Artifact: file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
            Note: first release
            Metadata revisions: 0
            ```

            Read the record of a pinned release:

            ```python
            # Example: show-pinned-release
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
                release = product.records.read_release("3.0.0")
                print("Release:", release.version)
                print("Kind:", release.kind)
                print("Artifact:", release.artifact)
            ```

            ```text
            Release: 3.0.0
            Kind: pinned
            Artifact: None
            ```
        """
        return _public_release(self._product.manager.read_release(self._product.label, version))

    def find_release(self, version: str) -> ReleaseRecord | None:
        """Return release `version`, or `None` when the product has none.

        Args:
            version: The release name.

        Returns:
            The release record, or `None` when the product has none.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ControlPlaneCorruptionError: The record does not parse or names another version.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                if product.records.find_release("2026.1") is None:
                    print("not released yet")
            ```

            Look for the record of a release that a kill stopped:

            ```python
            # Example: find-killed-release
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "killed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                print(product.records.find_release("1.0.0"))
            ```

            ```text
            None
            ```
        """
        found = self._product.manager.find_release(self._product.label, version)
        return None if found is None else _public_release(found)

    def current_release(self) -> ReleaseRecord | None:
        """Return the release that `refs/current.json` names, or `None` when there is none.

        Returns:
            The current release record, or `None` when there is none.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ControlPlaneCorruptionError: The ref does not parse or names a missing record.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                current = product.records.current_release()
                print(current.version if current else None)
            ```
        """
        current = self._product.manager.current_release(self._product.label)
        return None if current is None else _public_release(current)

    def list_snapshots(self) -> tuple[SnapshotRecord, ...]:
        """Return every metadata snapshot record, by capture time.

        Returns:
            The snapshot records, oldest first.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ControlPlaneCorruptionError: A record does not match its id or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for record in product.records.list_snapshots():
                    print(record.snapshot_id, record.trigger, record.consistency)
            ```

            ```python
            # Example: list
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for record in product.records.list_snapshots():
                    print(record.snapshot_id, record.consistency, record.trigger, record.run_id)
            ```

            ```text
            6004d9b1de646f19cc02680960b67104842b57ab52ff1bf2a26d22da6ef641a1 observation cli None
            ```

            ```python
            # Example: list-after-a-change
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for record in product.records.list_snapshots():
                    print(record.snapshot_id, record.consistency, record.trigger, record.run_id)
            ```

            ```text
            b4d1277bee7357809b47f345605a9504d09c0860b8839799678dcef68e1204b3 coherent zarr-metadata-revision-before zarr-metadata-revision-09badd44-eea7-41cb-a55c-c54380c7d028
            d772f7090a0114ce528940f6c4c8deb2e59b29b8bbe662708bb7025f7ae1076a observation cli None
            ```
        """
        records = self._product.manager.list_snapshots(self._product.label)
        return _oldest_first(records, lambda record: record.taken_at)

    def read_snapshot(self, snapshot_id: str) -> Snapshot:
        """Return a snapshot record and its manifest; `latest` names the newest.

        Args:
            snapshot_id: The record id of the snapshot, or `latest`.

        Returns:
            The snapshot record and its manifest of documents.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            ManifestError: The id is malformed or names no snapshot.
            ControlPlaneCorruptionError: A stored file does not match its id or does not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                snapshot = product.records.read_snapshot("latest")
                print(snapshot.record.snapshot_id, len(snapshot.documents))
            ```

            ```python
            # Example: show-latest
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                snapshot = product.records.read_snapshot("latest")
                print(snapshot.record.snapshot_id, snapshot.record.consistency, snapshot.record.parent)
                for entry in snapshot.documents:
                    print(entry.path, entry.kind.value, entry.size)
            ```

            ```text
            d772f7090a0114ce528940f6c4c8deb2e59b29b8bbe662708bb7025f7ae1076a observation b4d1277bee7357809b47f345605a9504d09c0860b8839799678dcef68e1204b3
            default/firecube_timestamp_state/zarr.json v3_array 735
            default/humidity_pct/zarr.json v3_array 768
            default/latitude/zarr.json v3_array 698
            default/longitude/zarr.json v3_array 699
            default/temperature_c/zarr.json v3_array 768
            default/timestamp/zarr.json v3_array 737
            default/zarr.json v3_group 118
            zarr.json v3_group 446
            ```
        """
        return self._product.manager.read_snapshot(self._product.label, snapshot_id)

    def list_applied_metadata_revisions(
        self, *, mark_undone: bool = False
    ) -> tuple[RevisionRun, ...]:
        """Return every recorded Zarr metadata revision run, oldest first.

        With `mark_undone`, replay the completed snapshot restores and mark each completed
        run whose keys a restore rewrote.

        Args:
            mark_undone: Mark each completed run whose keys a snapshot restore rewrote.

        Returns:
            The recorded revision runs, oldest first.

        Raises:
            RuntimeError: The block of `open_product` has ended.
            MigrationRefusedError: A revision run, its journal or a restore record cannot be read.
            RevisionReaderNotBoundError: The product was not opened with
                `firecube.open_product`.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for run in product.records.list_applied_metadata_revisions(mark_undone=True):
                    print(run.step_id, run.version, run.undone)
            ```

            List the ad-hoc revision that [`ProductZarrMetadata.set`][firecube.ProductZarrMetadata.set] recorded:

            ```python
            # Example: list
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_applied_metadata_revisions():
                    print(run.run_id, run.step_id, run.distribution, run.version)
                    print(run.outcome, run.status, run.ad_hoc, run.note)
            ```

            ```text
            zarr-metadata-revision-1000aaf8-6398-4702-99f7-b12199d5dfb2 firecube:ad-hoc-990fc530-9cf8-45ba-9426-93e1ad339993 firecube ad-hoc
            executed complete True add the title
            ```

            Print the keys that a revision changed, with its note:

            ```python
            # Example: changed-keys
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_applied_metadata_revisions():
                    print(run.run_id, run.status)
                    print(run.changed_keys, run.note)
            ```

            ```text
            zarr-metadata-revision-544c150d-e4da-4950-b054-e43b8e8c6848 complete
            (('default/temperature_c', 'valid_range'),) set the valid range
            ```

            List the revision that [`ProductZarrMetadata.apply`][firecube.ProductZarrMetadata.apply] recorded for a registered step:

            ```python
            # Example: list-applied
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_applied_metadata_revisions():
                    print(run.run_id, run.step_id, run.distribution, run.version)
                    print(run.outcome, run.status, run.ad_hoc, run.note)
            ```

            ```text
            zarr-metadata-revision-ad99e2bc-372d-4b63-9b64-5738529aabf8 my_plugin:set-attr my_plugin 0.1.0
            executed complete False None
            ```

            List a revision that a killed run left in the `started` status:

            ```python
            # Example: list-stuck
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                for run in product.records.list_applied_metadata_revisions():
                    print(run.run_id, run.step_id, run.status)
            ```

            ```text
            zarr-metadata-revision-60c7352a-85f1-46a0-96a9-576e55b5e5e7 firecube:ad-hoc-c5a58171-454f-431d-bbdf-4e453bdaef4c started
            ```
        """
        if self._revisions_reader is None:
            raise RevisionReaderNotBoundError
        return self._revisions_reader(mark_undone)
