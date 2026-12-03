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

        `order="listing"` keeps the store's own enumeration; the default sorts by start time.

        Args:
            status: Keep only runs of this status, such as `"complete"`. `None` keeps every run.
            order: `"oldest_first"` sorts by start time; `"listing"` keeps the store's order.

        Returns:
            The matching runs.

        Raises:
            RuntimeError: The block of `open_product` has ended.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for run in product.records.list_runs(status="complete"):
                    print(run.run_id, run.started_at)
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
            UnparseableSpanBoundsError: `refuse_unparseable` is set and a time filter meets
                span bounds that do not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                spans = product.records.list_spans(group="F024/FWI", time_overlaps=("2025-01-01", "2025-02-01"))
                print(len(spans))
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

    def has_active_spans(self, *, plugin: str | None = None) -> bool:
        """Tell whether the product holds an active span, of `plugin` when it is given.

        Args:
            plugin: Count only spans of this plugin. `None` counts every span.

        Returns:
            `True` when at least one active span matches.

        Raises:
            RuntimeError: The block of `open_product` has ended.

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
            ControlPlaneCorruptionError: A claim file cannot be read or parsed.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for claim in product.records.held_claims():
                    print(claim.domain, claim.owner_id, claim.stale)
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
        """
        if self._revisions_reader is None:
            raise RevisionReaderNotBoundError
        return self._revisions_reader(mark_undone)
