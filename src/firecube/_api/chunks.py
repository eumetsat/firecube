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

"""The chunk record commands of an open product: deletion, runs, claims and the checkpoint.

`ProductChunks` plans a deletion and executes exactly that plan. A plan is opaque: only
the planning methods make one, and the deletion acts on the copy the plan took. A plan names
the product that made it, and another product refuses it. The confirmation stays with the caller.
"""

from __future__ import annotations

import copy
import weakref
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, fields
from types import MappingProxyType
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit, urlunsplit

from firecube.core.controlplane._run_state import _DAMAGE_TEXT
from firecube.core.controlplane._wal_writer import record_generation
from firecube.core.controlplane.deletion import RECORD_ONLY_TYPES
from firecube.core.controlplane.types import DeletionPlan
from firecube.core.errors import ConfigurationError, Message

if TYPE_CHECKING:
    from datetime import datetime

    from firecube.core.controlplane._wal_writer import Generation
    from firecube.core.controlplane.types import SpanInfo
    from firecube.core.product.identity import ProductIdentity
    from firecube.core.product.open import Product


@dataclass(frozen=True, eq=False, init=False)
class ChunkDeletionPlan:
    """The chunk records one deletion removes, as `ProductChunks.delete_plan` found them.

    Attributes:
        identity: The identity of the product that made the plan.
        chunks: The matched records, each key once, in the order the patterns found them.
            A display: editing a record changes nothing that is deleted.
        total_size: The recorded size of the matched records, in bytes.
        products_affected: The label of the product, or no label when nothing matched.
        records_without_storage: The matched span, run and schema records; storage holds no
            object of theirs.
        bases: Per product label, the ledger head the records were read at, read-only. The
            deletion checks every later entry.

    The plan is opaque, and it has no public constructor. `ProductChunks.delete` accepts only
    a plan that `delete_plan` returned in this process, and refuses a copy of one. The
    deletion acts on a private copy of the records, taken when the plan was made.

    The plan binds each record's generation: its write timestamp, its status and the extent it
    covers. A deletion refuses a plan whose records changed, under its claim, again before
    payload is deleted, and at the record commit. It does not catch a write of a planned key
    between the last check and the change. Nor does it catch a successor with the planned
    timestamp, status and extent.
    """

    identity: ProductIdentity
    chunks: tuple[SpanInfo, ...]
    total_size: int
    products_affected: frozenset[str]
    records_without_storage: int
    bases: Mapping[str, int]
    # What the deletion reads, taken at planning time; never an init parameter.
    _identity: ProductIdentity = field(init=False, repr=False)
    # The storage endpoint the product was read through; see `_store_endpoint`.
    _endpoint: str | None = field(init=False, repr=False)
    # Deep copies of the planned records; the deletion hands these to the manager.
    _records: tuple[SpanInfo, ...] = field(init=False, repr=False)
    # Each planned key and its record's generation: write timestamp, status and extent.
    _generations: tuple[tuple[str, Generation | None], ...] = field(init=False, repr=False)
    # Per product label, the ledger head the records were read at.
    _bases: tuple[tuple[str, int], ...] = field(init=False, repr=False)

    # No docstring, so the reference renders no constructor: `delete_plan` makes every plan.
    def __init__(self, *args: object, **kwargs: object) -> None:
        raise TypeError(
            "ChunkDeletionPlan has no public constructor; make the plan with delete_plan."
        )

    @classmethod
    def _taken(
        cls,
        *,
        identity: ProductIdentity,
        endpoint: str | None,
        chunks: Sequence[SpanInfo],
        bases: Mapping[str, int],
    ) -> ChunkDeletionPlan:
        """Return a plan of `chunks` that holds private copies of what the deletion reads.

        The caller registers the plan; an unregistered plan is refused by the deletion.
        """
        records = tuple(copy.deepcopy(chunk) for chunk in chunks)
        held = tuple(bases.items())
        plan = object.__new__(cls)
        _set_fields(
            plan,
            identity=identity,
            chunks=tuple(chunks),
            total_size=sum(record.size for record in records),
            products_affected=frozenset({identity.product_name}) if records else frozenset(),
            records_without_storage=sum(
                1 for record in records if record.chunk_type in RECORD_ONLY_TYPES
            ),
            bases=MappingProxyType(dict(held)),
            _identity=identity,
            _endpoint=endpoint,
            _records=records,
            _generations=tuple((record.key, record_generation(record)) for record in records),
            _bases=held,
        )
        return plan

    @property
    def count(self) -> int:
        """The number of matched records."""
        return len(self.chunks)

    def to_dict(self) -> dict[str, Any]:
        """Return the plan's public fields as a JSON-ready dict.

        Returns:
            A dict with the keys of the attributes. The identity is a dict of its fields,
            each record a dict of its fields, `products_affected` a sorted list, and `bases`
            a dict with string keys.
        """
        return {
            "identity": _identity_dict(self.identity),
            "chunks": [_record_dict(chunk) for chunk in self.chunks],
            "total_size": self.total_size,
            "products_affected": sorted(self.products_affected),
            "records_without_storage": self.records_without_storage,
            "bases": {str(label): head for label, head in self.bases.items()},
        }


@dataclass(frozen=True)
class ChunkDeletionResult:
    """What `ProductChunks.delete` removed.

    Attributes:
        deleted_chunks: The records removed from the control plane.
        deleted_size_bytes: The recorded size of the removed records, in bytes.
        records_without_storage: The planned span, run and schema records, which have no
            storage object.
        storage_errors: One line per storage object that could not be deleted.
        manifest_errors: One line per record set that could not be updated.
    """

    deleted_chunks: int
    deleted_size_bytes: int
    records_without_storage: int
    storage_errors: tuple[str, ...]
    manifest_errors: tuple[str, ...]


@dataclass(frozen=True, eq=False, init=False)
class SpanDeletionPlan:
    """The span records one span deletion acts on, as `ProductChunks.delete_span_plan` found them.

    Attributes:
        identity: The identity of the product that made the plan.
        spans: The matched span records, newest first. A display: editing a record, its
            metadata or its slot ranges changes nothing that is deleted.

    The plan is opaque, and it has no public constructor. `ProductChunks.delete_span` accepts
    only a plan that `delete_span_plan` returned in this process, and refuses a copy of one.
    The deletion acts on a private copy of the spans, taken when the plan was made.

    The plan binds each record's generation: its write timestamp, its status and the extent it
    covers. A deletion refuses a plan whose records changed, under its claim, again before
    payload is deleted, and at the record commit. It does not catch a write of a planned key
    between the last check and the change. Nor does it catch a successor with the planned
    timestamp, status and extent.
    """

    identity: ProductIdentity
    spans: tuple[SpanInfo, ...]
    # What the deletion reads, taken at planning time; never an init parameter.
    _identity: ProductIdentity = field(init=False, repr=False)
    # The storage endpoint the product was read through; see `_store_endpoint`.
    _endpoint: str | None = field(init=False, repr=False)
    # Deep copies of the planned spans; the deletion hands these to the manager.
    _records: tuple[SpanInfo, ...] = field(init=False, repr=False)
    # Each planned key and its active record's generation (write timestamp, status and
    # extent), or None for a span that was not active.
    _generations: tuple[tuple[str, Generation | None], ...] = field(init=False, repr=False)

    # No docstring, so the reference renders no constructor: `delete_span_plan` makes every plan.
    def __init__(self, *args: object, **kwargs: object) -> None:
        raise TypeError(
            "SpanDeletionPlan has no public constructor; make the plan with delete_span_plan."
        )

    @classmethod
    def _taken(
        cls, *, identity: ProductIdentity, endpoint: str | None, spans: Sequence[SpanInfo]
    ) -> SpanDeletionPlan:
        """Return a plan of `spans` that holds private copies of what the deletion reads.

        The caller registers the plan; an unregistered plan is refused by the deletion.
        """
        records = tuple(copy.deepcopy(span) for span in spans)
        plan = object.__new__(cls)
        _set_fields(
            plan,
            identity=identity,
            spans=tuple(spans),
            _identity=identity,
            _endpoint=endpoint,
            _records=records,
            _generations=tuple(
                (record.key, record_generation(record) if record.is_active else None)
                for record in records
            ),
        )
        return plan

    @property
    def count(self) -> int:
        """The number of matched span records."""
        return len(self.spans)

    def to_dict(self) -> dict[str, Any]:
        """Return the plan's public fields as a JSON-ready dict.

        Returns:
            A dict with the keys `identity` and `spans`. The identity is a dict of its
            fields and each span a dict of its fields.
        """
        return {
            "identity": _identity_dict(self.identity),
            "spans": [_record_dict(span) for span in self.spans],
        }


@dataclass(frozen=True)
class SpanDeletionResult:
    """What `ProductChunks.delete_span` deleted, or would delete in a dry run.

    Attributes:
        deleted_keys: The chunk keys deleted from storage.
        deleted_spans: The spans whose chunks were deleted.
        region_filled_spans: The spans filled in place with the fill value.
        dry_run: Whether the call was a dry run, which deletes nothing.
        errors: One line per failure; a span with an error records nothing.
        warnings: One line per skipped span or other notice.
        collateral_spans: The keys of other spans that lost slots of the deleted chunks.
    """

    deleted_keys: int
    deleted_spans: int
    region_filled_spans: int
    dry_run: bool
    errors: tuple[str, ...]
    warnings: tuple[str, ...]
    collateral_spans: tuple[str, ...]


@dataclass(frozen=True)
class RunAbandonResult:
    """What `ProductChunkRuns.abandon` recorded and released.

    Attributes:
        run_id: The run.
        status: The status the run records after the call; with `dry_run`, the status it records now.
        abandoned: `False` when the run was terminal already and kept its status, and always
            `False` when `dry_run` is `True`, because nothing was abandoned.
        released_claims: The claim domains deleted, sorted; empty when `dry_run` is `True`.
        skipped_claims: The claim domains left because their owner is ambiguous or changed,
            sorted; empty when `dry_run` is `True`.
        dry_run: `True` when the call only previewed the abandon and wrote nothing.
        damage: The reason the run's record is damaged, or `None`; set only when `dry_run` is `True`.
        event_segments: The event segments the run holds; set only when `dry_run` is `True`.
        confirmation_required: `True` when the run is damaged and holds event segments, so its
            spans leave the records and the abandon needs `yes_i_really_mean_it`; set only when
            `dry_run` is `True`.
    """

    run_id: str
    status: str
    abandoned: bool
    released_claims: tuple[str, ...]
    skipped_claims: tuple[str, ...]
    dry_run: bool = False
    damage: str | None = None
    event_segments: int = 0
    confirmation_required: bool = False


@dataclass(frozen=True)
class StaleRunSweep:
    """What `ProductChunkRuns.abandon_stale` abandoned, skipped and released.

    Attributes:
        previewed: The runs that were stale when the sweep listed them.
        abandoned: The runs the sweep abandoned; empty in a dry run.
        skipped_fresh: The runs that a heartbeat, a fresh exclusive claim or a live attempt keeps.
        skipped_already_terminal: The runs that were terminal or gone before the abandon.
        skipped_damaged: The runs whose record is damaged; abandon each by its id.
        released_claims: The claim domains deleted, sorted; in a dry run, those it would delete.
        skipped_claims: The claim domains left, sorted; in a dry run, those it would leave.
    """

    previewed: tuple[str, ...]
    abandoned: tuple[str, ...]
    skipped_fresh: tuple[str, ...]
    skipped_already_terminal: tuple[str, ...]
    skipped_damaged: tuple[str, ...]
    released_claims: tuple[str, ...]
    skipped_claims: tuple[str, ...]


@dataclass(frozen=True)
class ClaimClearResult:
    """What `ProductChunkClaims.clear` did with one claim.

    Attributes:
        domain: The write-domain identifier of the claim.
        cleared: `False` when no claim was held on the domain.
    """

    domain: str
    cleared: bool


@dataclass(frozen=True)
class StaleClaimSweep:
    """What `ProductChunkClaims.clear_stale` cleared and skipped.

    Attributes:
        previewed: The claim domains that were stale when the sweep listed them.
        cleared: The claim domains cleared; empty in a dry run.
        skipped_fresh: The claim domains renewed or retaken since the listing.
        skipped_missing: The claim domains gone since the listing.
    """

    previewed: tuple[str, ...]
    cleared: tuple[str, ...]
    skipped_fresh: tuple[str, ...]
    skipped_missing: tuple[str, ...]


@dataclass(frozen=True)
class CheckpointResult:
    """The checkpoint `ProductChunkCompact.rebuild` wrote, or the plan of a dry run.

    Attributes:
        product: The product label.
        checkpoint: The ledger number of the checkpoint; 0 when the ledger holds no entry, and
            0 when `dry_run` is `True`, because a dry run reads no checkpoint.
        head: The ledger head; a dry run reads it from the ledger listing.
        written: Whether the call wrote the checkpoint; an unchanged one is not rewritten.
            `False` when `dry_run` is `True`.
        manifest: The URI of the checkpoint manifest, or `None` for checkpoint 0.
        repaired: The block keys rewritten because they were damaged or missing; empty when
            `dry_run` is `True`.
        dry_run: `True` when the call only previewed the rebuild and wrote nothing.
    """

    product: str
    checkpoint: int
    head: int
    written: bool
    manifest: str | None
    repaired: tuple[str, ...]
    dry_run: bool = False


@dataclass(frozen=True)
class CheckpointStatus:
    """The checkpoint the hint names, as `ProductChunkCompact.status` read it.

    Every field but `exists` is `None` when the product has no checkpoint.

    Attributes:
        exists: Whether the product has a checkpoint.
        checkpoint: The ledger number of the checkpoint.
        head: The ledger head.
        tail: The number of ledger entries after the checkpoint.
        manifest: The URI of the checkpoint manifest.
        blocks: The number of blocks the manifest names.
        active_spans: The number of active spans the checkpoint holds.
        written_at: When the checkpoint was written, in ISO 8601 UTC.
        age_seconds: The age of the checkpoint, in seconds.
        age_human: The age of the checkpoint, for a reader.
    """

    exists: bool
    checkpoint: int | None = None
    head: int | None = None
    tail: int | None = None
    manifest: str | None = None
    blocks: int | None = None
    active_spans: int | None = None
    written_at: str | None = None
    age_seconds: float | None = None
    age_human: str | None = None


# Every plan that `delete_plan` or `delete_span_plan` returned and that is still alive. A
# deletion refuses any other plan. The references are weak, so the set keeps no plan alive.
_ISSUED_PLANS: weakref.WeakSet[ChunkDeletionPlan | SpanDeletionPlan] = weakref.WeakSet()


def _identity_dict(identity: ProductIdentity) -> dict[str, Any]:
    """Return the public fields of an identity, with its URIs as strings."""
    return {
        "product_name": identity.product_name,
        "product_uri": identity.product_uri.to_str(),
        "control_root_uri": identity.control_root_uri.to_str(),
        "format": identity.format,
    }


def _record_dict(record: SpanInfo) -> dict[str, Any]:
    """Return the public fields of a record, copied so the dict shares nothing with it."""
    return {f.name: copy.deepcopy(getattr(record, f.name)) for f in fields(record)}


def _set_fields(plan: ChunkDeletionPlan | SpanDeletionPlan, **values: object) -> None:
    """Fill the fields of a plan that `object.__new__` made; the plan is frozen."""
    for name, value in values.items():
        object.__setattr__(plan, name, value)


def _refuse_unissued_plan(plan: object, kind: type, method: str) -> None:
    """Refuse a plan that `method` did not return in this process, before reading any field.

    A plan of the other kind is refused too: both kinds hold planned records.

    Raises:
        ConfigurationError: `plan` is not a `kind` that the planning method returned.
    """
    if not isinstance(plan, kind) or plan not in _ISSUED_PLANS:
        raise ConfigurationError(f"The plan was not made by {method}; make the plan again.")


def _require_reason(reason: str) -> None:
    """Refuse an empty or blank abandon reason.

    Raises:
        ConfigurationError: `reason` holds no character but whitespace.
    """
    if not reason.strip():
        raise ConfigurationError("The reason of an abandon must not be empty.")


def _store_endpoint(product: Product) -> str | None:
    """Return the endpoint URL a remote product is read through, without user info.

    A local store has none: neither driver sends an endpoint for it. Credentials, region
    and the driver choice are not part of it.
    """
    if not product.identity.product_uri.is_remote():
        return None
    endpoint = product.session.binding.driver.endpoint_url
    if endpoint is None:
        return None
    parts = urlsplit(endpoint)
    host = parts.hostname or ""
    host = f"[{host}]" if ":" in host else host
    netloc = f"{host}:{parts.port}" if parts.port is not None else host
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))


def _refuse_foreign_plan(
    product: Product, identity: ProductIdentity, endpoint: str | None, method: str
) -> None:
    """Refuse a plan that another product made, or that the same URI made at another endpoint.

    Raises:
        ConfigurationError: `identity` or `endpoint` is not that of `product`.
    """
    if identity != product.identity:
        raise ConfigurationError(
            f"The plan was made by the product {identity.product_name!r} at "
            f"{identity.product_uri.to_str()}, not by {product.label!r} at "
            f"{product.identity.product_uri.to_str()}. Make the plan with this product's "
            f"{method}."
        )
    own = _store_endpoint(product)
    if endpoint != own:
        raise ConfigurationError(
            f"The plan was made by the product {identity.product_name!r} at "
            f"{identity.product_uri.to_str()} through the endpoint {endpoint or 'default'}, "
            f"not through {own or 'default'}. Make the plan with this product's {method}."
        )


class ProductChunks:
    """The chunk record commands of one open product.

    Reach it as `product.chunks`; do not construct it yourself. A deletion is two calls:
    the plan, then its execution. Existing records are read through `product.records`.
    After the block of `open_product` ends, every member raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    @property
    def runs(self) -> ProductChunkRuns:
        """The run record commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="stale after a crash", dry_run=True)
            ```
        """
        self._product._require_open()
        return ProductChunkRuns(self._product)

    @property
    def claims(self) -> ProductChunkClaims:
        """The write claim commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                sweep = product.chunks.claims.clear_stale(dry_run=True)
            ```
        """
        self._product._require_open()
        return ProductChunkClaims(self._product)

    @property
    def compact(self) -> ProductChunkCompact:
        """The checkpoint commands of the product.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                print(product.chunks.compact.status().exists)
            ```
        """
        self._product._require_open()
        return ProductChunkCompact(self._product)

    def delete_plan(
        self,
        *,
        pattern: Sequence[str] = (),
        before: datetime | None = None,
        after: datetime | None = None,
        time_overlaps: tuple[str, str] | None = None,
        chunk_type: str | None = None,
        meta: Mapping[str, Any] | None = None,
        include_metadata: bool = False,
    ) -> ChunkDeletionPlan:
        """Find the chunk records that every filter admits; write nothing.

        Args:
            pattern: Glob patterns over the record keys; a key that any pattern matches is
                planned once. Empty matches every key.
            before: Keep only records written before this time.
            after: Keep only records written after this time.
            time_overlaps: Keep only spans whose data time overlaps `(start, end)`, ISO 8601.
            chunk_type: Keep only records of this type, such as `chunk` or `meta`.
            meta: Keep only records whose metadata holds each of these values.
            include_metadata: Plan metadata records such as `zarr.json` too.

        Returns:
            The opaque plan; its `count` is 0 when nothing matches.

        Raises:
            TypeError: `pattern` is a single string, not a sequence of patterns.
            UnparseableSpanBoundsError: `time_overlaps` meets a span whose bounds do not parse.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                plan = product.chunks.delete_plan(pattern=["F024/FWI/*"], chunk_type="chunk")
                print(plan.count, plan.total_size)
            ```

            List the records that a deletion would act on, and count the ones that name no storage object. The call writes nothing:

            ```python
            # Example: preview
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "scratch.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                plan = product.chunks.delete_plan()
                print(plan.count, plan.records_without_storage)
            ```

            ```text
            1 1
            ```
        """
        self._product._require_open()
        if isinstance(pattern, str):
            raise TypeError("pattern takes a sequence of glob patterns, not one string")
        product = self._product
        manager = product.manager
        wanted = dict(meta) if meta is not None else None
        chunks: list[SpanInfo] = []
        seen: set[str] = set()
        # The earliest head any pattern's query read: every later entry is checked at commit.
        bases: dict[str, int] = {}
        for one in tuple(pattern) or (None,):
            found = manager.create_deletion_plan(
                pattern=one,
                product=product.label,
                before=before,
                after=after,
                chunk_type=chunk_type,
                include_metadata=include_metadata,
                meta=wanted,
                time_overlaps=time_overlaps,
                refuse_unparseable=time_overlaps is not None,
            )
            for name, head in found.bases.items():
                bases[name] = min(head, bases.get(name, head))
            for chunk in found.chunks:
                if chunk.key not in seen:
                    seen.add(chunk.key)
                    chunks.append(chunk)
        plan = ChunkDeletionPlan._taken(
            identity=product.identity,
            endpoint=_store_endpoint(product),
            chunks=chunks,
            bases=bases,
        )
        _ISSUED_PLANS.add(plan)
        return plan

    def delete(
        self,
        plan: ChunkDeletionPlan,
        *,
        manifest_only: bool = False,
        storage_only: bool = False,
    ) -> ChunkDeletionResult:
        """Delete exactly the records of `plan` and their storage objects, under a maintenance claim.

        The call plans nothing again. It acts on the copy of the records the plan took, never
        on `plan.chunks`. It checks the planned records under its claim, again
        before storage objects are deleted, and at the record commit. A record changed before
        storage deletion refuses the call and keeps the planned storage objects and records.
        The bookkeeping of the run can still change: a record found changed by the second check
        is refused after the started record of the run is written, and a failed record follows.
        A writer that publishes a planned key just after the last check can still lose its
        storage objects; the call can then raise `StalePlanAfterDeletionError`. With
        `storage_only`, the record commit and its check are skipped, so no such error is raised.

        Args:
            plan: A plan that `delete_plan` returned in this process, on any handle of this store.
            manifest_only: Remove the records only; keep the storage objects.
            storage_only: Delete the storage objects only; keep the records.

        Returns:
            The removed records and the errors met.

        Raises:
            ConfigurationError: `delete_plan` did not return `plan`, another product or storage
                endpoint made it, or both `manifest_only` and `storage_only` are set.
            StalePlanError: A planned record changed before storage deletion; the planned
                storage objects and records stay. Make the plan again.
            StalePlanAfterDeletionError: The record commit found a planned record changed after
                storage deletion was attempted; the error names the attempted keys and leaves
                the records as they are. `storage_only` never raises it.
            ManifestError: A claim, an unfinished run or exclusive maintenance blocks the deletion.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                plan = product.chunks.delete_plan(pattern=["F024/FWI/*"], chunk_type="chunk")
                if plan.count:
                    result = product.chunks.delete(plan, manifest_only=True)
                    print(result.deleted_chunks, result.manifest_errors)
            ```

            Delete every record of the product. The call plans the deletion, then deletes exactly the planned records:

            ```python
            # Example: run
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "scratch.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                plan = product.chunks.delete_plan()
                result = product.chunks.delete(plan)
                print(result.deleted_chunks, result.records_without_storage)
            ```

            ```text
            1 1
            ```
        """
        self._product._require_open()
        product = self._product
        _refuse_unissued_plan(plan, ChunkDeletionPlan, "delete_plan")
        _refuse_foreign_plan(product, plan._identity, plan._endpoint, "delete_plan")
        if manifest_only and storage_only:
            raise ConfigurationError("Set at most one of manifest_only and storage_only.")
        # Only the private copies taken at planning time; the plan's display is never read.
        records = plan._records
        outcome = product.manager.execute_deletion(
            DeletionPlan(
                chunks=list(records),
                total_size=sum(record.size for record in records),
                products_affected={plan._identity.product_name} if records else set(),
                manifest_files={record.manifest_path for record in records},
                bases=dict(plan._bases),
            ),
            delete_storage=not manifest_only,
            delete_manifest=not storage_only,
            # The filesystem bound to the product deletes its objects; no [storage] base is used.
            storage_config=None,
            dry_run=False,
            generations=dict(plan._generations),
        )
        return ChunkDeletionResult(
            deleted_chunks=int(outcome.get("deleted_chunks", 0)),
            deleted_size_bytes=int(outcome.get("deleted_size_bytes", 0)),
            records_without_storage=int(outcome.get("records_without_storage", 0)),
            storage_errors=tuple(outcome.get("storage_errors") or ()),
            manifest_errors=tuple(outcome.get("manifest_errors") or ()),
        )

    def delete_span_plan(
        self,
        *,
        run_id: str | None = None,
        batch_id: str | None = None,
        group: str | None = None,
        meta: Mapping[str, Any] | None = None,
        include_replaced: bool = False,
    ) -> SpanDeletionPlan:
        """Find the span records that every filter admits; write nothing.

        Args:
            run_id: Keep only spans that this run recorded.
            batch_id: Keep only spans of this batch.
            group: Keep only spans of this group.
            meta: Keep only spans whose metadata holds each of these values. `run_id`,
                `batch_id` and `group` override the same keys.
            include_replaced: Keep spans already marked replaced too, to retry a partial deletion.

        Returns:
            The opaque plan; its `count` is 0 when nothing matches.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                plan = product.chunks.delete_span_plan(run_id="RUN_ID", group="F024/FWI")
                print(plan.count)
            ```
        """
        self._product._require_open()
        product = self._product
        filters = {"run_id": run_id, "batch_id": batch_id, "group": group}
        wanted = {**(meta or {}), **{k: v for k, v in filters.items() if v is not None}}
        spans = product.manager.list_spans(
            product=product.label,
            chunk_type="span",
            meta=wanted or None,
            include_replaced=include_replaced,
        )
        plan = SpanDeletionPlan._taken(
            identity=product.identity, endpoint=_store_endpoint(product), spans=spans
        )
        _ISSUED_PLANS.add(plan)
        return plan

    def delete_span(
        self,
        plan: SpanDeletionPlan,
        *,
        time_dim: str | None = None,
        force: bool = False,
        yes_i_really_mean_it: bool = False,
        dry_run: bool = False,
    ) -> SpanDeletionResult:
        """Delete the stored chunks of exactly the spans of `plan`, under a maintenance claim.

        The call plans nothing again. It acts on the copy of the spans the plan took, never on
        `plan.spans`. It checks the planned spans under its claim, again on
        the view it acts on just before payload is deleted, and at the record commit. A span
        changed before payload is deleted refuses the call and keeps the planned payload and
        span records. The bookkeeping of the run can still change: a span found changed by the
        second check is refused after the started record of the run is written, and a failed
        record follows. A writer that publishes a planned key just after the last check can
        still lose payload; the call can then raise `StalePlanAfterDeletionError`. A dry run
        still takes the maintenance claim, and changes no record, chunk or state array.

        Args:
            plan: A plan that `delete_span_plan` returned in this process, on any handle of
                this store.
            time_dim: The time dimension name, for spans that record none in a cube
                without a timestamp-state array.
            force: Delete spans that are not chunk-aligned too.
            yes_i_really_mean_it: Allow a forced deletion of chunks that other active
                spans share.
            dry_run: Count what the call would delete, and delete nothing.

        Returns:
            What was deleted, or would be in a dry run, with the errors and warnings met.

        Raises:
            ConfigurationError: `delete_span_plan` did not return `plan`, or another product
                or storage endpoint made it, or the product is Parquet: its spans name no files yet.
            StalePlanError: A planned span changed before payload is deleted; the planned
                payload and span records stay. Make the plan again.
            StalePlanAfterDeletionError: The record commit found a planned span changed after
                its payload was deleted; the error names the spans and leaves the records as
                they are.
            ManifestError: A claim, an unfinished run or exclusive maintenance blocks the deletion.
            ValueError: `time_dim` contradicts the time dimension a span records or its
                state array names; nothing is deleted.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                plan = product.chunks.delete_span_plan(run_id="RUN_ID")
                result = product.chunks.delete_span(plan, dry_run=True)
                print(result.deleted_keys, result.deleted_spans, result.errors)
            ```

            Count what the deletion of the data of one batch would do. A dry run changes no record, no chunk and no state array:

            ```python
            # Example: preview
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "scratch.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                plan = product.chunks.delete_span_plan(batch_id="quickstart_plugin_batch_0000")
                result = product.chunks.delete_span(plan, dry_run=True)
                print(result.region_filled_spans, result.deleted_keys)
            ```

            ```text
            1 0
            ```

            Delete the data of the batch. The call fills the time steps of the span with NaN and marks them deleted:

            ```python
            # Example: run
            import pathlib

            import firecube

            cube = (pathlib.Path.cwd() / "out" / "scratch.zarr").as_uri()
            with firecube.open_product(cube, format="zarr") as product:
                plan = product.chunks.delete_span_plan(batch_id="quickstart_plugin_batch_0000")
                result = product.chunks.delete_span(plan)
                print(result.region_filled_spans, result.deleted_keys)
            ```

            ```text
            1 0
            ```
        """
        self._product._require_open()
        product = self._product
        if product.identity.format == "parquet":
            raise ConfigurationError(
                Message(
                    "A span of the Parquet product {product!r} does not yet name its files, "
                    "so delete_span cannot delete them; nothing was deleted.",
                    product=product.label,
                )
            )
        _refuse_unissued_plan(plan, SpanDeletionPlan, "delete_span_plan")
        _refuse_foreign_plan(product, plan._identity, plan._endpoint, "delete_span_plan")
        outcome = product.manager.delete_spans(
            # Only the private copies taken at planning time; the plan's display is never read.
            list(plan._records),
            dry_run=dry_run,
            force=force,
            yes_i_really_mean_it=yes_i_really_mean_it,
            # A dry run that updated the state array would write the store.
            update_manifest=not dry_run,
            update_state=not dry_run,
            time_dim_name=time_dim,
            generations=dict(plan._generations),
        )
        return SpanDeletionResult(
            deleted_keys=int(outcome.get("deleted_keys", 0)),
            deleted_spans=int(outcome.get("deleted_spans", 0)),
            region_filled_spans=int(outcome.get("region_filled_spans", 0)),
            dry_run=dry_run,
            errors=tuple(outcome.get("errors") or ()),
            warnings=tuple(outcome.get("warnings") or ()),
            collateral_spans=tuple(outcome.get("collateral_spans") or ()),
        )


class ProductChunkRuns:
    """The run record commands of one open product.

    Reach it as `product.chunks.runs`; do not construct it yourself. Runs are read
    through `product.records`. After the block of `open_product` ends, every method
    raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    def abandon(
        self,
        run_id: str,
        *,
        reason: str,
        yes_i_really_mean_it: bool = False,
        dry_run: bool = False,
    ) -> RunAbandonResult:
        """Record a run abandoned and release the write claims it alone owns; data stays.

        A terminal run keeps its status and still has its claims released. The run's spans
        leave the records.

        Args:
            run_id: The run to abandon.
            reason: Why the run is abandoned; recorded with the abandon. It must not be blank.
            yes_i_really_mean_it: Allow the abandon of a damaged run that has event segments.
            dry_run: Read the run and write nothing. The real run checks claims and the damaged-run
                confirmation; the dry run reports the plan only.

        Returns:
            The run's status and the claims released and left. With `dry_run`, the result
            carries the damage reason, the event-segment count and `confirmation_required`.

        Raises:
            ConfigurationError: `reason` is empty or blank, or the run is damaged, has event
                segments and neither `yes_i_really_mean_it` nor `dry_run` is set; nothing is written.
            ManifestError: The run is not recorded, or the claims cannot be listed after
                the abandon is recorded; abandon it again to release them.
            RunAlreadyTerminalError: The run's attempt completed before the abandon.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.chunks.runs.abandon("RUN_ID", reason="the node was lost")
                print(result.status, result.released_claims)
            ```

            ```python
            # Example: abandon-stuck-run
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "stuck.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                run = product.records.list_runs(status="started")[0]
                result = product.chunks.runs.abandon(run.run_id, reason="process is gone")
                print(result.run_id, result.status)
                for domain in result.released_claims:
                    print("released", domain)
            ```

            ```text
            quickstart_plugin-host-808bdac37c824e96954a9aa6f7dd5931 abandoned
            released quickstart_plugin:zarr_append:default
            ```

            ```python
            # Example: abandon-damaged-run
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "damaged.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                run = product.records.list_runs(status="damaged")[0]
                result = product.chunks.runs.abandon(
                    run.run_id, reason="damaged record", yes_i_really_mean_it=True
                )
                print(result.run_id, result.status)
            ```

            ```text
            quickstart_plugin-host-6eb99aed1267420696af7e6a2c67f5df abandoned
            ```

            ```python
            # Example: preview-stuck-abandon
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "stuck.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                run = product.records.list_runs(status="started")[0]
                result = product.chunks.runs.abandon(run.run_id, reason="process is gone", dry_run=True)
                print(result.run_id, result.status)
                print("dry run:", result.dry_run, "abandoned:", result.abandoned)
            ```

            ```text
            quickstart_plugin-host-819ea1c52e164a158319baa2f18c4340 started
            dry run: True abandoned: False
            ```

            ```python
            # Example: preview-damaged-abandon
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "damaged.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                run = product.records.list_runs(status="damaged")[0]
                result = product.chunks.runs.abandon(run.run_id, reason="damaged record", dry_run=True)
                print(result.run_id, result.status)
                print("damage:", result.damage)
                print("event segments:", result.event_segments)
                print("confirmation required:", result.confirmation_required)
            ```

            ```text
            quickstart_plugin-host-fd0915bd0e20439aa1fa0a044ef3ff44 damaged
            damage: unreadable_run_meta
            event segments: 1
            confirmation required: True
            ```
        """
        self._product._require_open()
        product = self._product
        _require_reason(reason)
        if dry_run or not yes_i_really_mean_it:
            run = product.manager.read_run(product=product.label, run_id=run_id)
            # A ledger store reads a run with a damaged run.json as terminal, and keeps the reason.
            damaged = bool(run.is_damaged or run.error in _DAMAGE_TEXT)
            if dry_run:
                return RunAbandonResult(
                    run_id=run_id,
                    status=run.status,
                    abandoned=False,
                    released_claims=(),
                    skipped_claims=(),
                    dry_run=True,
                    damage=run.error if damaged else None,
                    event_segments=run.parts,
                    confirmation_required=damaged and bool(run.parts),
                )
            if damaged and run.parts:
                raise ConfigurationError(
                    f"Run '{run_id}' is damaged ({run.error}). It has {run.parts} event "
                    "segment(s). Abandoning it makes its spans leave the records. "
                    "Set yes_i_really_mean_it to abandon it."
                )
        outcome = product.manager.abandon_run(product=product.label, run_id=run_id, reason=reason)
        return RunAbandonResult(
            run_id=run_id,
            status=str(outcome.get("status")),
            abandoned=bool(outcome.get("abandoned")),
            released_claims=tuple(outcome.get("released_claims") or ()),
            skipped_claims=tuple(outcome.get("skipped_claims") or ()),
        )

    def abandon_stale(self, *, reason: str, dry_run: bool = False) -> StaleRunSweep:
        """Abandon every stale unfinished run, each re-read before its abandon.

        A damaged run is skipped, never abandoned on the ground of age. A stale claim
        whose owner is one terminal run alone is released.

        Args:
            reason: Why the runs are abandoned; recorded with each abandon. It must not be blank.
            dry_run: Report what the sweep would abandon and release, and write nothing.

        Returns:
            The runs abandoned and skipped, and the claims released and left.

        Raises:
            ConfigurationError: `reason` is empty or blank; nothing is written.
            ControlPlaneCorruptionError: Storage cannot read a run.
            ManifestError: The claims cannot be listed; nothing is abandoned.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="stale after a crash", dry_run=True)
                print(sweep.previewed, sweep.skipped_fresh)
            ```

            Preview the sweep of a metadata revision that a killed run left started:

            ```python
            # Example: preview-metadata-sweep
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="killed zarr metadata set", dry_run=True)
                print(sweep.previewed)
                print(sweep.released_claims)
            ```

            ```text
            ('zarr-metadata-revision-60c7352a-85f1-46a0-96a9-576e55b5e5e7',)
            ('quickstart_plugin:maintenance:exclusive',)
            ```

            Run the sweep:

            ```python
            # Example: run-metadata-sweep
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "cube.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="killed zarr metadata set")
                print(sweep.abandoned)
                print(sweep.released_claims)
            ```

            ```text
            ('zarr-metadata-revision-2711a886-1582-4837-be0d-9629274196d2',)
            ('quickstart_plugin:maintenance:exclusive',)
            ```

            ```python
            # Example: preview-crash-sweep
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "crash.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="cluster-crash", dry_run=True)
                for run_id in sweep.previewed:
                    print("would abandon", run_id)
                for domain in sweep.released_claims:
                    print("would release", domain)
                for domain in sweep.skipped_claims:
                    print("would leave", domain)
            ```

            ```text
            would abandon quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd
            would release quickstart_plugin:zarr_append:default
            ```

            ```python
            # Example: run-crash-sweep
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "crash.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="cluster-crash")
                for run_id in sweep.abandoned:
                    print("abandoned", run_id)
                for domain in sweep.released_claims:
                    print("released", domain)
                for domain in sweep.skipped_claims:
                    print("left", domain)
            ```

            ```text
            abandoned quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd
            released quickstart_plugin:zarr_append:default
            ```

            ```python
            # Example: preview-killed-sweep
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "killed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="killed release create", dry_run=True)
                for run_id in sweep.previewed:
                    print("would abandon", run_id)
                for domain in sweep.released_claims:
                    print("would release", domain)
            ```

            ```text
            would abandon release-8b855209-519f-4410-adc3-7f2f98c31c7d
            would release quickstart_plugin:maintenance:exclusive
            ```

            ```python
            # Example: run-killed-sweep
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "killed.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="killed release create")
                for run_id in sweep.abandoned:
                    print("abandoned", run_id)
                for domain in sweep.released_claims:
                    print("released", domain)
            ```

            ```text
            abandoned release-8b855209-519f-4410-adc3-7f2f98c31c7d
            released quickstart_plugin:maintenance:exclusive
            ```

            ```python
            # Example: sweep-abandoned-marker
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "stuck.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="interrupted ingest")
                for run_id in sweep.skipped_already_terminal:
                    print("removed marker of", run_id)
            ```

            ```text
            removed marker of quickstart_plugin-host-808bdac37c824e96954a9aa6f7dd5931
            ```

            ```python
            # Example: sweep-damaged-marker
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "damaged.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="damaged record")
                for run_id in sweep.skipped_already_terminal:
                    print("removed marker of", run_id)
            ```

            ```text
            removed marker of quickstart_plugin-host-6eb99aed1267420696af7e6a2c67f5df
            ```

            ```python
            # Example: preview-marker-sweep
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "stuck.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="interrupted ingest", dry_run=True)
                for run_id in sweep.previewed:
                    print("would remove marker of", run_id)
            ```

            ```text
            would remove marker of quickstart_plugin-host-808bdac37c824e96954a9aa6f7dd5931
            ```

            ```python
            # Example: preview-damaged-marker-sweep
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "damaged.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="damaged record", dry_run=True)
                for run_id in sweep.previewed:
                    print("would remove marker of", run_id)
            ```

            ```text
            would remove marker of quickstart_plugin-host-6eb99aed1267420696af7e6a2c67f5df
            ```

            Preview the sweep of the run that a killed restore left:

            ```python
            # Example: preview-interrupted-sweep
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "restored" / "interrupted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="killed archive restore", dry_run=True)
                for run_id in sweep.previewed:
                    print("would abandon", run_id)
                for domain in sweep.released_claims:
                    print("would release", domain)
            ```

            ```text
            would abandon archive-restore-dc79d150-30f8-48cf-8691-2dabe7a5850b
            would release quickstart_plugin:maintenance:exclusive
            ```

            Abandon the stale run that a killed restore left:

            ```python
            # Example: run-interrupted-sweep
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "restored" / "interrupted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.runs.abandon_stale(reason="killed archive restore")
                for run_id in sweep.abandoned:
                    print("abandoned", run_id)
                for domain in sweep.released_claims:
                    print("released", domain)
            ```

            ```text
            abandoned archive-restore-dc79d150-30f8-48cf-8691-2dabe7a5850b
            released quickstart_plugin:maintenance:exclusive
            ```
        """
        self._product._require_open()
        product = self._product
        _require_reason(reason)
        found = product.manager.abandon_stale_runs(
            product=product.label, reason=reason, dry_run=dry_run
        )
        return StaleRunSweep(
            previewed=tuple(found.previewed),
            abandoned=tuple(found.abandoned),
            skipped_fresh=tuple(found.skipped_fresh),
            skipped_already_terminal=tuple(found.skipped_already_terminal),
            skipped_damaged=tuple(found.skipped_damaged),
            released_claims=tuple(found.released_claims),
            skipped_claims=tuple(found.skipped_claims),
        )


class ProductChunkClaims:
    """The write claim commands of one open product.

    Reach it as `product.chunks.claims`; do not construct it yourself. Claims are read
    through `product.records`. After the block of `open_product` ends, every method
    raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    def clear(self, domain: str, *, force: bool = False) -> ClaimClearResult:
        """Release the claim on `domain`; a fresh claim needs `force`.

        Args:
            domain: The full write-domain identifier.
            force: Release the claim even while its heartbeat is fresh.

        Returns:
            Whether a claim was released.

        Raises:
            ClaimConflictError: The claim is fresh and `force` is not set, or another writer
                changed it during the release.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                for claim in product.records.stale_claims():
                    print(claim.domain, product.chunks.claims.clear(claim.domain).cleared)
            ```

            ```python
            # Example: clear-blocking-claim
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "blocked.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.chunks.claims.clear("quickstart_plugin:maintenance:archive_create")
                print(result.domain, result.cleared)
            ```

            ```text
            quickstart_plugin:maintenance:archive_create True
            ```
        """
        self._product._require_open()
        product = self._product
        cleared = product.manager.clear_claim(product=product.label, domain_id=domain, force=force)
        return ClaimClearResult(domain=domain, cleared=bool(cleared))

    def clear_stale(self, *, dry_run: bool = False) -> StaleClaimSweep:
        """Release every stale claim that is still stale and unchanged when re-read.

        Args:
            dry_run: List the stale claims, and release nothing.

        Returns:
            The claims listed, released and skipped.

        Raises:
            ProductLabelMismatchError: The store records another label.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                sweep = product.chunks.claims.clear_stale(dry_run=True)
                print(sweep.previewed, sweep.skipped_fresh)
            ```

            Release the stale claims of the source and of the output after a killed rechunk:

            ```python
            # Example: clear-stale-after-rechunk-kill
            import pathlib

            import firecube

            out = pathlib.Path.cwd() / "out"
            for name in ("quickstart_plugin_out.zarr", "series.zarr"):
                with firecube.open_product((out / name).as_uri(), format="zarr") as product:
                    sweep = product.chunks.claims.clear_stale()
                    print(name, "cleared", len(sweep.cleared), "claims")
            ```

            ```text
            quickstart_plugin_out.zarr cleared 1 claims
            series.zarr cleared 1 claims
            ```

            Release the stale claim after a killed upgrade:

            ```python
            # Example: clear-stale-after-upgrade-kill
            import pathlib

            import firecube

            legacy = (pathlib.Path.cwd() / "out" / "legacy.zarr").as_uri()
            with firecube.open_product(legacy, format="zarr") as product:
                sweep = product.chunks.claims.clear_stale()
                print("cleared", len(sweep.cleared), "claims")
            ```

            ```text
            cleared 1 claims
            ```

            ```python
            # Example: preview-claim-sweep
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "blocked.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                sweep = product.chunks.claims.clear_stale(dry_run=True)
                for domain in sweep.previewed:
                    print("would clear", domain)
                print("skipped fresh:", len(sweep.skipped_fresh))
            ```

            ```text
            would clear quickstart_plugin:maintenance:archive_create
            skipped fresh: 0
            ```
        """
        self._product._require_open()
        product = self._product
        found = product.manager.clear_stale_claims(product=product.label, dry_run=dry_run)
        return StaleClaimSweep(
            previewed=tuple(found.previewed),
            cleared=tuple(found.cleared),
            skipped_fresh=tuple(found.skipped_fresh),
            skipped_missing=tuple(found.skipped_missing),
        )


class ProductChunkCompact:
    """The checkpoint commands of one open product.

    Reach it as `product.chunks.compact`; do not construct it yourself. After the block
    of `open_product` ends, every method raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    def rebuild(self, *, dry_run: bool = False) -> CheckpointResult:
        """Write the checkpoint at the ledger head, rebuilding a damaged or missing block.

        Args:
            dry_run: Read the ledger head from its listing and write nothing. The real run checks
                claims and unfinished runs; the dry run reports the plan only.

        Returns:
            The checkpoint, the head and the repaired blocks. With `dry_run`, `dry_run` is set,
            `written` is `False` and `checkpoint` is 0.

        Raises:
            ProductLabelMismatchError: The store records another label; nothing is written.
            LayoutUnknownError: The store names a layout this version does not write.
            ManifestError: Claims or unfinished runs exist; nothing is written.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                result = product.chunks.compact.rebuild()
                print(result.checkpoint, result.head, result.written)
            ```

            ```python
            # Example: rebuild-damaged-checkpoint
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "checkpoint.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.chunks.compact.rebuild()
                print(result.checkpoint, result.head, result.written, len(result.repaired))
            ```

            ```text
            1 1 True 1
            ```

            ```python
            # Example: upgrade-old-layout
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "old.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.chunks.compact.rebuild()
                print(result.checkpoint, result.head, result.written, len(result.repaired))
            ```

            ```text
            2 2 False 0
            ```

            ```python
            # Example: preview-damaged-rebuild
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "checkpoint.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.chunks.compact.rebuild(dry_run=True)
                print("dry run:", result.dry_run, "head:", result.head, "written:", result.written)
            ```

            ```text
            dry run: True head: 1 written: False
            ```

            ```python
            # Example: rebuild-interrupted-upgrade
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "interrupted.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                result = product.chunks.compact.rebuild()
                print(result.checkpoint, result.head, result.written)
            ```

            ```text
            3 3 False
            ```
        """
        self._product._require_open()
        product = self._product
        if dry_run:
            return CheckpointResult(
                product=product.label,
                checkpoint=0,
                head=product.manager.ledger_head(product.label),
                written=False,
                manifest=None,
                repaired=(),
                dry_run=True,
            )
        found = product.manager.write_checkpoint(product.label)
        return CheckpointResult(
            product=str(found["product"]),
            checkpoint=int(found["checkpoint"]),
            head=int(found["head"]),
            written=bool(found["written"]),
            manifest=found["manifest"],
            repaired=tuple(found["repaired"]),
        )

    def status(self) -> CheckpointStatus:
        """Read the checkpoint the hint names, and its tail and age; write nothing.

        Returns:
            The checkpoint; `exists` is `False` when the product has none.

        Raises:
            ManifestError: The hint or the manifest it names is damaged.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                status = product.chunks.compact.status()
                print(status.exists, status.tail, status.age_human)
            ```

            Read the checkpoint of the cube after [`ProductChunkCompact.rebuild`][firecube.ProductChunkCompact.rebuild]. The values are `exists`, `checkpoint`, `head` and `tail`:

            ```python
            # Example: show-status
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                status = product.chunks.compact.status()
                print(status.exists, status.checkpoint, status.head, status.tail)
            ```

            ```text
            True 2 2 0
            ```

            Print every field of the checkpoint status as JSON:

            ```python
            # Example: show-status-json
            import dataclasses
            import json
            import pathlib

            import firecube

            target = (pathlib.Path.cwd() / "out" / "quickstart_plugin_out.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                status = product.chunks.compact.status()
                print(json.dumps(dataclasses.asdict(status), indent=2))
            ```

            ```text
            {
              "exists": true,
              "checkpoint": 2,
              "head": 2,
              "tail": 0,
              "manifest": "file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000002.json",
              "blocks": 4,
              "active_spans": 2,
              "written_at": "2026-12-04T11:12:33.632380+00:00",
              "age_seconds": 1.690011739730835,
              "age_human": "2s"
            }
            ```

            ```python
            # Example: status-damaged-checkpoint
            import pathlib

            import firecube
            from firecube.errors import ManifestError

            root = pathlib.Path.cwd()
            target = (root / "out" / "checkpoint.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                try:
                    product.chunks.compact.status()
                except ManifestError as error:
                    print(error)
            ```

            ```text
            The checkpoint hint file:///tmp/firecube-docs/out/checkpoint.zarr/.firecube/checkpoint/_hint.json is damaged: b'{\\n'. Rebuild the checkpoint.
            ```

            ```python
            # Example: status-rebuilt-checkpoint
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "checkpoint.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                status = product.chunks.compact.status()
                print(status.exists, status.checkpoint, status.head, status.tail)
            ```

            ```text
            True 1 1 0
            ```

            ```python
            # Example: status-upgraded-store
            import pathlib

            import firecube

            root = pathlib.Path.cwd()
            target = (root / "out" / "old.zarr").as_uri()
            with firecube.open_product(target, format="zarr") as product:
                status = product.chunks.compact.status()
                print(status.exists, status.checkpoint, status.head, status.tail)
            ```

            ```text
            True 2 2 0
            ```
        """
        self._product._require_open()
        product = self._product
        found = product.manager.compact_status(product.label)
        if not found.get("exists"):
            return CheckpointStatus(exists=False)
        return CheckpointStatus(
            exists=True,
            checkpoint=found["checkpoint"],
            head=found["head"],
            tail=found["tail"],
            manifest=found["manifest"],
            blocks=found["blocks"],
            active_spans=found["active_spans"],
            written_at=found["written_at"],
            age_seconds=found["age_seconds"],
            age_human=found["age_human"],
        )
