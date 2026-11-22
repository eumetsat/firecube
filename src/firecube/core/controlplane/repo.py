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

"""WAL-backed repository for the `.firecube/` control-plane root."""

from __future__ import annotations

import json
import logging
import os
import re
import time
import uuid
from collections.abc import Callable, Generator, Iterable
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from firecube.core.controlplane._active import unfinished_runs, upgrade_store
from firecube.core.controlplane._compact import (
    read_latest_pointer,
)
from firecube.core.controlplane._helpers import (
    describe_control_plane,
)
from firecube.core.controlplane._helpers import (
    open_controlplane_fs_cached as _open_controlplane_fs_cached,
)
from firecube.core.controlplane._paths import run_dir_for
from firecube.core.controlplane._projection import ManifestProjection
from firecube.core.controlplane._run_state import (
    RUN_ENTRY_NOT_A_DIRECTORY,
    UNREADABLE_RUN_SEGMENT,
    RunState,
    classify_entry,
    describe_damage,
)
from firecube.core.controlplane._wal_reader import RunReadError, WalReader
from firecube.core.controlplane._wal_writer import ManifestWalWriter
from firecube.core.controlplane.claims import FilesystemClaimService
from firecube.core.controlplane.events import ConsolidatedTimeCoord, RunEventWriter
from firecube.core.controlplane.metrics import (
    record_wal_corruption,
    record_wal_snapshot_rebuild,
)
from firecube.core.controlplane.repo_utils import (
    deserialize_slot_group as _deserialize_slot_group,  # noqa: F401
)
from firecube.core.controlplane.repo_utils import (
    deserialize_slot_range as _deserialize_slot_range,  # noqa: F401
)
from firecube.core.controlplane.types import (
    CLAIMS_DIRNAME,
    COMPACT_DIRNAME,
    CONTROL_DIRNAME,
    DEFAULT_RUN_STALE_THRESHOLD_S,
    EVENT_CONSOLIDATED_TIME_COORD,
    LATEST_POINTER,
    RUNS_DIRNAME,
    SCHEMA_VERSION,
    TIME_COORD_CONSOLIDATION_RUN_ID,
    ChunkInfo,
    ClaimInfo,
    IndexEnsuredEvent,
    RunInfo,
    SpanCoverage,
    WriteDomain,
)
from firecube.core.errors import (
    ControlPlaneCorruptionError,
    ManifestError,
    Message,
    Operation,
    Placeholder,
)
from firecube.core.filesystem import StorageFilesystem, StorageFilesystemFull
from firecube.core.storage.binding import StorageBinding
from firecube.core.storage.session import _literal_delete
from firecube.core.storage.uri import StorageUri
from firecube.core.uris import is_remote_target

log = logging.getLogger(__name__)


class UnparseableSpanBoundsError(ManifestError):
    """A time-range filter met spans whose recorded bounds cannot be compared.

    Such spans (for example a ``360_day`` span ending on Feb 30) cannot be
    placed relative to a Gregorian time window, so the query refuses them
    instead of silently leaving them out of the result.

    Attributes:
        spans: One `(span key, time_min, time_max)` entry per refused span, with the
            bounds as recorded.
    """

    def __init__(self, spans: Iterable[tuple[str, str, str]]) -> None:
        """Build the error and its sentence from the refused spans.

        Args:
            spans: `(span key, time_min, time_max)` for each refused span.
        """
        self.spans = tuple(spans)
        rendered = "; ".join(
            f"{key} (time_min={time_min!r}, time_max={time_max!r})"
            for key, time_min, time_max in self.spans
        )
        super().__init__(
            f"Cannot apply a time-range filter: {len(self.spans)} span(s) have recorded bounds "
            f"that do not parse as dates in the proleptic Gregorian calendar: {rendered}. "
            "Nothing was filtered or deleted."
        )


@dataclass(slots=True)
class _RunEntriesCache:
    entries_by_product: dict[str, list[dict[str, Any]]] = field(default_factory=dict)


def _owner_candidates(owner_id: str) -> list[str]:
    """Return each non-empty prefix of `owner_id` ending just before a `:`, then the id itself."""
    prefixes = [owner_id[:index] for index, char in enumerate(owner_id) if char == ":"]
    return [candidate for candidate in (*prefixes, owner_id) if candidate]


def _remove_tree_literally(
    fs: StorageFilesystemFull, root: StorageUri, delete: Callable[[StorageUri], None]
) -> None:
    """Remove every object below `root` by its literal key, then, on local storage, `root`.

    The listing takes `root` literally and only keys below it are deleted. A local
    directory left empty is removed bottom up, `root` last.
    """
    prefix = f"{root.path.rstrip('/')}/"
    for item in fs.find(root, hidden=True):
        if item.path.startswith(prefix):
            delete(item)
    if root.protocol == "file":
        for directory, _dirs, _files in os.walk(root.path, topdown=False):
            Path(directory).rmdir()


def abandon_needs_confirmation(run: RunInfo) -> bool:
    """Tell whether abandoning `run` needs the confirmation flag: it is damaged and has segments."""
    return run.is_damaged and run.parts > 0


def abandon_hint(product_uri: str, run_id: str, *, confirm: bool) -> Message:
    """Return the line that names the abandon of one run; `confirm` adds the confirmation flag.

    The CLI never prints a confirmation option of an `Operation`, so the template carries it.
    """
    abandon = Operation(
        "abandon_run", target=product_uri, run_id=run_id, reason=Placeholder('"<reason>"')
    )
    if not confirm:
        return Message(
            "\nTo give up run {run_id}, abandon it:\n  {abandon}", run_id=run_id, abandon=abandon
        )
    return Message(
        "\nTo give up run {run_id}, abandon it. Its spans then leave the projection, so the "
        "command carries the confirmation:\n  {abandon} --yes-i-really-mean-it",
        run_id=run_id,
        abandon=abandon,
    )


@dataclass(frozen=True, slots=True)
class ClaimOwner:
    """Recorded runs among the candidate run ids of one claim owner id.

    Attributes:
        owner_id: The claim's owner id.
        runs: Every candidate recorded as a run of the product, shortest id first.
    """

    owner_id: str
    runs: tuple[RunInfo, ...]

    @property
    def run(self) -> RunInfo | None:
        """Return the owner run when exactly one candidate is recorded, else None."""
        return self.runs[0] if len(self.runs) == 1 else None

    @property
    def ambiguous(self) -> bool:
        """Return True when two or more candidates are recorded runs."""
        return len(self.runs) > 1


class _ControlRootResolver:
    """Derive product and `.firecube/` control-plane paths from the configured output base."""

    def __init__(
        self,
        repo: ManifestRepository,
        base_uri: StorageUri,
        fs: StorageFilesystem,
    ) -> None:
        self._repo = repo
        self.base_uri = base_uri
        self._fs = fs

    def product_root(self, product: str) -> tuple[StorageUri, StorageUri]:
        """Return (filesystem_uri, canonical_uri) for a product root directory."""
        product = str(product or "").strip("/")
        if not product:
            raise ManifestError("product must be non-empty")
        from firecube.core.product import ensure_product_uri

        if product == self._repo.binding.identity.product_name:
            product_uri = self._repo.binding.identity.product_uri
        else:
            product_uri = StorageUri.parse(ensure_product_uri(self.base_uri.to_str(), product))
        _fs, product_fs_uri = self._repo._get_fs(product_uri)
        return product_fs_uri, product_uri

    def __call__(self, product: str) -> tuple[StorageUri, StorageUri]:
        product_fs_uri, product_uri = self.product_root(product)
        return product_fs_uri.join(CONTROL_DIRNAME), product_uri.join(CONTROL_DIRNAME)


class ManifestRepository:
    def __init__(
        self,
        binding: StorageBinding,
        workspace: Path,
        *,
        filesystem: StorageFilesystem | None = None,
        run_stale_threshold_s: int = DEFAULT_RUN_STALE_THRESHOLD_S,
    ):
        self.binding = binding
        self.workspace = workspace
        self._base_uri: StorageUri = binding.identity.product_uri.parent()
        self.storage_config = self._storage_config_from_binding(binding)
        self.workspace = workspace
        self.run_stale_threshold_s = int(run_stale_threshold_s)
        self._filesystem = filesystem
        self._fs_cache: dict[tuple, StorageFilesystem] = {}
        self._run_entries_cache: _RunEntriesCache | None = None
        self.log = logging.getLogger(f"{__name__}.ManifestRepository")
        self._writers: dict[tuple[str, str], RunEventWriter] = {}
        # Products whose store mark this repository has seen or written (see `_active`).
        self._marked_products: set[str] = set()
        self._resolver: _ControlRootResolver | None = None
        self._fs: Any | None = None
        self.claims: FilesystemClaimService | None = None
        self._wal_reader: WalReader | None = None
        self._binding_key: str | None = self._binding_key_for(binding)
        self._wal_writer = ManifestWalWriter(self)
        self._projection = ManifestProjection(self)

    @property
    def base_uri(self) -> str:
        return self._base_uri.to_str()

    @contextmanager
    def run_entries_cache_scope(self) -> Generator[None, None, None]:
        prev = self._run_entries_cache
        self._run_entries_cache = _RunEntriesCache()
        try:
            yield
        finally:
            self._run_entries_cache = prev

    def record_run_started(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        size: int,
        meta: dict[str, Any],
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> None:
        self._wal_writer.record_run_started(
            product=product,
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            size=size,
            meta=meta,
            slot_range=slot_range,
            slot_group=slot_group,
        )

    def record_run_terminal(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        size: int,
        meta: dict[str, Any],
        status: str,
        error: str | None = None,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> None:
        self._wal_writer.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            size=size,
            meta=meta,
            status=status,
            error=error,
            slot_range=slot_range,
            slot_group=slot_group,
        )

    def record_run_started_with_replacement(
        self, *, product: str, run_id: str, replaces: list[str]
    ) -> None:
        self._wal_writer.record_run_started_with_replacement(
            product=product, run_id=run_id, replaces=replaces
        )

    def record_maintenance_started(
        self, *, product: str, run_id: str, op: str, scope_meta: dict[str, Any] | None = None
    ) -> None:
        self._wal_writer.record_maintenance_started(
            product=product, run_id=run_id, op=op, scope_meta=scope_meta
        )

    def record_maintenance_completed(
        self, *, product: str, run_id: str, op: str, scope_meta: dict[str, Any] | None = None
    ) -> None:
        self._wal_writer.record_maintenance_completed(
            product=product, run_id=run_id, op=op, scope_meta=scope_meta
        )

    def record_maintenance_failed(
        self,
        *,
        product: str,
        run_id: str,
        op: str,
        scope_meta: dict[str, Any] | None = None,
        error: str,
    ) -> None:
        self._wal_writer.record_maintenance_failed(
            product=product, run_id=run_id, op=op, scope_meta=scope_meta, error=error
        )

    def record_replacement_committed(
        self, *, product: str, run_id: str, replacing_run_id: str, replaced_span_keys: list[str]
    ) -> None:
        self._wal_writer.record_replacement_committed(
            product=product,
            run_id=run_id,
            replacing_run_id=replacing_run_id,
            replaced_span_keys=replaced_span_keys,
        )

    def record_span_event(
        self,
        *,
        product: str,
        run_id: str,
        batch_id: str,
        group: str,
        status: str,
        reason: str | None = None,
        coverage: SpanCoverage | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        self._wal_writer.record_span_event(
            product=product,
            run_id=run_id,
            batch_id=batch_id,
            group=group,
            status=status,
            reason=reason,
            coverage=coverage,
            meta=meta,
        )

    def record_schema_verification_event(
        self,
        *,
        product: str,
        run_id: str,
        group: str,
        plugin: str,
        schema_hash: str,
        verified_at: str,
        expected_time_count: int,
        meta: dict[str, Any] | None = None,
    ) -> None:
        self._wal_writer.record_schema_verification_event(
            product=product,
            run_id=run_id,
            group=group,
            plugin=plugin,
            schema_hash=schema_hash,
            verified_at=verified_at,
            expected_time_count=expected_time_count,
            meta=meta,
        )

    def record_index_ensured_event(self, event: IndexEnsuredEvent) -> None:
        self._wal_writer.record_index_ensured_event(event)

    def record_time_coord_consolidation(self, event: ConsolidatedTimeCoord) -> None:
        self._wal_writer.record_time_coord_consolidation(
            product=self.binding.identity.product_name,
            event=event,
        )

    def list_time_coord_consolidations(self, *, product: str) -> list[ConsolidatedTimeCoord]:
        self._ensure_bound()
        assert self._wal_reader is not None and self._resolver is not None
        run_dir, run_uri = run_dir_for(self._resolver, product, TIME_COORD_CONSOLIDATION_RUN_ID)
        run_entry = self._wal_reader.read_run_entry(
            product=product,
            run_dir=run_dir,
            run_uri=run_uri,
            run_id=TIME_COORD_CONSOLIDATION_RUN_ID,
        )
        if run_entry is None:
            return []
        events: list[ConsolidatedTimeCoord] = []
        for raw_event in self._read_run_events(product, run_entry):
            if raw_event.get("event_type") != EVENT_CONSOLIDATED_TIME_COORD:
                continue
            try:
                events.append(ConsolidatedTimeCoord.from_dict(raw_event.get("record", {})))
            except ValueError:
                self.log.warning(
                    "Skipping malformed consolidated time coord event for run %s: %s",
                    raw_event.get("run_id", "<unknown>"),
                    repr(raw_event)[:200],
                )
        return events

    def record_slot_index_model_event(
        self,
        *,
        product: str,
        run_id: str,
        event_type: str,
        identity_hash: str,
        model_name: str,
        group: str | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        self._wal_writer.record_slot_index_model_event(
            product=product,
            run_id=run_id,
            event_type=event_type,
            identity_hash=identity_hash,
            model_name=model_name,
            group=group,
            meta=meta,
        )

    def discover_manifests(self) -> list[str]:
        return self._projection.discover_manifests()

    def parse_manifest(self, manifest_uri: str) -> Generator[ChunkInfo, None, None]:
        yield from self._projection.parse_manifest(manifest_uri)

    def list_runs(
        self, *, product: str, status: str | None = None, non_terminal: bool = False
    ) -> list[RunInfo]:
        return self._projection.list_runs(product=product, status=status, non_terminal=non_terminal)

    def list_stale_runs(self, *, product: str) -> list[RunInfo]:
        return [run for run in self.unfinished_runs_strict(product=product) if run.stale]

    def scan_runs(self, *, product: str) -> tuple[list[RunInfo], list[tuple[str, str]]]:
        """Read every run of the product from fresh listings, bypassing the run-entry cache.

        A failed runs/ listing raises. Returns the readable runs and `(run_id, error)` for
        each run that cannot be read. See `WalReader.scan_run_entries`.
        """
        self._ensure_bound()
        assert self._wal_reader is not None
        entries, unreadable, _pending = self._wal_reader.scan_run_entries(product)
        return [self._run_info_from_entry(product, entry) for entry in entries], unreadable

    def list_run_ids(self, *, product: str) -> set[str]:
        """Return the names under `runs/` from one fresh listing, reading no run record.

        An absent `runs/` lists as no ids. Any other listing error raises. A name may hold
        no run yet, so a returned id does not prove a recorded run.
        """
        self._ensure_bound()
        assert self._resolver is not None
        control_path, _control_uri = self._resolver(product)
        runs_dir = control_path.join(RUNS_DIRNAME)
        try:
            listed = cast(Any, self._fs).ls(runs_dir, detail=False, refresh=True)
        except FileNotFoundError:
            return set()
        prefix = f"{runs_dir.path.rstrip('/')}/"
        run_ids: set[str] = set()
        for item in listed:
            path = self._entry_to_uri(item, runs_dir).path.rstrip("/")
            run_ids.add(path[len(prefix) :] if path.startswith(prefix) else path.lstrip("/"))
        return run_ids

    def unfinished_runs(
        self, *, product: str, upgrade: bool = False
    ) -> tuple[list[RunInfo], list[tuple[str, str]]]:
        """Answer "is any run unfinished or damaged?" from the markers, else the full scan.

        Returns the started and damaged runs, and `(run_id, error)` for each run storage
        could not read. With `upgrade`, an unmarked store is marked on the way (see `_active`).
        A writer passes `upgrade=True`; a dry run or a read-only command passes False. A full
        scan that cannot list `runs/` raises the driver's error.
        """
        self._ensure_bound()
        assert self._wal_reader is not None and self._resolver is not None
        reader, resolver = self._wal_reader, self._resolver
        control_path, _control_uri = resolver(product)

        def read_run(run_id: str) -> dict[str, Any] | None:
            try:
                run_dir, run_uri = run_dir_for(resolver, product, run_id)
            except ValueError as exc:
                raise RunReadError(f"marker names no run id: {exc}") from exc
            return reader.read_fresh_run_entry(
                product=product, run_dir=run_dir, run_uri=run_uri, run_id=run_id
            )

        answer = unfinished_runs(
            cast(StorageFilesystemFull, self._fs),
            control_path,
            read_run=read_run,
            scan=lambda: reader.scan_run_entries(product),
            upgrade=upgrade,
        )
        if answer.marked:
            self._marked_products.add(product)
        runs = [self._run_info_from_entry(product, entry) for entry in answer.entries]
        return runs, answer.unreadable

    def unfinished_runs_strict(self, *, product: str, upgrade: bool = False) -> list[RunInfo]:
        """Return the started and damaged runs; a run storage cannot read raises.

        Raises:
            ControlPlaneCorruptionError: One or more runs could not be read, so the answer
                cannot say that nothing is unfinished.
        """
        runs, unreadable = self.unfinished_runs(product=product, upgrade=upgrade)
        if unreadable:
            listed = ", ".join(f"{run_id} ({error})" for run_id, error in unreadable)
            raise ControlPlaneCorruptionError(f"runs of product {product} cannot be read: {listed}")
        return runs

    def ensure_store_marked(self, product: str) -> None:
        """Upgrade an unmarked store before a run starts: one full scan, its markers, the mark.

        This repository checks the mark once. A failed check or scan raises, so no run starts.
        """
        if product in self._marked_products:
            return
        self._ensure_bound()
        assert self._wal_reader is not None and self._resolver is not None
        reader = self._wal_reader
        control_path, _control_uri = self._resolver(product)
        answer = upgrade_store(
            cast(StorageFilesystemFull, self._fs),
            control_path,
            scan=lambda: reader.scan_run_entries(product),
        )
        if answer is None or not answer.unreadable:
            self._marked_products.add(product)

    def abandon_run(
        self,
        *,
        product: str,
        run_id: str,
        reason: str,
        meta: dict[str, Any] | None = None,
        refuse_damaged: bool = True,
    ) -> dict[str, Any]:
        """Abandon a started run; refuse a damaged one unless `refuse_damaged` is False.

        A refused damaged run keeps its bytes and returns status `damaged`, `abandoned` False.
        """
        return self._wal_writer.abandon_run(
            product=product, run_id=run_id, reason=reason, meta=meta, refuse_damaged=refuse_damaged
        )

    def abandon_unwritable_run(
        self, *, product: str, run_id: str, reason: str, meta: dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        """Abandon a damaged run whose entry cannot hold a `run.json`; return None for any other run.

        Such an entry is a file under `runs/`, or a run directory whose `run.json` is a
        directory. It removes that file or directory, then records the run abandoned.

        Returns:
            The outcome `abandon_run` returns, or None when the run's entry can hold a record.

        Raises:
            ManifestError: The run is not recorded for the product.
            ControlPlaneCorruptionError: Storage cannot read the run.
        """
        entry = self._get_run_entry(product=product, run_id=run_id)
        record = classify_entry(entry)
        if not record.is_damaged:
            return None
        assert self._resolver is not None
        fs = cast(StorageFilesystemFull, self._fs)
        run_dir, _run_uri = run_dir_for(self._resolver, product, run_id)
        meta_uri = run_dir.join("run.json")
        # The protocol's `rm` expands glob characters, which a run id may hold.
        delete = _literal_delete(fs, operation="abandon")
        if record.reason == RUN_ENTRY_NOT_A_DIRECTORY:
            delete(run_dir)
        elif fs.isdir(meta_uri):
            _remove_tree_literally(fs, meta_uri, delete)
        else:
            return None
        self._wal_writer.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=self.get_product_root_uri(product),
            output_format="control",
            size=0,
            meta={"operation": "abandon_run", "reason": reason, **(meta or {})},
            status=RunState.ABANDONED.value,
            error=reason,
            refuse_ended=False,
        )
        return {
            "product": product,
            "run_id": run_id,
            "status": RunState.ABANDONED.value,
            "abandoned": True,
        }

    def list_chunks(
        self,
        pattern: str | None = None,
        product: str | None = None,
        before: datetime | None = None,
        after: datetime | None = None,
        chunk_type: str | None = None,
        status: str | None = None,
        include_replaced: bool = False,
        meta: dict[str, Any] | None = None,
        time_min_after: str | None = None,
        time_max_before: str | None = None,
        time_overlaps: tuple[str, str] | None = None,
        filter_fn: Callable[[ChunkInfo], bool] | None = None,
        refuse_unparseable: bool = False,
    ) -> list[ChunkInfo]:
        return self._projection.list_chunks(
            pattern=pattern,
            product=product,
            before=before,
            after=after,
            chunk_type=chunk_type,
            status=status,
            include_replaced=include_replaced,
            meta=meta,
            time_min_after=time_min_after,
            time_max_before=time_max_before,
            time_overlaps=time_overlaps,
            filter_fn=filter_fn,
            refuse_unparseable=refuse_unparseable,
        )

    def mark_chunks_replaced(
        self,
        chunk_keys: list[str],
        product: str,
        replacement_timestamp: float,
        *,
        meta_updates_by_key: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        return self._wal_writer.mark_chunks_replaced(
            chunk_keys,
            product,
            replacement_timestamp,
            meta_updates_by_key=meta_updates_by_key,
        )

    def remove_from_manifest(
        self, manifest_uri: str, chunks_to_remove: list[ChunkInfo]
    ) -> tuple[int, int]:
        return self._wal_writer.remove_from_manifest(chunks_to_remove)

    def acquire_claim(self, *, product: str, domain: WriteDomain, owner_id: str):
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.acquire(product=product, domain=domain, owner_id=owner_id)

    def list_claims(self, *, product: str | None = None) -> list[ClaimInfo]:
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.list_claims(product=product)

    def list_stale_claims(self, *, product: str) -> list[ClaimInfo]:
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.list_stale_claims(product=product)

    def clear_claim(self, *, product: str, domain_id: str, force: bool = False) -> bool:
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.clear_claim(product=product, domain_id=domain_id, force=force)

    def list_product_claims(self, *, product: str) -> list[ClaimInfo]:
        """List one product's claims from a fresh listing; raise when the listing fails.

        See `FilesystemClaimService.list_product_claims`.
        """
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.list_product_claims(product=product)

    def read_claim_by_domain(self, *, product: str, domain: str) -> ClaimInfo | None:
        """Read one claim by its domain id with one GET, or return None when it is absent.

        Raises ControlPlaneCorruptionError on a claim file that cannot be read or parsed.
        """
        if self.claims is None:
            self._ensure_bound()
        assert self.claims is not None
        return self.claims.read_claim_by_domain(product=product, domain=domain)

    def resolve_claim_owner(self, *, product: str, owner_id: str) -> ClaimOwner:
        """Return the recorded runs among the candidate run ids of a claim owner id.

        The candidates are the owner id and each of its prefixes ending just before a `:`.
        Reads one run entry per candidate, never a product-wide run listing. A candidate that
        is not a valid run id is not a run. Read errors propagate.
        """
        self._ensure_bound()
        assert self._resolver is not None
        assert self._wal_reader is not None
        runs: list[RunInfo] = []
        for candidate in _owner_candidates(owner_id):
            try:
                run_dir, run_uri = run_dir_for(self._resolver, product, candidate)
            except ValueError:
                continue
            entry = self._wal_reader.read_run_entry(
                product=product, run_dir=run_dir, run_uri=run_uri, run_id=candidate
            )
            if entry is not None:
                runs.append(self._run_info_from_entry(product, {**entry, "run_id": candidate}))
        return ClaimOwner(owner_id=owner_id, runs=tuple(runs))

    def rebuild_compact(self, product: str) -> dict[str, Any]:
        """Project every completed run into a new compact-cache generation under compact/.

        Writes the records, their meta file and compact/LATEST.json, and returns the
        generation summary; refuses while claims or non-terminal runs exist.
        """
        _rebuild_t0 = time.time()
        self._ensure_product_control_root(product)
        self._assert_compaction_allowed(product)
        if self._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        if self._fs is None:
            raise ManifestError("Repository not bound — call bind() first")
        control_path, control_uri = self._resolver(product)
        try:
            self._fs.makedirs(control_path.join(COMPACT_DIRNAME), exist_ok=True)
        except Exception:
            self.log.debug("makedirs failed for %s (non-fatal)", control_path.join(COMPACT_DIRNAME))

        is_remote = is_remote_target(control_uri.to_str())
        lock_path = control_path.join(COMPACT_DIRNAME, "compact.lock")
        lock_token = uuid.uuid4().hex
        lock_acquired = False
        if is_remote:
            self.log.debug(
                "rebuild_compact for %s: skipping local lock (remote target — orchestration handles exclusion)",
                product,
            )
        if not is_remote:
            try:
                lock_bytes = json.dumps({"token": lock_token, "created_at": time.time()}).encode(
                    "utf-8"
                )
                self._fs.atomic_writer.write_atomic(lock_path, lock_bytes)
                lock_acquired = True
            except FileExistsError:
                return {"product": product, "skipped": True, "locked": True}

        judged = [(classify_entry(run), run) for run in self._projected_run_entries(product)]
        completed_runs = [run for record, run in judged if record.is_complete]
        records = self._project_records_from_runs(completed_runs)
        completed_before = max(
            (record.completed_at or 0.0 for record, _run in judged if record.is_complete),
            default=0.0,
        )
        generation = str(time.time_ns())
        compact_path = control_path.join(COMPACT_DIRNAME, f"compact-{generation}.jsonl")
        compact_meta_path = control_path.join(COMPACT_DIRNAME, f"compact-{generation}.meta.json")
        latest_path = control_path.join(COMPACT_DIRNAME, LATEST_POINTER)

        try:
            payload = "\n".join(
                json.dumps(record, separators=(",", ":"))
                for record in sorted(records.values(), key=lambda item: item.get("key", ""))
            )
            if payload:
                payload += "\n"
            with self._fs.open(compact_path, "w") as handle:
                handle.write(payload)
            meta = {
                "schema_version": SCHEMA_VERSION,
                "generation": generation,
                "completed_before": completed_before,
                "created_at": time.time(),
                "records": len(records),
                "product": product,
            }
            with self._fs.open(compact_meta_path, "w") as handle:
                json.dump(meta, handle, separators=(",", ":"))
            with self._fs.open(latest_path, "w") as handle:
                json.dump(
                    {
                        "schema_version": SCHEMA_VERSION,
                        "generation": generation,
                        "snapshot_path": (
                            compact_path.path
                            if compact_path.protocol == "file"
                            else compact_path.to_str()
                        ),
                        "snapshot_meta_path": (
                            compact_meta_path.path
                            if compact_meta_path.protocol == "file"
                            else compact_meta_path.to_str()
                        ),
                        "completed_before": completed_before,
                        "product": product,
                    },
                    handle,
                    separators=(",", ":"),
                )
            record_wal_snapshot_rebuild(time.time() - _rebuild_t0)
            self.log.debug("rebuild_compact for %s: %.2fs", product, time.time() - _rebuild_t0)
            compact_uri = control_uri.join(COMPACT_DIRNAME, f"compact-{generation}.jsonl").to_str()
            return {
                "product": product,
                "generation": generation,
                "records": len(records),
                "snapshot_path": compact_uri,
                "locked": False,
                "remote": is_remote,
            }
        finally:
            if lock_acquired:
                try:
                    with self._fs.open(lock_path, "r") as handle:
                        payload = json.load(handle)
                    if payload.get("token") == lock_token:
                        self._fs.rm(lock_path, recursive=False)
                except Exception:
                    self.log.debug("lock cleanup failed for %s (non-fatal)", lock_path)

    def get_product_root_uri(self, product: str) -> str:
        self._ensure_bound()
        if self._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        _path, uri = self._resolver.product_root(product)
        return uri.to_str()

    def get_control_root_uri(self, product: str) -> str:
        self._ensure_bound()
        if self._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        _path, uri = self._resolver(product)
        return uri.to_str()

    def get_latest_pointer_uri(self, product: str) -> str:
        return describe_control_plane(product_uri=self.get_product_root_uri(product))[
            "latest_pointer"
        ]

    def _matches_pattern(self, key: str, pattern: str) -> bool:
        regex_pattern = f"^{pattern.replace('*', '.*').replace('?', '.')}$"
        try:
            return bool(re.match(regex_pattern, key))
        except re.error:
            return False

    def _get_fs(self, uri: str | StorageUri) -> tuple[StorageFilesystem, StorageUri]:
        if not uri:
            raise ManifestError("Invalid manifest URI")
        root_uri = uri if isinstance(uri, StorageUri) else StorageUri.parse(str(uri))
        if self._filesystem is not None:
            return self._filesystem, root_uri
        return _open_controlplane_fs_cached(
            root_uri,
            binding=self.binding,
            cache=self._fs_cache,
        )

    @staticmethod
    def _entry_to_uri(entry: Any, base_uri: StorageUri) -> StorageUri:
        name = entry.get("name") if isinstance(entry, dict) else entry
        if isinstance(name, StorageUri):
            return name
        raw = str(name or "")
        if "://" in raw:
            return StorageUri.parse(raw)
        if base_uri.protocol == "file" and raw.startswith("/"):
            return StorageUri.from_local_path(raw)
        path = raw
        if base_uri.authority and path.startswith(f"{base_uri.authority}/"):
            path = path[len(base_uri.authority) + 1 :]
        return StorageUri(protocol=base_uri.protocol, authority=base_uri.authority, path=path)

    def _manifest_uri_for_product(self, product: str) -> str:
        return self.get_control_root_uri(product)

    def _product_from_manifest_uri(self, manifest_uri: str) -> str:
        parts = StorageUri.parse(str(manifest_uri)).path.rstrip("/").split("/")
        if parts and parts[-1] == CONTROL_DIRNAME:
            return parts[-2]
        return parts[-1]

    def _ensure_bound(self) -> None:
        if self._resolver is not None and self._fs is not None:
            return
        base_uri = self._base_uri or StorageUri.from_local_path(self.workspace.resolve())
        if not base_uri.to_str():
            raise ManifestError("ChunkManager requires an output base URI or workspace.")
        fs, base_path = self._get_fs(base_uri)
        self._resolver = _ControlRootResolver(self, base_path, fs)
        self._fs = fs
        self.claims = FilesystemClaimService(
            fs=cast(StorageFilesystemFull, fs), control_root_resolver=self._resolver
        )
        self._wal_reader = WalReader(
            fs=fs,
            resolver=self._resolver,
            log=self.log,
            run_stale_threshold_s=self.run_stale_threshold_s,
        )

    def _writer(
        self,
        product: str,
        run_id: str,
        *,
        resume_existing: bool = False,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> RunEventWriter:
        return self._wal_writer._writer(
            product,
            run_id,
            resume_existing=resume_existing,
            slot_range=slot_range,
            slot_group=slot_group,
        )

    def _build_run_record(
        self,
        *,
        run_id: str,
        output_path: str,
        output_format: str,
        status: str,
        size: int,
        meta: dict[str, Any],
        error: str | None = None,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> dict[str, Any]:
        return ManifestWalWriter._build_run_record(
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            status=status,
            size=size,
            meta=meta,
            error=error,
            slot_range=slot_range,
            slot_group=slot_group,
        )

    def _ensure_product_control_root(self, product: str) -> None:
        self._ensure_bound()
        if self._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        if self._fs is None:
            raise ManifestError("Repository not bound — call bind() first")
        control_path, _control_uri = self._resolver(product)
        if self._fs.exists(control_path):
            return
        try:
            self._fs.makedirs(control_path, exist_ok=True)
        except Exception:
            self.log.debug("makedirs failed for %s (non-fatal)", control_path)
        try:
            self._fs.makedirs(control_path.join(RUNS_DIRNAME), exist_ok=True)
            self._fs.makedirs(control_path.join(CLAIMS_DIRNAME), exist_ok=True)
        except Exception:
            self.log.debug("makedirs failed for %s (non-fatal)", control_path)

    def _product_control_exists(self, product: str) -> bool:
        self._ensure_bound()
        if self._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        if self._fs is None:
            raise ManifestError("Repository not bound — call bind() first")
        control_path, _control_uri = self._resolver(product)
        return bool(self._fs.exists(control_path))

    def _load_current_state(self, product: str) -> dict[str, dict[str, Any]]:
        return self._projection._load_current_state(product)

    def _list_run_entries(self, product: str) -> list[dict[str, Any]]:
        self._ensure_bound()
        assert self._wal_reader is not None
        if self._run_entries_cache is not None:
            cached = self._run_entries_cache.entries_by_product.get(product)
            if cached is not None:
                return cached
            result = self._wal_reader.list_run_entries(product)
            self._run_entries_cache.entries_by_product[product] = result
            return result
        return self._wal_reader.list_run_entries(product)

    def _projected_run_entries(self, product: str) -> list[dict[str, Any]]:
        """List the run entries a projection of the spans reads; a damaged one is left out.

        Every reader of the spans lists runs here.

        Raises:
            ControlPlaneCorruptionError: A damaged run has event segments, so its spans may
                count and cannot be judged. The message names the run and its abandon.
        """
        entries = self._list_run_entries(product)
        projected: list[dict[str, Any]] = []
        for entry in entries:
            record = classify_entry(entry)
            if not record.is_damaged:
                projected.append(entry)
            elif record.parts > 0:
                raise self._damaged_run_refusal(
                    product, str(entry.get("run_id", "")), damage=describe_damage(record.reason)
                )
        return projected

    def _read_run_events(self, product: str, run_entry: dict[str, Any]) -> list[dict[str, Any]]:
        """Return the events of one run.

        Raises:
            ControlPlaneCorruptionError: A segment cannot be listed or read, or does not
                parse; for the last, the message names the run and its abandon.
        """
        self._ensure_bound()
        assert self._wal_reader is not None
        events, damage = self._wal_reader.replay_run(product, run_entry)
        if damage is not None:
            raise self._damaged_run_refusal(
                product, str(run_entry.get("run_id", "")), damage=damage
            )
        return events

    def _damaged_run_refusal(
        self, product: str, run_id: str, *, damage: str
    ) -> ControlPlaneCorruptionError:
        """Build the refusal of a reader that meets a damaged run with event segments."""
        return ControlPlaneCorruptionError(
            Message(
                "Run {run_id} of {product} is damaged ({damage}), and its spans cannot be "
                "judged, so nothing is read.{abandon}",
                run_id=run_id,
                product=product,
                damage=damage,
                abandon=abandon_hint(self.get_product_root_uri(product), run_id, confirm=True),
            )
        )

    def _parse_iso_dt(self, value: Any) -> datetime | None:
        if not isinstance(value, str):
            return None
        raw = value.strip()
        if not raw:
            return None
        try:
            if raw.endswith("Z"):
                raw = raw[:-1] + "+00:00"
            parsed = datetime.fromisoformat(raw)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return parsed
        return parsed.astimezone(UTC).replace(tzinfo=None)

    def _unparseable_bounds(
        self, meta: dict[str, Any] | None, fields: tuple[str, ...]
    ) -> tuple[str, str] | None:
        """Return the recorded `(time_min, time_max)` when any of ``fields`` is set but unparseable.

        Absent (``None``) or blank bounds are not unparseable: such spans stay outside
        time-range filters, as before.
        """
        if not isinstance(meta, dict):
            return None
        for field_name in fields:
            raw = meta.get(field_name)
            if raw is None or (isinstance(raw, str) and not raw.strip()):
                continue
            if self._parse_iso_dt(raw) is None:
                return str(meta.get("time_min")), str(meta.get("time_max"))
        return None

    def _refuse_unparseable_spans(self, spans: list[tuple[str, str, str]]) -> None:
        if spans:
            raise UnparseableSpanBoundsError(spans)

    def _meta_time_overlaps(
        self,
        meta: dict[str, Any] | None,
        start: str,
        end: str,
    ) -> bool:
        if not isinstance(meta, dict):
            return False
        chunk_start = self._parse_iso_dt(meta.get("time_min"))
        chunk_end = self._parse_iso_dt(meta.get("time_max"))
        window_start = self._parse_iso_dt(start)
        window_end = self._parse_iso_dt(end)
        if chunk_start is None or chunk_end is None or window_start is None or window_end is None:
            return False
        return chunk_start <= window_end and chunk_end >= window_start

    def _load_history_records(self, product: str) -> list[dict[str, Any]]:
        return self._projection._load_history_records(product)

    def _project_records_from_runs(
        self,
        run_entries: list[dict[str, Any]],
        *,
        completed_before: float | None = None,
    ) -> dict[str, dict[str, Any]]:
        return self._projection._project_records_from_runs(
            run_entries,
            completed_before=completed_before,
        )

    def _read_latest_pointer(self, product: str) -> dict[str, Any] | None:
        self._ensure_bound()
        assert self._fs is not None
        return read_latest_pointer(product, fs=self._fs, resolver=self._resolver, log=self.log)

    def _read_compact_records(self, latest: dict[str, Any]) -> list[dict[str, Any]]:
        return self._projection._read_compact_records(latest)

    def _run_info_from_entry(self, product: str, payload: dict[str, Any]) -> RunInfo:
        return self._projection._run_info_from_entry(product, payload)

    def _get_run_entry(self, *, product: str, run_id: str) -> dict[str, Any]:
        self._ensure_bound()
        assert self._wal_reader is not None and self._resolver is not None
        run_dir, run_uri = run_dir_for(self._resolver, product, run_id)
        try:
            entry = self._wal_reader.read_run_entry(
                product=product, run_dir=run_dir, run_uri=run_uri, run_id=run_id
            )
        except Exception as exc:
            record_wal_corruption()
            msg = f"Failed to read run metadata for {run_dir.to_str()}: {exc}"
            self.log.error(msg)
            raise ControlPlaneCorruptionError(msg) from exc
        if entry is None:
            raise ManifestError(f"Run '{run_id}' not found for product '{product}'.")
        return entry

    def _read_run(self, *, product: str, run_id: str) -> tuple[RunInfo, dict[str, Any]]:
        """Read one run by id, and its segments too when run.json records it terminal.

        A terminal run whose segments do not parse is damaged, with the reason
        `unreadable_run_segment`. Returns the run and its entry.

        Raises:
            ManifestError: The run is not recorded for the product.
            ControlPlaneCorruptionError: Storage cannot read the run.
        """
        entry = self._get_run_entry(product=product, run_id=run_id)
        info = self._run_info_from_entry(product, entry)
        assert self._wal_reader is not None
        if info.is_terminal and self._wal_reader.segment_damage(product, entry) is not None:
            info = replace(info, status=RunState.DAMAGED.value, error=UNREADABLE_RUN_SEGMENT)
        return info, entry

    def _assert_compaction_allowed(self, product: str) -> None:
        # A fresh, strict listing: a cached or failed listing must not read as "no claims".
        claims = self.list_product_claims(product=product)
        if claims:
            rendered = ", ".join(
                f"{claim.domain} (owner={claim.owner_id}, stale={claim.stale})" for claim in claims
            )
            raise ManifestError(
                f"Cannot rebuild compact cache for {product}: blocking claims exist: {rendered}. "
                "Clear claims explicitly first."
            )

        # A rebuild starts no run, so it never marks a store; an unmarked store gets the full scan.
        blocking_runs = self.unfinished_runs_strict(product=product)
        if blocking_runs:
            rendered = ", ".join(
                f"{run.run_id} (status={run.status}: {describe_damage(run.error)})"
                if run.is_damaged
                else f"{run.run_id} (status={run.status}, updated_at={run.updated_at:.0f}, "
                f"stale={run.stale})"
                for run in blocking_runs
            )
            refusal = Message(
                "Cannot rebuild compact cache for {product}: non-terminal runs exist: {runs}. "
                "Abandon stale runs explicitly first; abandon a damaged run by its id.",
                product=product,
                runs=rendered,
            )
            product_uri = self.get_product_root_uri(product)
            hints = [
                abandon_hint(product_uri, run.run_id, confirm=abandon_needs_confirmation(run))
                for run in blocking_runs
                if run.is_damaged
            ]
            raise ManifestError(Message.join("", [refusal, *hints]))

    def close(self) -> None:
        """Flush all WAL writers and release bound filesystem resources."""
        for writer in list(self._writers.values()):
            try:
                writer.flush()
            except Exception:
                self.log.warning("Failed to flush WAL writer on close (events may be lost)")
        self._writers.clear()
        self._marked_products.clear()
        self._fs_cache.clear()
        self._resolver = None
        self._fs = None
        self._wal_reader = None
        self.claims = None

    def _binding_key_for(
        self,
        binding: StorageBinding,
    ) -> str:
        """Stable cache key for filesystem binding."""
        ck = binding.cache_key()
        return f"{ck.driver}:{ck.protocol}:{ck.authority or ''}:{ck.endpoint_url or ''}:{ck.region or ''}:{ck.credential_fingerprint or ''}"

    def _storage_config_from_binding(self, binding: StorageBinding) -> Any:
        from firecube.core.storage.session import storage_config_from_binding

        return storage_config_from_binding(binding)
