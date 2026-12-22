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

"""Projection/read collaborator for the control-plane repository."""

from __future__ import annotations

import time
from collections.abc import Callable, Generator, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

from firecube.core.controlplane._checkpoint import (
    CheckpointDamageError,
    RunSummary,
    Scope,
    read_run_buckets,
    touching_closed,
)
from firecube.core.controlplane._event_processor import (
    apply_events,
    record_from_event,
    record_to_chunk_info,
    sorted_complete_runs,
)
from firecube.core.controlplane._ledger import LayoutMode, Ledger, winners
from firecube.core.controlplane._paths import _validate_run_id, run_dir_for
from firecube.core.controlplane._run_state import (
    LedgerEntry,
    RunState,
    classify_entry,
    deciding_entry,
    ledger_run_state,
)
from firecube.core.controlplane.ranges import (
    normalize_index_ranges as _normalize_index_ranges,
)
from firecube.core.controlplane.ranges import (
    subtract_index_ranges as _subtract_index_ranges,
)
from firecube.core.controlplane.repo_utils import parse_pod_run_id_slot
from firecube.core.controlplane.types import CONTROL_DIRNAME, RunInfo, SpanInfo
from firecube.core.errors import ControlPlaneCorruptionError, ManifestError
from firecube.core.storage.uri import StorageUri


def _apply_overwrite_ranges_to_active_coverage(
    records: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Subtract replacing-span overwrite ranges from prior active span coverage."""
    active_spans = [
        record
        for record in records.values()
        if record.get("type") == "span" and record.get("status") == "active"
    ]
    active_spans.sort(
        key=lambda record: (
            float(record.get("timestamp", 0.0) or 0.0),
            str(record.get("key", "") or ""),
        )
    )

    prior_by_group: dict[str, list[dict[str, Any]]] = {}
    for record in active_spans:
        raw_meta = record.get("meta")
        meta: dict[str, Any] = raw_meta if isinstance(raw_meta, dict) else {}
        group = str(meta.get("group", "") or "")
        run_id = str(meta.get("run_id", "") or "")
        overwrites = _normalize_index_ranges(meta.get("overwrites_index_ranges"))
        if overwrites:
            for prior in prior_by_group.get(group, []):
                raw_prior_meta = prior.get("meta")
                prior_meta: dict[str, Any] = (
                    raw_prior_meta if isinstance(raw_prior_meta, dict) else {}
                )
                if str(prior_meta.get("run_id", "") or "") == run_id:
                    continue
                _subtract_from_span_payload(prior, overwrites)
        prior_by_group.setdefault(group, []).append(record)
    return records


def _subtract_from_span_payload(record: dict[str, Any], overwrites: list[list[int]]) -> None:
    payload = record.get("span")
    if not isinstance(payload, dict):
        return
    ranges = _normalize_index_ranges(payload.get("time_index_ranges"))
    if not ranges:
        return
    remaining = _subtract_index_ranges(ranges, overwrites)
    if remaining == ranges:
        return
    payload["time_index_ranges"] = remaining
    payload["timestamps_written"] = sum(end - start + 1 for start, end in remaining)


def _trimmed_copies(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Copy `records`, then trim each active span's copy by the overwrites recorded after it."""
    copies = [
        {**record, "span": dict(record["span"])}
        if isinstance(record.get("span"), dict)
        else dict(record)
        for record in records
    ]
    _apply_overwrite_ranges_to_active_coverage({str(n): copy for n, copy in enumerate(copies)})
    return copies


def _group_scope(scope: Scope) -> Scope:
    """The scope of every span of the group a touching scope asks about."""
    assert scope.touching is not None
    return Scope(group=scope.touching[0], spans_only=True, runs=False)


def _run_entry_wal_order(entry: dict[str, Any]) -> tuple[float, str]:
    """Sort key placing run entries in the order their WAL segments were opened."""
    return (float(entry.get("started_at", 0.0) or 0.0), str(entry.get("run_id", "")))


class ManifestProjection:
    """Read the records of runs and of the checkpoint through ManifestRepository."""

    def __init__(self, repo: Any) -> None:
        self._repo = repo

    def discover_manifests(self) -> list[str]:
        self._repo._ensure_bound()
        if self._repo._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        if self._repo._fs is None:
            raise ManifestError("Repository not bound — call bind() first")
        manifests: list[str] = []
        try:
            entries = self._repo._fs.ls(self._repo._resolver.base_uri, detail=False)
        except Exception as exc:
            self._repo.log.warning(
                "Failed to list products at %s: %s",
                self._repo._resolver.base_uri.to_str(),
                exc,
            )
            return manifests
        for entry in entries:
            product_uri = self._repo._entry_to_uri(entry, self._repo._resolver.base_uri)
            if not self._repo._fs.isdir(product_uri):
                continue
            control_path = product_uri.join(CONTROL_DIRNAME)
            if self._repo._fs.exists(control_path):
                manifests.append(control_path.to_str())
        return sorted(set(manifests))

    def parse_manifest(self, manifest_uri: str) -> Generator[SpanInfo, None, None]:
        product = self._repo._product_from_manifest_uri(manifest_uri)
        yield from self.list_chunks(product=product, include_replaced=True)

    def list_runs(self, *, product: str, status: str | None = None) -> list[RunInfo]:
        """List the runs of the product, of one `status` when it is given.

        Any status but `damaged` is answered from the checkpoint when it can
        (`_runs_from_checkpoint`). Otherwise every run under `runs/` is read. In the ledger
        layout each run gets the outcome the ledger holds (`ledger_run_state`). A failed run
        without a ledger number or an attempt marker is not listed. The status `damaged`
        also matches a run whose damaged record the ledger overrules; only that listing shows
        its damage.
        """
        damaged_only = status == RunState.DAMAGED.value
        if not damaged_only:
            listed = self._runs_from_checkpoint(product)
            if listed is not None:
                return [run for run in listed if status is None or run.status == status]
        entries = self._repo._list_run_entries(product)
        winning = self._repo._ledger_winners(product) if self._is_ledger(product) else None
        runs = [
            self._run_info_from_entry(product, entry, winning=winning, show_damage=damaged_only)
            for entry in entries
        ]
        if status is not None:
            runs = [
                run
                for run, entry in zip(runs, entries, strict=True)
                if run.status == status or (damaged_only and classify_entry(entry).is_damaged)
            ]
        if winning is not None and not damaged_only:
            runs = self._without_unnumbered_failures(product, runs, winning)
        return runs

    def _without_unnumbered_failures(
        self,
        product: str,
        runs: list[RunInfo],
        winning: Mapping[tuple[str, str | None], LedgerEntry],
    ) -> list[RunInfo]:
        """Leave out each failed run that has no winning entry for any attempt and no marker.

        Such a run was refused before its first payload write, or is a failed archive
        restore; `_runs_from_checkpoint` leaves it out too. The markers are listed only when
        such a run is found.
        """
        numbered = {run_id for run_id, _ in winning}
        unnumbered = {
            run.run_id
            for run in runs
            if run.status == RunState.FAILED.value and run.run_id not in numbered
        }
        if not unnumbered:
            return runs
        marked = {marker.run_id for marker in self._repo.attempt_markers(product)}
        return [run for run in runs if run.run_id not in unnumbered - marked]

    def _runs_from_checkpoint(self, product: str) -> list[RunInfo] | None:
        """List the runs from the checkpoint's run summaries, in run id order.

        Reads every `~runs` bucket, the ledger entries after the checkpoint and the attempt
        markers. A run with a summary, no tail entry and no marker is listed from its
        summary. Every other run reads its `run.json`, and the ledger decides its state. A
        run without a ledger number or a marker is not listed. None without a ledger, a
        current checkpoint or a readable bucket.
        """
        if not self._is_ledger(product):
            return None
        with self._repo.read_scope():
            view = self._repo.ledger_view(product)
            base = self._repo._view_base(product, view) if view.head else None
            if base is None or not base.summary_current:
                return None
            try:
                buckets = read_run_buckets(self._repo._checkpoint_store(product), base)
            except CheckpointDamageError as exc:
                self._repo.log.warning(
                    "Checkpoint not used; the run listing reads every run: %s", exc
                )
                return None
            tail = self._entries(view.ledger, range(base.n + 1, view.head + 1))
            if tail is None:
                return None
            marked = {marker.run_id for marker in self._repo.attempt_markers(product)}
            unsummarized = set(buckets.winners) - set(buckets.summaries)
            live = marked | {entry.run_id for entry in tail} | unsummarized
            # The ledger decides a run that is read: its winners up to the checkpoint and after.
            numbers = sorted(n for run_id in live for n in buckets.winners.get(run_id, {}).values())
            earlier = self._entries(view.ledger, numbers)
            if earlier is None:
                return None
            winning = winners([*earlier, *tail])
            runs = [
                self._run_info_from_summary(product, run_id, summary)
                for run_id, summary in buckets.summaries.items()
                if run_id not in live and self._has_valid_run_id(run_id)
            ]
            for run_id in sorted(live):
                if not self._has_valid_run_id(run_id):
                    continue
                info = self._read_listed_run(product, run_id, winning)
                if info is not None:
                    runs.append(info)
        return sorted(runs, key=lambda run: run.run_id)

    def _has_valid_run_id(self, run_id: str) -> bool:
        """Return whether `run_id` is a valid run id; say no for one an older writer recorded.

        The listing leaves such a run out, as it leaves out a run that holds no readable record.
        """
        try:
            _validate_run_id(run_id)
        except ValueError as exc:
            self._repo.log.debug("The run listing skips run %r: %s", run_id, exc)
            return False
        return True

    @staticmethod
    def _entries(ledger: Ledger, numbers: Iterable[int]) -> list[LedgerEntry] | None:
        """Read the ledger entries `numbers`; None when one is absent."""
        found: list[LedgerEntry] = []
        for n in numbers:
            entry = ledger.read(n)
            if entry is None:
                return None
            found.append(entry)
        return found

    def _read_listed_run(
        self,
        product: str,
        run_id: str,
        winning: Mapping[tuple[str, str | None], LedgerEntry],
    ) -> RunInfo | None:
        """Read one run's `run.json` for the listing; None when it holds no run.

        Raises:
            ControlPlaneCorruptionError: Storage cannot read the run.
        """
        try:
            entry = self._repo._get_run_entry(product=product, run_id=run_id)
        except ControlPlaneCorruptionError:
            raise
        except ManifestError:
            return None
        return self._run_info_from_entry(product, entry, winning=winning, show_damage=False)

    def _run_info_from_summary(self, product: str, run_id: str, summary: RunSummary) -> RunInfo:
        """Project a run from its checkpoint summary; its paths follow from the run id."""
        run_dir, run_uri = run_dir_for(self._repo._resolver, product, run_id)
        slot_range, slot_group = self._healed_slots(run_id, summary.slot_range, summary.slot_group)
        threshold = summary.stale_threshold_s
        return RunInfo(
            product=product,
            run_id=run_id,
            status=summary.status,
            run_dir=run_dir.to_str(),
            run_uri=run_uri,
            started_at=summary.started_at,
            updated_at=summary.updated_at,
            completed_at=summary.completed_at,
            events=summary.events,
            parts=summary.parts,
            error=summary.error,
            stale_threshold_s=self._repo.run_stale_threshold_s if threshold is None else threshold,
            slot_range=slot_range,
            slot_group=slot_group,
            timestamps_skipped=summary.timestamps_skipped,
            ledger_number=summary.n,
        )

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
        filter_fn: Callable[[SpanInfo], bool] | None = None,
        refuse_unparseable: bool = False,
        touching: tuple[str, int, int] | None = None,
        before_pattern: list[SpanInfo] | None = None,
    ) -> list[SpanInfo]:
        """Return the records every filter admits, newest first.

        `before_pattern` receives each record that every filter but `pattern` admits. A record
        read from history goes there with its span coverage trimmed by later overwrites.
        """
        chunks: list[SpanInfo] = []
        unparseable: list[tuple[str, str, str]] = []
        time_fields = bool(time_min_after or time_max_before or time_overlaps)
        time_args = {
            "time_min_after": time_min_after,
            "time_max_before": time_max_before,
            "time_overlaps": time_overlaps,
        }
        products = (
            [product]
            if product
            else [self._repo._product_from_manifest_uri(uri) for uri in self.discover_manifests()]
        )

        for item in products:
            if not item:
                continue
            current_only = not include_replaced and status is None
            if current_only:
                group = (meta or {}).get("group")
                scope = Scope(
                    touching=touching,
                    group=group if isinstance(group, str) and touching is None else None,
                    spans_only=chunk_type == "span",
                    runs=chunk_type == "run",
                    time=time_overlaps,
                )
                records = list(self._load_current_state(item, scope=scope).values())
            else:
                # ``include_replaced`` asks for the latest state of every key,
                # not every WAL record: a replaced span otherwise appears twice
                # (its active record and the "replaced" copy written later).
                records = self._load_history_records(item, latest_per_key=include_replaced)
            control_uri = StorageUri.parse(self._repo._manifest_uri_for_product(item))
            # The current state is trimmed already; history is not.
            trimmed = (
                _trimmed_copies(records)
                if before_pattern is not None and not current_only
                else None
            )
            for n, record in enumerate(records):
                chunk = record_to_chunk_info(item, record, control_uri)
                if chunk_type is None and chunk.chunk_type == "run":
                    continue
                matched = not pattern or self._repo._matches_pattern(chunk.key, pattern)
                if not matched and before_pattern is None:
                    continue
                if chunk_type and chunk.chunk_type != chunk_type:
                    continue
                if meta and (
                    not isinstance(chunk.meta, dict)
                    or not all(chunk.meta.get(k) == v for k, v in meta.items())
                ):
                    continue
                # Without refusal the time filters run before ``filter_fn``, so the
                # callback never sees a span they exclude. With refusal they run
                # last, so an unparseable span outside the other filters is ignored.
                if (
                    time_fields
                    and not refuse_unparseable
                    and not self._passes_time_filters(chunk, **time_args, unparseable=None)
                ):
                    continue
                if filter_fn and not filter_fn(chunk):
                    continue
                if status is not None and chunk.status != status:
                    continue
                if status is None and not include_replaced and not chunk.is_active:
                    continue
                if before and chunk.datetime >= before:
                    continue
                if after and chunk.datetime <= after:
                    continue
                # A record the pattern leaves out is never refused, only left out.
                if (
                    time_fields
                    and refuse_unparseable
                    and not self._passes_time_filters(
                        chunk, **time_args, unparseable=unparseable if matched else None
                    )
                ):
                    continue
                if before_pattern is not None:
                    before_pattern.append(
                        chunk
                        if trimmed is None
                        else record_to_chunk_info(item, trimmed[n], control_uri)
                    )
                if matched:
                    chunks.append(chunk)

        self._repo._refuse_unparseable_spans(unparseable)
        chunks.sort(key=lambda c: c.timestamp, reverse=True)
        return chunks

    def _passes_time_filters(
        self,
        chunk: SpanInfo,
        *,
        time_min_after: str | None,
        time_max_before: str | None,
        time_overlaps: tuple[str, str] | None,
        unparseable: list[tuple[str, str, str]] | None,
    ) -> bool:
        """Apply the time filters.

        With ``unparseable`` given, spans whose compared bounds do not parse are
        collected there; otherwise they are excluded.
        """
        meta = chunk.meta or {}
        compared: list[str] = []
        if time_min_after:
            compared.append("time_min")
        if time_max_before:
            compared.append("time_max")
        if time_overlaps:
            compared.extend(("time_min", "time_max"))
        if unparseable is not None:
            bounds = self._repo._unparseable_bounds(meta, tuple(compared))
            if bounds is not None:
                unparseable.append((chunk.key, *bounds))
                return False
        if time_min_after:
            chunk_time_min = self._repo._parse_iso_dt(meta.get("time_min"))
            requested_time_min = self._repo._parse_iso_dt(time_min_after)
            if chunk_time_min is None or requested_time_min is None:
                return False
            if chunk_time_min < requested_time_min:
                return False
        if time_max_before:
            chunk_time_max = self._repo._parse_iso_dt(meta.get("time_max"))
            requested_time_max = self._repo._parse_iso_dt(time_max_before)
            if chunk_time_max is None or requested_time_max is None:
                return False
            if chunk_time_max > requested_time_max:
                return False
        return not time_overlaps or self._repo._meta_time_overlaps(meta, *time_overlaps)

    def _is_ledger(self, product: str) -> bool:
        return self._repo._layout(product) is LayoutMode.LEDGER

    def _load_current_state(
        self, product: str, *, scope: Scope | None = None
    ) -> dict[str, dict[str, Any]]:
        """Project the current state: in the ledger layout, the runs in effect in number order.

        A ledger store with a checkpoint starts from the blocks `scope` needs. It then folds
        the entries after the checkpoint that `scope` needs. Without a checkpoint it folds
        every entry, with `scope.touching` only those it needs. A store written before the
        ledger replays every completed run. A ledger store's `schema.json` shows that
        `.firecube/` exists, so only another store checks it.
        """
        self._repo._ensure_bound()
        assert self._repo._fs is not None
        scope = scope or Scope()
        if self._is_ledger(product):
            # A touching question that falls back to its group reads at the same head.
            with self._repo.read_scope():
                return self._load_ledger_state(product, scope)
        if not self._repo._product_control_exists(product):
            return {}
        return _apply_overwrite_ranges_to_active_coverage(self._replay_completed_runs(product))

    def _load_ledger_state(self, product: str, scope: Scope) -> dict[str, dict[str, Any]]:
        """Project the current state of a ledger store for `scope`.

        A touching question whose spans an unread entry or block may change reads every
        span of its group instead. A bucket that turns out damaged while the tail is folded
        makes the question replay.
        """
        loaded = self._repo.checkpoint_state(product, scope)
        if loaded is not None:
            folded = loaded.records
            try:
                for entry in loaded.tail:
                    events = self._repo._read_entry_events(product, entry)
                    if loaded.folds(entry, events, folded):
                        apply_events(folded, events, self._repo.log)
            except CheckpointDamageError as exc:
                self._repo.log.warning("Checkpoint not used; the question replays: %s", exc)
                return self._replay_ledger_state(product, scope)
            if scope.touching is not None and not touching_closed(
                folded, scope.touching, loaded.skipped, loaded
            ):
                return self._load_ledger_state(product, _group_scope(scope))
            return _apply_overwrite_ranges_to_active_coverage(folded)
        return self._replay_ledger_state(product, scope)

    def _replay_ledger_state(self, product: str, scope: Scope) -> dict[str, dict[str, Any]]:
        """Fold the entries in effect up to the head, with `scope.touching` those it needs."""
        folded: dict[str, dict[str, Any]] = {}
        skipped: list[LedgerEntry] = []
        for run_entry in self._repo._effective_run_entries(
            product, scope.touching, skipped=skipped
        ):
            apply_events(folded, self._repo._read_run_events(product, run_entry), self._repo.log)
        if scope.touching is not None and not touching_closed(folded, scope.touching, skipped):
            return self._replay_ledger_state(product, _group_scope(scope))
        return _apply_overwrite_ranges_to_active_coverage(folded)

    def _replay_completed_runs(self, product: str) -> dict[str, dict[str, Any]]:
        """Fold every completed run of a store written before the ledger.

        Runs apply by `(completed_at, run_id)`. Their segments are read in parallel, at most
        eight at a time, and applied in that order.
        """
        started = time.time()
        complete = [
            entry
            for entry in self._repo._projected_run_entries(product)
            if classify_entry(entry).is_complete
        ]
        ordered = sorted_complete_runs(complete)
        current: dict[str, dict[str, Any]] = {}
        if len(ordered) <= 1:
            for run_entry in ordered:
                apply_events(
                    current, self._repo._read_run_events(product, run_entry), self._repo.log
                )
        else:
            # IO-bound reads in parallel; the upsert order is the sort order.
            with ThreadPoolExecutor(max_workers=min(len(ordered), 8)) as executor:
                futures = [
                    executor.submit(self._repo._read_run_events, product, run_entry)
                    for run_entry in ordered
                ]
                # A damaged run aborts the whole load: result() raises its error.
                replayed = [future.result() for future in futures]
            for events in replayed:
                apply_events(current, events, self._repo.log)
        self._repo.log.debug(
            "Replayed %d runs of %s in %.2fs", len(ordered), product, time.time() - started
        )
        return current

    def _load_history_records(
        self, product: str, *, latest_per_key: bool = False
    ) -> list[dict[str, Any]]:
        """Return keyed WAL records for ``product`` sorted by record timestamp.

        With ``latest_per_key`` only the last record per key survives, in WAL
        order (run entries by ``started_at`` then event order), and a span a
        replacement event replaced is marked so, as `apply_events` does. WAL order, not the
        record timestamp, decides: a replacement record carries the caller-supplied
        replacement time, which need not be later than the active record's. A damaged run
        is refused or left out as `_projected_run_entries` says.
        """
        if not self._repo._product_control_exists(product):
            return []
        run_entries = self._repo._projected_run_entries(product)
        if latest_per_key:
            run_entries = sorted(run_entries, key=_run_entry_wal_order)
        events: list[dict[str, Any]] = []
        latest: dict[str, dict[str, Any]] = {}
        for run_entry in run_entries:
            for event in self._repo._read_run_events(product, run_entry):
                if latest_per_key:
                    # Upsert by key, and mark the spans a replacement event replaced.
                    apply_events(latest, [event], self._repo.log)
                    continue
                record = record_from_event(event, self._repo.log)
                key = record.get("key")
                if not key:
                    continue
                events.append(record)
        if latest_per_key:
            events = list(latest.values())
        events.sort(key=lambda item: float(item.get("timestamp", 0.0) or 0.0))
        return events

    def _run_info_from_entry(
        self,
        product: str,
        payload: dict[str, Any],
        *,
        winning: Mapping[tuple[str, str | None], LedgerEntry] | None = None,
        show_damage: bool = True,
    ) -> RunInfo:
        """Project a run entry through the classifier; a damaged entry gives a damaged run.

        With `winning`, the winning ledger entries, the ledger decides the state and
        `ledger_number` names the entry that numbers the run; without, it is None. Without
        `show_damage`, a damaged record whose state the ledger decides gives no `error`. A
        record whose state another attempt's entry decides gives no `error` either.
        """
        record = classify_entry(payload)
        run_id = str(payload.get("run_id", ""))
        state = record.state
        ledger_number: int | None = None
        error = record.reason if record.is_damaged else payload.get("error")
        if winning is not None:
            attempt = payload.get("attempt")
            state = ledger_run_state(record, attempt, winning, run_id=run_id)
            entry = deciding_entry(record, attempt, winning, run_id=run_id)
            ledger_number = entry.n if entry is not None else None
            named = attempt if isinstance(attempt, str) else None
            if not record.is_damaged and entry is not None and entry.attempt != named:
                # The error belongs to an attempt that ended without a ledger number.
                error = None
        slot_range, slot_group = self._healed_slots(run_id, record.slot_range, record.slot_group)
        if record.is_damaged and state is not RunState.DAMAGED and not show_damage:
            error = None
        threshold = record.stale_threshold_s
        return RunInfo(
            product=product,
            run_id=run_id,
            status=state.value,
            run_dir=str(payload.get("run_dir", "")),
            run_uri=str(payload.get("run_uri", "")),
            started_at=record.started_at,
            updated_at=record.updated_at,
            completed_at=record.completed_at,
            events=record.events,
            parts=record.parts,
            error=error,
            stale_threshold_s=self._repo.run_stale_threshold_s if threshold is None else threshold,
            slot_range=slot_range,
            slot_group=slot_group,
            timestamps_skipped=record.timestamps_skipped,
            ledger_number=ledger_number,
        )

    def _healed_slots(
        self, run_id: str, slot_range: tuple[int, int] | None, slot_group: str | None
    ) -> tuple[tuple[int, int] | None, str | None]:
        """Fill a slot range or group the record lacks from a pod run id's suffix."""
        if slot_range is None or slot_group is None:
            parsed_range, parsed_group = parse_pod_run_id_slot(run_id)
            if slot_range is None and parsed_range is not None:
                self._repo.log.info(
                    "Healed missing slot_range for run_id=%s via run-id suffix recovery",
                    run_id,
                )
                slot_range = parsed_range
            if slot_group is None and parsed_group is not None:
                slot_group = parsed_group
        return slot_range, slot_group
