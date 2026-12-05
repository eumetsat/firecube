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

"""Engine-owned boundary for recording ingestion lifecycle into ChunkManager state."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from firecube.core.controlplane import ChunkManager, SpanCoverage
from firecube.core.controlplane._ledger import REPLACES_INDEX_RANGES, EntryPlan, footprint_of
from firecube.core.controlplane.ranges import (
    intersect_index_ranges as _intersect_index_ranges,
)
from firecube.core.controlplane.ranges import merge_index_ranges as _merge_index_ranges
from firecube.core.controlplane.ranges import (
    normalize_index_ranges as _normalize_index_ranges,
)
from firecube.core.controlplane.ranges import (
    subtract_index_ranges as _subtract_index_ranges,
)
from firecube.core.errors import ManifestError, Message, Operation, Placeholder
from firecube.ingestor.runtime._metrics_helpers import _extract_timestamps_skipped
from firecube.ingestor.types.context import (
    IngestResult,
    PipelineBatch,
    PipelineResult,
    PluginContext,
)
from firecube.ingestor.types.result_metrics import ResultMetrics


class SpanRecorder:
    """Map engine lifecycle events into ChunkManager's WAL-backed control-plane records."""

    def __init__(self, chunk_manager: ChunkManager):
        self._chunk_manager = chunk_manager
        self._log = logging.getLogger("firecube.ingestor.recording")

    def register_run_started(
        self,
        *,
        run_id: str,
        product: str,
        output_path: str,
        output_format: str,
        slice_meta: dict[str, Any],
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> None:
        """Record the engine-owned non-terminal start event for one run."""
        if threading.current_thread() is not threading.main_thread():
            raise ManifestError("Run start registration must occur on the main thread.")
        meta = dict(slice_meta)
        meta["run_id"] = run_id
        self._chunk_manager.record_run_started(
            product=product,
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            size=0,
            meta=meta,
            slot_range=slot_range,
            slot_group=slot_group,
        )

    def register_run(
        self,
        result: IngestResult,
        run_id: str,
        product: str,
        slice_meta: dict[str, Any],
        *,
        force_reingest: bool,
        record_spans: bool = True,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
        span_meta: dict[str, Any] | None = None,
    ) -> None:
        """Record the run's final span coverage, then its terminal record, through ChunkManager.

        Every refusal comes before the terminal record: a `force_reingest` with prior spans
        and no new coverage raises ManifestError and leaves the run unfinished. The spans,
        their overwritten ranges and the replacement are recorded before the run completes,
        so the run's ledger entry puts them in effect together.

        `slice_meta` goes on the terminal record. `span_meta` goes on the run's span records.
        The lookup of the prior spans a `force_reingest` replaces matches `span_meta` key by
        key. Without `span_meta`, `slice_meta` serves both.
        """
        if threading.current_thread() is not threading.main_thread():
            raise ManifestError("Run registration must occur on the main thread.")

        if result.registered:
            self._log.warning("Run %s is already registered, skipping.", run_id)
            return

        meta = dict(slice_meta)
        coverage = _span_coverage_from_metrics(
            result.metrics,
            logger=self._log,
            context="run registration",
        )
        time_min, time_max = _time_bounds_from_coverage(coverage)
        if time_min:
            meta["time_min"] = time_min
        if time_max:
            meta["time_max"] = time_max

        timestamps_skipped = _extract_timestamps_skipped(result.metrics)
        if timestamps_skipped > 0:
            meta["timestamps_skipped"] = timestamps_skipped

        # A key only the run record carries, such as `stac_discovery`, never enters the span
        # records or the replacement lookup: no stored span carries it, so no span would match.
        spans_meta = meta
        if span_meta is not None:
            spans_meta = dict(span_meta)
            if time_min:
                spans_meta["time_min"] = time_min
            if time_max:
                spans_meta["time_max"] = time_max

        storage_bytes: int = 0
        storage_summary = result.metrics.storage
        if storage_summary is not None and storage_summary.bytes is not None:
            storage_bytes = storage_summary.bytes

        changed: dict[str, dict[str, Any]] = {}
        common: dict[str, Any] = {
            "product": product,
            "run_id": run_id,
            "meta": spans_meta,
            "coverage": coverage,
            "record_spans": record_spans,
            "changed": changed,
        }
        plan, base = _ReplacementPlan(), 0
        entry_plan: EntryPlan | None = None
        if force_reingest:
            base, plan = self._plan_replacement(
                product=product, run_id=run_id, meta=spans_meta, coverage=coverage
            )
        self._record_coverage(**common, plan=plan, again=False)
        if force_reingest:
            entry_plan = EntryPlan(base=base, footprint=plan.read_set(coverage, changed))

        def replan() -> EntryPlan:
            """Plan the replacement again on a newer view and record what it changes."""
            base, found = self._plan_replacement(
                product=product, run_id=run_id, meta=spans_meta, coverage=coverage
            )
            self._record_coverage(**common, plan=found, again=True)
            return EntryPlan(base=base, footprint=found.read_set(coverage, changed))

        # Ingest keeps its own handling of an already ended run for now.
        self._chunk_manager.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=str(result.outputs.primary),
            output_format=result.output_format or "unknown",
            size=storage_bytes,
            meta=meta,
            status="complete",
            slot_range=slot_range,
            slot_group=slot_group,
            refuse_ended=False,
            plan=entry_plan,
            replan=None if entry_plan is None else replan,
        )
        result.registered = True

    def _plan_replacement(
        self,
        *,
        product: str,
        run_id: str,
        meta: dict[str, Any],
        coverage: list[SpanCoverage] | None,
    ) -> tuple[int, _ReplacementPlan]:
        """Read the ledger head, then the prior spans, and plan what the run replaces.

        Returns the head, the base of the plan: it is read first, so the view holds at
        least every entry up to it, and the commit reads every entry after it.

        Raises:
            ManifestError: Prior spans exist and the new coverage is empty.
        """
        repo = self._chunk_manager.repo
        # One head search serves the base and the view: the view holds every entry up to it.
        with repo.run_entries_cache_scope():
            base = repo.ledger_view(product).head
            prior_spans = _list_prior_active_spans_for_replacement(
                self._chunk_manager, product=product, run_id=run_id, slice_meta=meta
            )
        if prior_spans and not coverage:
            product_uri = self._chunk_manager.get_product_root(product)
            raise ManifestError(
                Message(
                    "force_reingest refusing to commit replacement for product={product!r}: "
                    "prior_spans={prior_spans} but new coverage is empty. "
                    "This would erase active coverage. Abandon the run first:\n  {abandon}",
                    product=product,
                    prior_spans=len(prior_spans),
                    abandon=Operation(
                        "abandon_run",
                        target=product_uri,
                        run_id=run_id,
                        reason=Placeholder('"<reason>"'),
                        yes_i_really_mean_it=True,
                    ),
                    product_uri=product_uri,
                    run_id=run_id,
                )
            )
        return base, _replacement_plan(prior_spans=prior_spans, coverage=coverage)

    def _record_coverage(
        self,
        *,
        product: str,
        run_id: str,
        meta: dict[str, Any],
        coverage: list[SpanCoverage] | None,
        record_spans: bool,
        plan: _ReplacementPlan,
        again: bool,
        changed: dict[str, dict[str, Any]],
    ) -> None:
        """Record the run's spans with what `plan` does to prior spans, then its replacement.

        Each trimmed prior span gets a copy with the slots it keeps, so the trim outlives
        the new span. With `again`, a plan made again records over the earlier one: records
        of the same key win in segment order, a prior span an earlier plan trimmed gets its
        current record again, or a replaced copy once it is no longer active, and the
        replacement adds only keys not recorded yet. `changed` holds, by key, every prior
        span record a plan of this run wrote over.
        """
        if record_spans and coverage:
            base_meta = dict(meta)
            base_meta["run_id"] = run_id
            for cov in coverage:
                span_meta = dict(base_meta)
                if cov.time_min:
                    span_meta["time_min"] = cov.time_min
                if cov.time_max:
                    span_meta["time_max"] = cov.time_max
                span_meta.update(
                    plan.span_meta(cov.group, _normalize_index_ranges(cov.time_index_ranges))
                )
                self._chunk_manager.record_span(
                    product=product,
                    run_id=str(run_id),
                    batch_id="single",
                    group=cov.group,
                    status="active",
                    coverage=cov,
                    meta=span_meta,
                )
        elif coverage and (again or plan.changes_prior_spans):
            _record_replacement_metadata_for_existing_spans(
                self._chunk_manager, product=product, run_id=run_id, plan=plan
            )
        changes = list(plan.trims.values())
        for key, earlier in changed.items():
            if key in plan.trims or key in plan.replaced_span_keys:
                continue
            current = plan.prior_records.get(key)
            if current is None:
                changes.append((earlier, []))
            else:
                changes.append((current, _record_extent(current)[1]))
        if changes:
            self._chunk_manager.record_prior_span_changes(
                product=product,
                run_id=run_id,
                changes=changes,
                replacement_timestamp=time.time(),
            )
        changed.update({str(record.get("key")): record for record, _left in plan.trims.values()})
        if plan.replaced_span_keys:
            self._chunk_manager.record_replacement_committed(  # pyright: ignore[reportAttributeAccessIssue]
                product=product,
                run_id=run_id,
                replacing_run_id=run_id,
                replaced_span_keys=plan.replaced_span_keys,
            )

    def register_run_failure(
        self,
        *,
        run_id: str,
        product: str,
        output_path: str,
        output_format: str,
        slice_meta: dict[str, Any],
        error: str,
    ) -> None:
        """Record a terminal run failure event through ChunkManager."""
        if threading.current_thread() is not threading.main_thread():
            raise ManifestError("Run failure registration must occur on the main thread.")
        meta = dict(slice_meta)
        meta["run_id"] = run_id
        # Ingest keeps its own handling of an already ended run for now.
        self._chunk_manager.record_run_failed(
            product=product,
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            size=0,
            meta=meta,
            error=error,
            refuse_ended=False,
        )

    def record_batch_success(
        self,
        ctx: PluginContext,
        batch: PipelineBatch,
        result: PipelineResult,
        slice_meta: dict[str, Any],
        run_id: str,
        product: str,
    ) -> None:
        """Record one successful batch as active or skipped span records."""
        _ = ctx
        base_meta = dict(slice_meta)
        base_meta["run_id"] = run_id

        coverage_list = _span_coverage_from_metrics(
            result.metrics,
            logger=self._log,
            context=f"batch {batch.batch_id}",
        )
        if not coverage_list:
            for group in batch.groups or ["unknown"]:
                self._chunk_manager.record_span(
                    product=product,
                    run_id=run_id,
                    batch_id=batch.batch_id,
                    group=group,
                    status="skipped",
                    reason="No coverage generated",
                    meta=base_meta,
                )
            return

        self._record_active_spans(
            coverage_list, batch=batch, base_meta=base_meta, run_id=run_id, product=product
        )

    def record_batch_failure(
        self,
        ctx: PluginContext,
        batch: PipelineBatch,
        result: PipelineResult,
        slice_meta: dict[str, Any],
        run_id: str,
        product: str,
    ) -> None:
        """Record one failed batch, one span per group the batch involved.

        A plain failure (no append outcome in ``result.metrics``) records a
        ``failed`` span for every group of the batch. A failure reported by
        the append path records what the store now holds: an ``active`` span
        for each group committed before the failure, a ``failed`` span with
        the touched index ranges and ``meta["repair"]`` for the failed group,
        and a ``failed`` span with a ``not_attempted`` reason for each group
        that was never written.

        Args:
            ctx: Plugin-facing run context (unused).
            batch: The batch that failed.
            result: The failed batch result; ``error`` carries the cause.
            slice_meta: Canonical slice metadata for the run.
            run_id: Identifier of the run.
            product: Product the spans belong to.
        """
        _ = ctx
        error = result.error
        self._log.error("Batch %s failed: %s", batch.batch_id, error)

        base_meta = dict(slice_meta)
        base_meta["run_id"] = run_id
        reason = str(error or "Unknown error")
        metrics = result.metrics
        failed_group = metrics.get("failed_group") if metrics is not None else None
        if not isinstance(failed_group, str):
            for group in batch.groups or ["unknown"]:
                self._chunk_manager.record_span(
                    product=product,
                    run_id=run_id,
                    batch_id=batch.batch_id,
                    group=group,
                    status="failed",
                    reason=reason,
                    meta=base_meta,
                )
            return

        context = f"failed batch {batch.batch_id}"
        committed = _span_coverage_from_metrics(metrics, logger=self._log, context=context)
        if committed:
            self._record_active_spans(
                committed, batch=batch, base_meta=base_meta, run_id=run_id, product=product
            )

        failed_meta = dict(base_meta)
        repair = metrics.get("repair")
        if isinstance(repair, dict):
            failed_meta["repair"] = dict(repair)
        failed_coverage = _span_coverage_from_metrics(
            metrics, key="failed_coverage", logger=self._log, context=context
        )
        if failed_coverage:
            for cov in failed_coverage:
                meta = dict(failed_meta)
                if cov.time_min:
                    meta["time_min"] = cov.time_min
                if cov.time_max:
                    meta["time_max"] = cov.time_max
                self._chunk_manager.record_span(
                    product=product,
                    run_id=run_id,
                    batch_id=batch.batch_id,
                    group=cov.group,
                    status="failed",
                    reason=reason,
                    coverage=cov,
                    meta=meta,
                )
        else:
            self._chunk_manager.record_span(
                product=product,
                run_id=run_id,
                batch_id=batch.batch_id,
                group=failed_group,
                status="failed",
                reason=reason,
                meta=failed_meta,
            )

        not_attempted = metrics.get("not_attempted_groups")
        for group in not_attempted if isinstance(not_attempted, list) else []:
            self._chunk_manager.record_span(
                product=product,
                run_id=run_id,
                batch_id=batch.batch_id,
                group=str(group),
                status="failed",
                reason=f"not_attempted; group {failed_group} failed: {reason}",
                meta=base_meta,
            )

    def _record_active_spans(
        self,
        coverage_list: list[SpanCoverage],
        *,
        batch: PipelineBatch,
        base_meta: dict[str, Any],
        run_id: str,
        product: str,
    ) -> None:
        """Record one ``active`` span per coverage entry of a batch."""
        for cov in coverage_list:
            meta = dict(base_meta)
            if cov.time_min:
                meta["time_min"] = cov.time_min
            if cov.time_max:
                meta["time_max"] = cov.time_max
            self._chunk_manager.record_span(
                product=product,
                run_id=run_id,
                batch_id=batch.batch_id,
                group=cov.group,
                status="active",
                coverage=cov,
                meta=meta,
            )


def _parse_iso8601(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        if value.endswith("Z"):
            value = value[:-1] + "+00:00"
        return datetime.fromisoformat(value)
    except Exception:
        return None


def _time_bounds_from_coverage(
    coverage: list[SpanCoverage] | None,
) -> tuple[str | None, str | None]:
    if not coverage:
        return None, None

    min_dt: datetime | None = None
    max_dt: datetime | None = None
    for cov in coverage:
        cov_min = _parse_iso8601(cov.time_min)
        cov_max = _parse_iso8601(cov.time_max)
        if cov_min and (min_dt is None or cov_min < min_dt):
            min_dt = cov_min
        if cov_max and (max_dt is None or cov_max > max_dt):
            max_dt = cov_max
    return (min_dt.isoformat() if min_dt else None, max_dt.isoformat() if max_dt else None)


def _list_prior_active_spans_for_replacement(
    chunk_manager: ChunkManager,
    *,
    product: str,
    run_id: str,
    slice_meta: dict[str, Any],
) -> list[Any]:
    """Return current active spans for the same slice, excluding this run.

    Calls ``chunk_manager.repo.list_chunks(...)`` directly to bypass the
    facade's active-span dedupe. The replacement recorder MUST see EVERY
    prior active span for the slice — including duplicates that dedupe
    would otherwise hide — so that every prior span is marked replaced
    when this run commits.
    """
    query_meta = {
        key: value
        for key, value in slice_meta.items()
        if key not in {"run_id", "time_min", "time_max"}
    }
    time_min = slice_meta.get("time_min")
    time_max = slice_meta.get("time_max")

    query_kwargs: dict[str, Any] = {
        "product": product,
        "chunk_type": "span",
        "include_replaced": False,
    }
    if query_meta:
        query_kwargs["meta"] = query_meta
    if time_min and time_max:
        query_kwargs["time_overlaps"] = (str(time_min), str(time_max))

    return [
        span
        for span in chunk_manager.repo.list_chunks(**query_kwargs)
        if str((span.meta or {}).get("run_id", "") or "") != run_id
    ]


@dataclass
class _ReplacementPlan:
    """What a force_reingest does to the prior spans of the groups it wrote.

    Attributes:
        replaced_span_keys: Prior spans the run replaces whole.
        overwritten_by_group: Per group, the merged slots of the prior spans it trims.
        replaces_by_group: Per group, the merged whole slots of every prior span it replaces
            or trims; the footprint its entry records.
        trims: Per trimmed prior span, its current record and the slots it keeps; the run
            records the kept slots on the prior span itself.
        prior_records: The current record of every prior span the plan read, by key.
    """

    replaced_span_keys: list[str] = field(default_factory=list)
    overwritten_by_group: dict[str, list[list[int]]] = field(default_factory=dict)
    replaces_by_group: dict[str, list[list[int]]] = field(default_factory=dict)
    trims: dict[str, tuple[dict[str, Any], list[list[int]]]] = field(default_factory=dict)
    prior_records: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def changes_prior_spans(self) -> bool:
        """True when the run replaces or trims a prior span."""
        return bool(self.replaced_span_keys or self.overwritten_by_group)

    def read_set(
        self, coverage: list[SpanCoverage] | None, changed: Mapping[str, Mapping[str, Any]]
    ) -> dict[str, list[list[int]]]:
        """The slots the plan depends on, whole: the new coverage and every span it copies.

        That is every prior span this plan replaces or trims, and every prior span record
        any plan of the run wrote a copy of (`changed`), at its earlier and its current
        extent: a newer entry that touches one of them makes the run plan again.
        """
        slots: dict[str, list[list[int]]] = {
            group: list(ranges) for group, ranges in self.replaces_by_group.items()
        }
        for cov in coverage or []:
            slots.setdefault(cov.group, []).extend(_normalize_index_ranges(cov.time_index_ranges))
        for key, earlier in changed.items():
            for record in (earlier, self.prior_records.get(key)):
                if record is not None:
                    group, extent = _record_extent(record)
                    slots.setdefault(group, []).extend(extent)
        return footprint_of(slots)

    def span_meta(self, group: str, ranges: list[list[int]]) -> dict[str, Any]:
        """The meta a new span of `group` over `ranges` records about the prior spans."""
        if not self.changes_prior_spans:
            return {}
        found: dict[str, Any] = {REPLACES_INDEX_RANGES: self.replaces_by_group.get(group, [])}
        overwrites = _intersect_index_ranges(ranges, self.overwritten_by_group.get(group, []))
        if overwrites:
            found["overwrites_index_ranges"] = overwrites
        return found


def _record_extent(record: Mapping[str, Any]) -> tuple[str, list[list[int]]]:
    """The group and the merged inclusive slot ranges a span record holds."""
    meta = record.get("meta")
    group = str((meta if isinstance(meta, dict) else {}).get("group", "") or "")
    payload = record.get("span")
    ranges = payload.get("time_index_ranges") if isinstance(payload, dict) else None
    return group, _normalize_index_ranges(ranges)


def _replacement_plan(
    *,
    prior_spans: list[Any],
    coverage: list[SpanCoverage] | None,
) -> _ReplacementPlan:
    """Classify prior spans as replaced whole, trimmed or untouched, group by group.

    A prior span of a group the new coverage does not write is untouched. In a group it
    writes, a prior span all of whose slots it covers, or one without slots, or any prior
    span when the coverage of that group records no slots, is replaced whole. A partial
    overlap keeps the prior span active with the slots it keeps, recorded on the prior span
    itself; the new span also records the overwritten slots, which projection readers
    subtract from the prior span's coverage while the new span is active. The plan reads
    each prior span as the current records give it.
    """
    if not coverage:
        return _ReplacementPlan()

    written_groups = {cov.group for cov in coverage}
    coverage_ranges_by_group: dict[str, list[list[int]]] = {}
    for cov in coverage:
        ranges = _normalize_index_ranges(cov.time_index_ranges)
        if ranges:
            coverage_ranges_by_group.setdefault(cov.group, []).extend(ranges)

    plan = _ReplacementPlan()
    for prior_span in prior_spans:
        prior_group = str((prior_span.meta or {}).get("group", "") or "")
        record = prior_span.record if isinstance(prior_span.record, dict) else {}
        plan.prior_records[str(prior_span.key)] = record
        if prior_group not in written_groups:
            continue
        prior_ranges = _span_index_ranges(prior_span)
        new_ranges = _merge_index_ranges(coverage_ranges_by_group.get(prior_group, []))
        remaining_ranges = (
            _subtract_index_ranges(prior_ranges, new_ranges) if prior_ranges and new_ranges else []
        )
        if remaining_ranges == prior_ranges and prior_ranges:
            continue  # no slot in common: the prior span is untouched
        if remaining_ranges:
            plan.overwritten_by_group.setdefault(prior_group, []).extend(prior_ranges)
            plan.trims[str(prior_span.key)] = (record, remaining_ranges)
        else:
            plan.replaced_span_keys.append(str(prior_span.key))
        plan.replaces_by_group.setdefault(prior_group, []).extend(prior_ranges)

    for groups in (plan.overwritten_by_group, plan.replaces_by_group):
        for group, ranges in groups.items():
            groups[group] = _merge_index_ranges(ranges)
    return plan


def _record_replacement_metadata_for_existing_spans(
    chunk_manager: ChunkManager,
    *,
    product: str,
    run_id: str,
    plan: _ReplacementPlan,
) -> bool:
    """Record again, with what they do to prior spans, the spans recorded per batch.

    Each active span of the run in a group whose prior spans it replaces or trims gets the
    slots it overwrites and the whole slots of those prior spans, before the run ends. A
    span an earlier plan recorded so loses what this plan no longer says.
    """
    # Every active span this run recorded so far: the run is not complete yet.
    current_run_spans = chunk_manager.repo.own_run_spans(product=product, run_id=run_id)
    recorded = False
    for span in current_run_spans:
        span_meta = dict(span.meta or {})
        if span_meta.get("run_id") != run_id:
            continue  # a copy of a prior span this run trims, not a span of the run
        group = str(span_meta.get("group", "") or "")
        if group not in plan.replaces_by_group and REPLACES_INDEX_RANGES not in span_meta:
            continue
        span_meta.pop(REPLACES_INDEX_RANGES, None)
        span_meta.pop("overwrites_index_ranges", None)
        payload = span.record.get("span") if isinstance(span.record, dict) else None
        spec: dict[str, Any] = payload if isinstance(payload, dict) else {}
        ranges = _span_index_ranges(span)
        span_meta.update(plan.span_meta(group, ranges))
        chunk_manager.record_span(
            product=product,
            run_id=run_id,
            batch_id=str(span_meta.get("batch_id", "single") or "single"),
            group=group,
            status="active",
            coverage=SpanCoverage(
                group=group,
                arrays=list(spec.get("arrays") or []),
                time_index_ranges=spec.get("time_index_ranges"),
                aligned=bool(spec.get("aligned", True)),
                state_array=spec.get("state_array"),
                state_deleted_value=int(spec.get("state_deleted_value", 2)),
                time_min=span_meta.get("time_min"),
                time_max=span_meta.get("time_max"),
                region_spec=spec.get("region_spec"),
                write_strategy=spec.get("write_strategy"),
                time_dim_name=spec.get("time_dim_name"),
                chunk_len_used=spec.get("chunk_len_used"),
            ),
            meta=span_meta,
        )
        recorded = True
    return recorded


def _span_index_ranges(span: Any) -> list[list[int]]:
    record = span.record if isinstance(getattr(span, "record", None), dict) else {}
    payload = record.get("span") if isinstance(record, dict) else None
    if not isinstance(payload, dict):
        return []
    return _normalize_index_ranges(payload.get("time_index_ranges"))


def _coverage_from_nested_mapping(metrics: Any, *, key: str = "coverage") -> Any | None:
    """Locate span coverage in a metrics mapping.

    Checks the batch-level top-level ``key`` first, then the run-level
    ``zarr.<key>`` / ``pipeline.<key>`` nested locations that
    `merge_batch_metrics` and the pipeline summary populate. Works for
    both plain dicts and the mapping-compatible `ResultMetrics`.
    """
    coverage = metrics.get(key)
    if coverage:
        return coverage
    for nested_key in ("zarr", "pipeline"):
        candidate = metrics.get(nested_key)
        if isinstance(candidate, dict):
            nested = candidate.get(key)
            if nested:
                return nested
    return None


def _span_coverage_from_metrics(
    metrics: ResultMetrics | dict[str, Any] | None,
    *,
    key: str = "coverage",
    logger: logging.Logger | None = None,
    context: str = "batch",
) -> list[SpanCoverage] | None:
    """Extract SpanCoverage objects from typed result metrics.

    Args:
        metrics: Batch- or run-level metrics.
        key: Metrics key holding the coverage list; ``"coverage"`` for
            committed spans, ``"failed_coverage"`` for the slots a failed
            append batch touched.
        logger: Receives a debug line when no coverage is present.
        context: Names the caller in that debug line.

    Returns:
        The coverage entries as `SpanCoverage`, or ``None`` when absent.
    """
    coverage: Any | None = None
    if metrics is None:
        coverage = None
    elif isinstance(metrics, ResultMetrics):
        if key == "coverage":
            coverage = metrics.pipeline.coverage if metrics.pipeline else None
        if not coverage:
            # Run-level aggregation (merge_batch_metrics) stores coverage under
            # ``metrics["zarr"]["coverage"]``; the typed ``pipeline.coverage``
            # only carries per-batch coverage and is empty for run-level metrics
            # (the pipeline field holds the run summary, which has no coverage).
            # Fall back to the nested location so run registration sees it.
            coverage = _coverage_from_nested_mapping(metrics, key=key)
    elif isinstance(metrics, dict):
        coverage = _coverage_from_nested_mapping(metrics, key=key)

    if not coverage:
        if logger:
            logger.debug(
                "No span coverage present in metrics during %s.",
                context,
            )
        return None

    spans: list[SpanCoverage] = []
    for item in coverage:
        if isinstance(item, SpanCoverage):
            spans.append(item)
        elif isinstance(item, dict) and "group" in item:
            spans.append(
                SpanCoverage(
                    group=item["group"],
                    arrays=list(item.get("arrays", [])),
                    time_index_ranges=(
                        list(item["time_index_ranges"]) if "time_index_ranges" in item else None
                    ),
                    aligned=bool(item.get("aligned", True)),
                    state_array=item.get("state_array"),
                    state_deleted_value=int(item.get("state_deleted_value", 2)),
                    time_min=item.get("time_min"),
                    time_max=item.get("time_max"),
                    region_spec=item.get("region_spec"),
                    write_strategy=item.get("write_strategy"),
                    time_dim_name=item.get("time_dim_name"),
                    chunk_len_used=item.get("chunk_len_used"),
                )
            )
    if spans:
        return spans

    if logger:
        logger.debug(
            "Coverage payload during %s contained no usable span records.",
            context,
        )
    return None
