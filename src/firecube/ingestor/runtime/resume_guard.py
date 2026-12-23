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

"""Resume/overwrite safety guard based on ChunkManager manifests (optional Zarr validation)."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

from firecube.core.controlplane._run_state import RunState, describe_damage
from firecube.core.controlplane.repo import MarkedAttempt
from firecube.core.controlplane.types import scopes_meet
from firecube.core.errors import (
    ControlPlaneCorruptionError,
    Message,
    Operation,
    Param,
    Placeholder,
    PluginOption,
)
from firecube.core.observability.metrics import ResumeGuardMetrics, resume_guard_span
from firecube.core.zarr.validation import validate_group_with_fs
from firecube.ingestor.errors import RangeOverlapError, ResumeConflictError
from firecube.ingestor.runtime.resume_types import ResumeDecision, ResumeVerdict

# The plugin options a refusal tells the operator to set.
_RESUME_EXISTING = PluginOption("resume_existing", "true")
_FORCE_REINGEST = PluginOption("force_reingest", "true")
_VALIDATE_ZARR = PluginOption("validate_zarr", "true")


def _ranges_overlap_inclusive_vs_halfopen(
    inclusive: tuple[int, int], halfopen: tuple[int, int]
) -> bool:
    """Check if INCLUSIVE [a, b] overlaps HALF-OPEN [c, d).

    Boundary cases:
    - [0, 9] vs [10, 20)  → DISJOINT (0 < 20 AND 10 <= 9 → False)
    - [0, 10] vs [10, 20) → OVERLAP  (0 < 20 AND 10 <= 10 → True)
    - [10, 20] vs [0, 10) → DISJOINT (10 < 10 → False)
    - [9, 20] vs [0, 10)  → OVERLAP  (9 < 10 AND 0 <= 20 → True)
    """
    inc_start, inc_end = inclusive
    ho_start, ho_end = halfopen
    return inc_start < ho_end and ho_start <= inc_end


def _span_batch_id(span: Any) -> str:
    meta = getattr(span, "meta", None) or {}
    if isinstance(meta, dict):
        batch_id = meta.get("batch_id")
        if batch_id:
            return str(batch_id)
    return str(getattr(span, "key", "unknown") or "unknown")


def _summarise_span_batches(spans: Sequence[Any], *, limit: int = 8) -> str:
    batch_ids = [_span_batch_id(span) for span in spans]
    shown = ", ".join(batch_ids[:limit])
    if len(batch_ids) > limit:
        shown = f"{shown}, ..."
    return shown or "unknown"


@dataclass(slots=True)
class ResumeGuard:
    """Enforce resume / overwrite safety before an ingest run starts.

    Decision matrix (evaluated in order):

    ┌──────────────────────────┬─────────────────┬───────────────┬─────────────────────┐
    │ non-terminal run exists  │ force_reingest  │ resume_exist. │ outcome             │
    ├──────────────────────────┼─────────────────┼───────────────┼─────────────────────┤
    │ True, live or damaged    │ any             │ any           │ BLOCK_STALE_RUN     │
    │ (its scope meets ours)   │                 │               │                     │
    │ True, all stale          │ True            │ any           │ continue (overwrite)│
    │ True, stale, same range  │ False           │ True          │ continue (resume)   │
    │ True, stale, overlapping │ False           │ any           │ BLOCK_STALE_RUN     │
    │ (except a ranged request │                 │               │                     │
    │ beside a stale run       │                 │               │                     │
    │ without a range)         │                 │               │                     │
    │ False                    │ False           │ False         │ RuntimeError(conf.) │
    │ False                    │ False           │ True          │ continue (resume)   │
    │ False                    │ True            │ any           │ continue (overwrite)│
    └──────────────────────────┴─────────────────┴───────────────┴─────────────────────┘

    A run is live when its attempt marker is fresh. Force skips a stale run, never a live or
    damaged one. The refusal names the run and the time its marker turns stale. A slot-range
    run is also admitted beside runs with another group or a disjoint range, and beside a stale
    non-range run. ``resume_existing`` admits a same-range run only when that run is stale.

    With a slot range, a completed span inside it refuses the run unless
    ``force_reingest`` or ``resume_existing`` is set; a resume skips those slots.

    When ``validate_zarr=true`` is also set, ``_run_optional_validation`` is
    called to check whether the Zarr store actually contains chunks matching
    the manifest.  This can be slow on large stores and should be reserved for
    debugging or post-incident analysis. A call with ``inspect_storage=False``
    skips that inspection and makes the same decisions.

    Slice matching: if a plugin declares ``slice_meta_keys`` (e.g.
    ``["msg_region", "forecast_horizons"]``), the guard compares those values
    against existing span records to narrow conflicts to the same logical slice
    rather than the entire product.  Records that lack those keys are treated
    conservatively as potential conflicts.
    """

    plugin_name: str
    chunk_manager: Any
    log: logging.Logger
    slice_meta_keys: Sequence[str]
    time_dim_name: str = "timestamp"
    last_metrics: ResumeGuardMetrics | None = None

    def _log_decision(self, decision: ResumeDecision) -> None:
        self.log.debug("Resume decision: %s — %s", decision.verdict.value, decision.reason)

    def enforce(
        self,
        *,
        ctx: Any,
        product: str,
        slice_meta: dict[str, Any] | None = None,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
        validation_group: str | None = None,
        inspect_storage: bool = True,
    ) -> None:
        """Refuse the run, or let it proceed, from a fresh read of the control plane.

        Each call opens its own read scope, so a second call answers from the store, not
        from the first call's reads.

        Args:
            ctx: The run's context; its options name `resume_existing`, `force_reingest`
                and `validate_zarr`.
            product: The product name.
            slice_meta: The run's slice values, compared with the slice keys of span records.
            slot_range: The run's half-open slot range, or None.
            slot_group: The run's slot group, or None.
            validation_group: The group that `validate_zarr` inspects when no option names one.
            inspect_storage: False skips the `validate_zarr` inspection of the data store;
                every decision stays the same.

        Raises:
            ResumeConflictError: The run conflicts with an unfinished run or recorded spans.
            ControlPlaneCorruptionError: A run of the product cannot be read.
        """
        with resume_guard_span() as metrics:
            try:
                with self.chunk_manager.history_read_scope():
                    self._enforce(
                        ctx=ctx,
                        product=product,
                        slice_meta=slice_meta,
                        slot_range=slot_range,
                        slot_group=slot_group,
                        validation_group=validation_group,
                        inspect_storage=inspect_storage,
                        metrics=metrics,
                    )
            finally:
                self.last_metrics = metrics
        self.log.info(
            "resume-guard: duration=%.4fs runs_enumerated=%d spans_scanned=%d product=%s",
            metrics.enforce_duration_s,
            metrics.runs_enumerated,
            metrics.spans_scanned,
            product,
        )

    def _record_runs_enumerated(self, *, product: str, metrics: ResumeGuardMetrics) -> None:
        """Add the run entries the guard read through the cache, defensively.

        Tolerates MagicMock chunk_managers in existing tests. The unfinished-run question
        reads outside the cache and counts the runs it returns itself.
        """
        repo = getattr(self.chunk_manager, "repo", None)
        cache = getattr(repo, "_run_entries_cache", None) if repo is not None else None
        if cache is None or not hasattr(cache, "entries_by_product"):
            return
        try:
            entries = cache.entries_by_product.get(product, [])
        except (AttributeError, TypeError):
            return
        if isinstance(entries, list):
            metrics.runs_enumerated += len(entries)

    def _enforce(
        self,
        *,
        ctx: Any,
        product: str,
        slice_meta: dict[str, Any] | None = None,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
        validation_group: str | None = None,
        inspect_storage: bool = True,
        metrics: ResumeGuardMetrics,
    ) -> None:
        resume_existing = bool(ctx.option("resume_existing", False))
        # Without the inspection a refusal keeps its decision and gives the plain text.
        validate_zarr = inspect_storage and bool(ctx.option("validate_zarr", False))
        force_reingest = bool(getattr(ctx, "force_reingest", False)) or bool(
            ctx.option("force_reingest", False)
        )

        slice_meta = dict(slice_meta or {})
        self._check_time_coord_seal(product=product, slot_group=slot_group)

        try:
            self._check_non_terminal_runs(
                product=product,
                force_reingest=force_reingest,
                resume_existing=resume_existing,
                slot_range=slot_range,
                new_slot_group=slot_group,
                upgrade=getattr(getattr(ctx, "execution", None), "dry_run", False) is not True,
                metrics=metrics,
            )
        except ResumeConflictError:
            self._log_decision(
                ResumeDecision(
                    verdict=ResumeVerdict.BLOCK_STALE_RUN,
                    reason="Non-terminal run(s) exist",
                )
            )
            raise
        finally:
            self._record_runs_enumerated(product=product, metrics=metrics)

        # Slot-range-aware completed-span check (split bypass).
        # When slot_range is set, the new pod uses group+range-aware overlap instead of
        # the broad legacy check below (which treats ANY plugin span as a conflict and
        # incorrectly blocks disjoint slot-range pods). Under resume_existing the write
        # path skips the slots complete runs wrote, so an overlap is no conflict.
        if slot_range is not None:
            if not force_reingest and not resume_existing:
                metrics.spans_scanned = self._check_completed_spans_for_slot_overlap(
                    product=product,
                    slot_range=slot_range,
                    slot_group=slot_group,
                )
            self._log_decision(
                ResumeDecision(
                    verdict=ResumeVerdict.PROCEED_FRESH,
                    reason="Slot-range mode: completed-span overlap check passed "
                    "(or bypassed via force_reingest or resume_existing)",
                )
            )
            return  # CRITICAL: Skip legacy broad completed-span check below

        # Below: legacy/single-pod path (slot_range is None)
        # Without slice keys and validation, every outcome of the span read is a proceed,
        # so the read decides nothing and is skipped.
        if not self.slice_meta_keys and not validate_zarr and (force_reingest or resume_existing):
            reason = (
                "append (overwrite in place): force_reingest=True; span read skipped"
                if force_reingest
                else "append (skip existing timestamps): resume_existing=True; span read skipped"
            )
            self._log_decision(ResumeDecision(verdict=ResumeVerdict.PROCEED_RESUME, reason=reason))
            return

        plugin_filter = {"plugin": self.plugin_name}
        run_time_min = slice_meta.get("time_min")
        run_time_max = slice_meta.get("time_max")

        if run_time_min and run_time_max:
            # The overlap query is a subset of the full one, so one listing serves both.
            all_plugin_spans = self.chunk_manager.list_spans(
                product=product,
                chunk_type="span",
                include_replaced=False,
                meta=plugin_filter,
            )
            overlaps = self.chunk_manager.repo._meta_time_overlaps
            existing_records = [
                span
                for span in all_plugin_spans
                if overlaps(getattr(span, "meta", None), run_time_min, run_time_max)
            ]
            for span in all_plugin_spans:
                meta = getattr(span, "meta", None) or {}
                if (
                    "time_min" not in meta
                    and "time_max" not in meta
                    and not overlaps(meta, run_time_min, run_time_max)
                ):
                    existing_records.append(span)
        else:
            existing_records = list(
                self.chunk_manager.list_spans(
                    product=product,
                    chunk_type="span",
                    include_replaced=False,
                    meta=plugin_filter,
                )
            )

        metrics.spans_scanned = len(existing_records)

        failed_keys: set[Any] = set()
        if not force_reingest and not resume_existing:
            failed_run_spans = self._active_failed_run_spans(
                product=product,
                plugin_filter=plugin_filter,
                time_overlaps=(run_time_min, run_time_max)
                if run_time_min and run_time_max
                else None,
            )
            if failed_run_spans:
                failed_keys = {getattr(span, "key", None) for span in failed_run_spans}
                existing_keys = {getattr(span, "key", None) for span in existing_records}
                for span in failed_run_spans:
                    if getattr(span, "key", None) not in existing_keys:
                        existing_records.append(span)
                metrics.spans_scanned = len(existing_records)

        if self.slice_meta_keys and not (run_time_min and run_time_max):
            missing_ctx_keys = [k for k in self.slice_meta_keys if k not in slice_meta]
            if missing_ctx_keys and existing_records:
                raise ResumeConflictError(
                    Message(
                        "Existing entries for product '{product}' (plugin={plugin}) detected but "
                        "this run is missing slice options needed for safe matching: {missing}. "
                        "Provide those options to enable safe slice matching, or rerun with "
                        "{resume} / {force} "
                        "(optionally {validate} to inspect storage; may be slow).",
                        product=product,
                        plugin=self.plugin_name,
                        missing=missing_ctx_keys,
                        resume=_RESUME_EXISTING,
                        force=_FORCE_REINGEST,
                        validate=_VALIDATE_ZARR,
                    )
                )

            comparable: list[Any] = []
            unknown: list[Any] = []
            matching: list[Any] = []

            for rec in existing_records:
                meta = getattr(rec, "meta", None)
                if not isinstance(meta, dict):
                    unknown.append(rec)
                    continue

                if all(k in meta for k in self.slice_meta_keys):
                    comparable.append(rec)
                    if all(meta.get(k) == slice_meta.get(k) for k in self.slice_meta_keys):
                        matching.append(rec)
                else:
                    unknown.append(rec)

            # Exact slice match is a conflict.
            if matching:
                existing_records = matching
            elif unknown:
                # Legacy entries exist without full slice meta; be conservative.
                existing_records = unknown
            else:
                existing_records = []

        if not existing_records:
            self._log_decision(
                ResumeDecision(
                    verdict=ResumeVerdict.PROCEED_FRESH,
                    reason="No existing spans",
                )
            )
            return

        if force_reingest:
            if validate_zarr:
                self._run_optional_validation(
                    ctx=ctx,
                    product=product,
                    validation_group=validation_group,
                    warn_only=True,
                )
            self._log_decision(
                ResumeDecision(
                    verdict=ResumeVerdict.PROCEED_RESUME,
                    reason="append (overwrite in place): force_reingest=True",
                )
            )
            return

        if resume_existing:
            if validate_zarr:
                self._run_optional_validation(
                    ctx=ctx,
                    product=product,
                    validation_group=validation_group,
                    warn_only=True,
                )
            self._log_decision(
                ResumeDecision(
                    verdict=ResumeVerdict.PROCEED_RESUME,
                    reason="append (skip existing timestamps): resume_existing=True",
                )
            )
            return

        failed_conflicts = [
            span for span in existing_records if getattr(span, "key", None) in failed_keys
        ]
        if failed_conflicts:
            failed_run_id = self._failed_run_id_for_span(failed_conflicts[0])
            span_summary = _summarise_span_batches(failed_conflicts)
            self._log_decision(
                ResumeDecision(
                    verdict=ResumeVerdict.BLOCK_CONFLICT,
                    reason="Failed-run spans exist, no resume flag",
                )
            )
            # A Parquet run takes neither option: name what it can do instead.
            if getattr(ctx, "output_format", None) == "parquet":
                raise ResumeConflictError(
                    Message(
                        "Pipeline run {run_id!r} failed and left {count} part(s) in product "
                        "'{product}' (batches: {batches}). A Parquet product takes one run, so "
                        "this run is refused. Ingest into a fresh target; remove the failed "
                        "run's parts when they are not needed.",
                        run_id=failed_run_id,
                        count=len(failed_conflicts),
                        batches=span_summary,
                        product=product,
                        plugin=self.plugin_name,
                    )
                )
            raise ResumeConflictError(
                Message(
                    "Pipeline run {run_id!r} left {count} succeeded span(s) in the store "
                    "(batches: {batches}). "
                    "A plain re-run is refused while spans from a failed run exist. "
                    "Re-run with {resume} to keep the succeeded batches, "
                    "or {force} to redo them.",
                    run_id=failed_run_id,
                    count=len(failed_conflicts),
                    batches=span_summary,
                    resume=_RESUME_EXISTING,
                    force=_FORCE_REINGEST,
                    product=product,
                    plugin=self.plugin_name,
                )
            )

        if validate_zarr:
            has_chunks = self._run_optional_validation(
                ctx=ctx,
                product=product,
                validation_group=validation_group,
                warn_only=False,
            )
            if has_chunks:
                self._log_decision(
                    ResumeDecision(
                        verdict=ResumeVerdict.BLOCK_CONFLICT,
                        reason="Existing data, no resume flag",
                    )
                )
                raise ResumeConflictError(
                    Message(
                        "Existing entries for product '{product}' (plugin={plugin}) detected. "
                        "Rerun with {resume} to continue, {force} to overwrite.",
                        product=product,
                        plugin=self.plugin_name,
                        resume=_RESUME_EXISTING,
                        force=_FORCE_REINGEST,
                    )
                )
            self._log_decision(
                ResumeDecision(
                    verdict=ResumeVerdict.BLOCK_CONFLICT,
                    reason="Existing data, no resume flag",
                )
            )
            raise ResumeConflictError(
                Message(
                    "Manifest entries for product '{product}' (plugin={plugin}) exist but no "
                    "chunks were found. Consider scrubbing or rerun with {force} to overwrite.",
                    product=product,
                    plugin=self.plugin_name,
                    force=_FORCE_REINGEST,
                )
            )

        self._log_decision(
            ResumeDecision(
                verdict=ResumeVerdict.BLOCK_CONFLICT,
                reason="Existing data, no resume flag",
            )
        )
        if getattr(ctx, "output_format", None) == "parquet":
            raise ResumeConflictError(
                Message(
                    "Existing entries for product '{product}' (plugin={plugin}) detected. "
                    "A Parquet product takes one run; ingest into a fresh target.",
                    product=product,
                    plugin=self.plugin_name,
                )
            )
        raise ResumeConflictError(
            Message(
                "Existing entries for product '{product}' (plugin={plugin}) detected. "
                "Rerun with {resume} to continue, or {force} to overwrite. "
                "Use {validate} to inspect storage (may be slow).",
                product=product,
                plugin=self.plugin_name,
                resume=_RESUME_EXISTING,
                force=_FORCE_REINGEST,
                validate=_VALIDATE_ZARR,
            )
        )

    def _check_time_coord_seal(self, *, product: str, slot_group: str | None) -> None:
        """Block ingest when a ConsolidatedTimeCoord WAL event sealed this cube."""

        list_events = getattr(self.chunk_manager, "list_time_coord_consolidations", None)
        if not callable(list_events):
            return
        sealing_events = list(cast(Any, list_events)(product=product))
        if not sealing_events:
            return
        requested_group = slot_group.strip("/") if isinstance(slot_group, str) else None
        if requested_group is None:
            latest = sealing_events[-1]
            group = next(iter(latest.groups), "")
        else:
            matching = [event for event in sealing_events if requested_group in event.groups]
            if not matching:
                return
            latest = matching[-1]
            group = requested_group
        target = self.chunk_manager.get_product_root(product).rstrip("/")
        group_suffix = f"/{group}" if group else ""
        raise ResumeConflictError(
            f"Cube {target}{group_suffix} is sealed "
            f"(consolidated at {latest.timestamp_iso}). Further ingest is blocked."
        )

    def _failed_run_ids(self, *, product: str) -> set[str]:
        failed_runs = self.chunk_manager.list_runs(product=product, status=RunState.FAILED)
        if not failed_runs:
            return set()
        return {str(getattr(run, "run_id", "") or "") for run in failed_runs}

    def _active_failed_run_spans(
        self,
        *,
        product: str,
        plugin_filter: dict[str, Any],
        time_overlaps: tuple[Any, Any] | None = None,
    ) -> list[Any]:
        """Return the active spans of the product's failed runs that `plugin_filter` admits.

        The history is read only when a failed run may have left spans.
        """
        if not self.chunk_manager.failed_runs_may_hold_spans(product=product):
            return []
        failed_run_ids = self._failed_run_ids(product=product)
        if not failed_run_ids:
            return []
        kwargs: dict[str, Any] = {
            "product": product,
            "chunk_type": "span",
            "status": "active",
            "include_replaced": True,
            "meta": plugin_filter,
        }
        if time_overlaps is not None:
            kwargs["time_overlaps"] = time_overlaps
        spans = self.chunk_manager.list_spans(**kwargs)
        return [span for span in spans if self._failed_run_id_for_span(span) in failed_run_ids]

    def _failed_run_id_for_span(self, span: Any) -> str:
        meta = getattr(span, "meta", None) or {}
        if isinstance(meta, dict):
            return str(meta.get("run_id", "unknown") or "unknown")
        return "unknown"

    def _check_non_terminal_runs(
        self,
        *,
        product: str,
        force_reingest: bool,
        resume_existing: bool = False,
        slot_range: tuple[int, int] | None = None,
        new_slot_group: str | None = None,
        upgrade: bool = False,
        metrics: ResumeGuardMetrics | None = None,
    ) -> None:
        """Block if any conflicting non-terminal runs exist for this product+plugin.

        Asks the one unfinished-run question. With `upgrade`, an unmarked store is marked on
        the way; a dry run passes False and writes nothing.

        Raises:
            ControlPlaneCorruptionError: A run of the product cannot be read.
        """
        found = self.chunk_manager.unfinished_runs(product=product, upgrade=upgrade)
        non_terminal, unreadable = found.runs, found.unreadable
        if unreadable:
            listed = ", ".join(f"{run_id} ({error})" for run_id, error in unreadable)
            raise ControlPlaneCorruptionError(f"runs of product {product} cannot be read: {listed}")
        if metrics is not None:
            metrics.runs_enumerated += len(non_terminal)
        if not non_terminal:
            return
        product_uri = self.chunk_manager.get_product_root(product)
        overrides = force_reingest or resume_existing

        def abandon_cmd_for(run: Any, *, stale_lifts: bool = False) -> Message:
            """Return the abandon command; under an option, add the sweep and the stale time.

            `stale_lifts` is True when the refusing branch admits the run once it is stale.
            """
            if not overrides or run.is_damaged:
                return Message(
                    "{abandon}\nAbandoning the run also releases the write claims it alone owns.",
                    abandon=Operation(
                        "abandon_run",
                        target=product_uri,
                        run_id=run.run_id,
                        reason=Placeholder('"<reason>"'),
                        yes_i_really_mean_it=True,
                    ),
                    product_uri=product_uri,
                )
            when = datetime.fromtimestamp(run.updated_at + run.stale_threshold_s, UTC).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            template = "{abandon}, or {sweep}"
            if not run.stale:
                template += " once the marker is stale"
            template += "\nAbandoning the run also releases the write claims it alone owns."
            if not run.stale:
                template += (
                    "\nRun {run_id!r} is live: its marker turns stale {stale_s} s after its last "
                    "heartbeat, at {when} UTC."
                )
                if stale_lifts:
                    template += " A stale run no longer blocks this option."
            return Message(
                template,
                abandon=Operation(
                    "abandon_run",
                    target=product_uri,
                    run_id=run.run_id,
                    reason=Placeholder('"<reason>"'),
                    yes_i_really_mean_it=True,
                ),
                run_id=run.run_id,
                stale_s=run.stale_threshold_s,
                when=when,
                sweep=Operation(
                    "abandon_run",
                    target=product_uri,
                    all_stale=True,
                    reason=Placeholder('"<reason>"'),
                    yes_i_really_mean_it=True,
                ),
                product_uri=product_uri,
            )

        def blocked(run: Any, error: ResumeConflictError) -> ResumeConflictError:
            """Return `error`, or the refusal that names the entry that ended the run's attempt."""
            marked = self.chunk_manager.marked_attempt(product=product, run_id=run.run_id)
            if not isinstance(marked, MarkedAttempt):
                return error
            when = datetime.fromtimestamp(marked.stale_after, UTC).strftime("%Y-%m-%d %H:%M:%S")
            return type(error)(
                Message(
                    "Run {run_id!r} of product '{product}' is {state} as ledger entry {entry}. "
                    "Its attempt marker has not been removed: the process that wrote the entry "
                    "has not finished its cleanup, or stopped before it. The marker is stale "
                    "{stale_s} s after its last heartbeat, at {when} UTC. From then on, this "
                    "command finishes the run's records, removes the marker and releases the "
                    "claims the run alone owns:\n  {sweep}\nThen run the ingest again.",
                    run_id=run.run_id,
                    product=product,
                    state=marked.state,
                    entry=marked.entry,
                    stale_s=marked.stale_after_s,
                    when=when,
                    sweep=Operation(
                        "abandon_run",
                        target=product_uri,
                        all_stale=True,
                        reason=Placeholder('"<reason>"'),
                        yes_i_really_mean_it=True,
                    ),
                    product_uri=product_uri,
                    plugin=self.plugin_name,
                    group=new_slot_group,
                    slot_window=slot_range,
                )
            )

        for run in non_terminal:
            # A damaged record's slot range, group and age cannot be trusted, so it always blocks.
            if run.is_damaged:
                raise ResumeConflictError(
                    Message(
                        "Run {run_id!r} of product '{product}' is damaged: {damage}. "
                        "Abandon it first:\n  {abandon}",
                        run_id=run.run_id,
                        product=product,
                        damage=describe_damage(run.error),
                        abandon=abandon_cmd_for(run),
                        product_uri=product_uri,
                        plugin=self.plugin_name,
                        group=new_slot_group,
                        slot_window=slot_range,
                    )
                )

            # Force overrides history, never a live owner: it skips only a stale run.
            if force_reingest and run.stale:
                self.log.warning(
                    "Run %s for product=%s is stale; force_reingest=true skips it.",
                    run.run_id,
                    product,
                )
                continue

            existing_slot_range = run.slot_range

            if slot_range is not None and existing_slot_range is None:
                if run.stale:
                    self.log.info(
                        "Non-range run %s for product=%s is stale; allowing range invocation.",
                        run.run_id,
                        product,
                    )
                    continue
                raise blocked(
                    run,
                    ResumeConflictError(
                        Message(
                            "Non-range run {run_id!r} is active for product '{product}'. "
                            "Abandon it first to start a slot-range parallel run:\n  {abandon}",
                            run_id=run.run_id,
                            product=product,
                            abandon=abandon_cmd_for(run, stale_lifts=True),
                            product_uri=product_uri,
                            plugin=self.plugin_name,
                            group=new_slot_group,
                            slot_window=slot_range,
                        )
                    ),
                )

            if slot_range is not None and existing_slot_range is not None:
                existing_slot_group = getattr(run, "slot_group", None)
                if not scopes_meet(
                    existing_slot_range, existing_slot_group, slot_range, new_slot_group
                ):
                    self.log.info(
                        "Active run %s (slot_group=%s, slot_range=%s) does not meet new run "
                        "(slot_group=%s, slot_range=%s); allowing.",
                        run.run_id,
                        existing_slot_group,
                        existing_slot_range,
                        new_slot_group,
                        slot_range,
                    )
                    continue
                if existing_slot_range == slot_range:
                    if resume_existing and run.stale:
                        self.log.warning(
                            "Resuming stale run %s with same slot_range=%s for product=%s.",
                            run.run_id,
                            slot_range,
                            product,
                        )
                        continue
                    raise blocked(
                        run,
                        ResumeConflictError(
                            Message(
                                "Run {run_id!r} with same slot_range={slot_window} is active "
                                "for product '{product}'. "
                                + (
                                    "A live run cannot be resumed or overwritten. Abandon it:"
                                    if overrides
                                    else "Resume with {resume} or abandon:"
                                    if run.stale
                                    else "Wait for it to end, or abandon it:"
                                )
                                + "\n  {abandon}",
                                run_id=run.run_id,
                                slot_window=slot_range,
                                product=product,
                                resume=_RESUME_EXISTING,
                                abandon=abandon_cmd_for(run, stale_lifts=True),
                                product_uri=product_uri,
                                plugin=self.plugin_name,
                                group=new_slot_group,
                            )
                        ),
                    )
                raise blocked(
                    run,
                    RangeOverlapError(
                        Message(
                            "Run {run_id!r} with slot_range={existing} overlaps "
                            "new slot_range={slot_window} for product '{product}'. "
                            "Overlapping ranges risk Zarr chunk corruption. "
                            "Abandon the conflicting run first:\n  {abandon}",
                            run_id=run.run_id,
                            existing=existing_slot_range,
                            slot_window=slot_range,
                            product=product,
                            abandon=abandon_cmd_for(run, stale_lifts=force_reingest),
                            product_uri=product_uri,
                            plugin=self.plugin_name,
                            group=new_slot_group,
                        )
                    ),
                )

            raise blocked(
                run,
                ResumeConflictError(
                    Message(
                        "Non-terminal run(s) [{run_id}] exist for product '{product}'. "
                        "Abandon them first:\n  {abandon}",
                        run_id=run.run_id,
                        product=product,
                        abandon=abandon_cmd_for(run, stale_lifts=force_reingest),
                        product_uri=product_uri,
                        plugin=self.plugin_name,
                        group=new_slot_group,
                        slot_window=slot_range,
                    )
                ),
            )

    def _check_completed_spans_for_slot_overlap(
        self,
        *,
        product: str,
        slot_range: tuple[int, int],
        slot_group: str | None,
    ) -> int:
        """Block if any completed span overlaps the pod's slot_range within slot_group.

        Uses inclusive [start, end] vs half-open [start, end) overlap formula.
        Group-aware: when slot_group is set, only considers spans for that group.
        Returns the number of completed spans examined (for telemetry).
        """
        completed_spans = self.chunk_manager.list_spans(
            product=product,
            chunk_type="span",
            include_replaced=False,
            meta={"plugin": self.plugin_name},
        )
        overlapping = []
        for span in completed_spans:
            if not isinstance(getattr(span, "record", None), dict):
                continue
            span_payload = span.record.get("span") or {}
            if not isinstance(span_payload, dict):
                continue
            span_group = (getattr(span, "meta", None) or {}).get("group")
            # Group-aware: if slot_group set, only check spans for same group;
            # if slot_group is None (covers all groups), check all spans.
            if slot_group is not None and span_group is not None and span_group != slot_group:
                continue
            time_index_ranges = span_payload.get("time_index_ranges") or []
            for range_entry in time_index_ranges:
                if len(range_entry) < 2:
                    continue
                range_start, range_end = int(range_entry[0]), int(range_entry[1])
                if _ranges_overlap_inclusive_vs_halfopen((range_start, range_end), slot_range):
                    overlapping.append(
                        (getattr(span, "key", None), span_group, [range_start, range_end])
                    )
                    break
        if overlapping:
            raise ResumeConflictError(
                Message(
                    "Completed spans overlap new slot_range={slot_window} "
                    "(slot_group={group!r}) for product '{product}'. "
                    "Overlapping: {overlapping}{more}. "
                    "Rerun with {resume} to skip the written slots, {force} to overwrite "
                    "them, or pass a disjoint {slot_start}/{slot_end} range.",
                    slot_window=slot_range,
                    group=slot_group,
                    product=product,
                    overlapping=overlapping[:5],
                    more="..." if len(overlapping) > 5 else "",
                    resume=_RESUME_EXISTING,
                    force=_FORCE_REINGEST,
                    slot_start=Param("slot_start"),
                    slot_end=Param("slot_end"),
                    plugin=self.plugin_name,
                )
            )
        return len(completed_spans)

    def _run_optional_validation(
        self,
        *,
        ctx: Any,
        product: str,
        validation_group: str | None,
        warn_only: bool,
    ) -> bool:
        """Probe the Zarr store to check whether chunks actually exist.

        Returns ``True`` if at least one array in the group has written indices
        (``max_index >= 0``), ``False`` otherwise (empty store or error).

        When ``warn_only=True`` (resume or force_reingest path), structural
        issues are logged as warnings but do not block execution.
        When ``warn_only=False`` (blocked path), the caller uses the return
        value to distinguish "manifest without data" from "manifest with data".
        """
        storage = getattr(ctx, "storage", None)
        output = getattr(storage, "output", None) if storage is not None else None
        if output is None:
            return False

        store_uri = output.product.product_uri

        group = str(ctx.option("validate_zarr_group", "")).strip("/")
        if not group and validation_group:
            group = str(validation_group).strip("/")

        try:
            _timeout_raw = ctx.option("validate_zarr_timeout_s", None)
            _max_chunks_raw = ctx.option("validate_zarr_max_chunks", None)
            _on_timeout = str(ctx.option("validate_zarr_on_timeout", "warn"))
            _timeout_s = float(_timeout_raw) if _timeout_raw is not None else None
            _max_chunks = int(_max_chunks_raw) if _max_chunks_raw is not None else None
            report = validate_group_with_fs(
                output.fs(),
                store_uri,
                group,
                timeout_s=_timeout_s,
                max_chunks=_max_chunks,
                on_timeout=_on_timeout,
                time_dim_name=self.time_dim_name,
            )
            has_chunks = any(v >= 0 for v in report.max_indices.values())
            if warn_only and (report.extra_chunks or report.absent_chunk_indices):
                self.log.warning(
                    "validate_zarr detected structural issues (extra=%d, missing=%d) for product=%s group=%s",
                    len(report.extra_chunks),
                    sum(len(v) for v in report.absent_chunk_indices.values()),
                    product,
                    group or "/",
                )
            return has_chunks
        except Exception as exc:
            self.log.warning(
                "validate_zarr failed for product=%s group=%s: %s",
                product,
                group or "/",
                exc,
            )
            return False
