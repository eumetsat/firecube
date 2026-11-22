# Ideas

Speculative ideas only. Items here are not accepted scope. Promote to [TODO.md](TODO.md) only after the workflow, constraints, and tradeoffs are discussed and the decision is recorded in [DONE.md](DONE.md) with a date.

## Status Tags

- **ACCEPTED-V1** — included in v1 scope, see [DONE.md](DONE.md)
- **REJECTED-V1** — explicitly out, see [DONE.md](DONE.md)
- **DEFERRED-V2+** — plausible, blocked on a prerequisite
- **UNDECIDED** — open for discussion

## Undecided

### §15 Dependency-aware control-plane metadata (pre-native dependent-arrays)

- UNDECIDED

- **Goal:** Capture primary/derived relationships in run/span control-plane records + ChunkManager now, without changing current Zarr physical layout yet.
- **Direction:** Treat this as a control-plane upgrade that paves the way for future dependent-arrays native mode and client adaptation.
- **Current status:** The WAL-backed `.firecube/` control-plane foundation is now in place and documented (`ChunkManager` facade, authoritative WAL under `.firecube/runs/`, derived snapshots, explicit snapshot rebuilds). This item remains open because dependency-aware metadata, queries, and rebuild planning have not been implemented yet.
- **Why now (links to existing items):**
  - Supports **safer resume semantics** (resolved; control-plane-primary `ResumeGuard`, see DONE.md) by making overlap/resume decisions dependency-aware.
  - Extends **meta-aware ChunkManager queries** (resolved; time-range and meta filters shipped, see DONE.md) with dependency filters.
  - Strengthens **control-plane records** (resolved; run/span WAL model shipped, see DONE.md) via role/staleness lifecycle.
  - Improves **time-window maintenance** (resolved; `firecube_timestamp_state` + deletion plans, see DONE.md) with derived-data rebuild targeting.
  - Aligns with **multires as a post-step** (resolved; TODO.md §11 / DONE.md §25) by tracking derived artifact freshness.
  - Adds concrete concurrency checks for **TODO.md §14** around stale/active transitions.
  - De-risks future **TODO.md §5 standards integration** by formalizing dependency metadata shape.
- **Scope (optional for now):**
  - Add dependency metadata fields in span/run `meta` (e.g. `role`, `artifact_kind`, `depends_on`, `staleness`).
  - Add dependency-aware list/filter in ChunkManager/CLI.
  - Add staleness propagation on replace/delete (append-only markers, no manifest rewrite).
  - Add `chunks verify-deps` and `chunks plan-rebuild` commands.
- **Non-goals (for this item):**
  - No native dependent-arrays physical writer yet.
  - No mandatory external client/backend adaptation yet.
  - No breaking schema reset; evolve `v1` with backward-compatible optional fields.

- **Remembered plan (phased, optional):**
  - **Phase A — Safety + interop guardrails (no layout change):**
    - Add dependent-array metadata parser/validator utilities in core Zarr helpers.
    - Add fail-closed write guards when dependency metadata is present but unmanaged.
    - Add read-only CLI inspection/validation commands for dependency metadata.
  - **Phase B — Bridge mode (current layout + explicit dependency control plane):**
    - Keep materialized multires/groups as-is.
    - Record dependency relationships in run/span control-plane metadata (`role`, `artifact_kind`, `depends_on`, `staleness`).
    - Add dependency-aware ChunkManager filters and stale/rebuild planning helpers.
  - **Phase C — Native mode (deferred until client adaptation exists):**
    - Add opt-in experimental native dependent-arrays writer.
    - Enforce strict chunk isolation + coordinated writes + fail-closed behavior.
    - Promote only after cross-repo tests and operational soak.
- **Validation notes (when implemented):**
- Core: `uv run ruff check .`, `uv run pyright`, and `uv run pytest`.
  - External plugin: install local core checkout, then run plugin lint/tests.
  - Runtime smoke: plugin discovery + lightweight ingest path with dependency checks.
- **References discussed:**
  - Dependent arrays proposal: `https://github.com/d-v-b/dependent-arrays`
  - Live TODO anchors: §5, §14, and this item §15. (The other anchors originally listed here — resume semantics, ChunkManager queries, control-plane records, time-window maintenance, multires — are resolved and recorded in DONE.md.)
  - Relevant core modules:
    - `src/firecube/ingestor/runtime/zarr/append.py`
    - `src/firecube/core/controlplane/manager.py`
    - `src/firecube/core/controlplane/repo.py`
    - `src/firecube/ingestor/runtime/recording.py`
    - `src/firecube/cli/zarr/`

### §20.1 Verify the real failure mode first (pod exit)

- UNDECIDED

- Add an integration-style container check that verifies three cases explicitly:
  - `ClickException` path exits non-zero
  - uncaught exception path exits non-zero
  - `SIGTERM` during active ingest eventually terminates the process
- Capture both stdout/stderr and the container exit code so the failure mode is observable instead of inferred.
- Do not assume Firecube itself is printing structured JSON errors on unhandled exceptions until that path is located and verified.

### §20.3 Secondary checks (TPE lifecycle, claim heartbeat threads)

- UNDECIDED

- **ThreadPoolExecutor lifecycle:** verify pipeline worker threads are always unwound by executor context managers during exceptions. Treat this as a lower-priority audit item, not the primary suspect.
- **Claim heartbeat threads:** already use `daemon=True`; keep this verified but do not treat them as the likely blocker unless evidence changes.
- **Other non-daemon threads:** audit all remaining `threading.Thread` creation and require either explicit join or `daemon=True`.

### §20.4 SIGTERM handling (only if diagnosis proves it necessary)

- UNDECIDED

- Verify the current SIGTERM behavior inside the container before adding a custom handler.
- Only add a Firecube-level SIGTERM handler if default Python/Click shutdown is proven insufficient for:
  - flushing logs/telemetry
  - releasing resources promptly
  - returning a correct non-zero termination signal to the orchestrator
- Avoid adding a handler that bypasses normal cleanup or introduces new shutdown races.

### §20.5 Last-resort safeguard (forced-exit watchdog)

- UNDECIDED

- Consider a process-level forced-exit watchdog only if:
  - the real root cause is understood,
  - cleaner shutdown paths are still insufficient, and
  - the container can otherwise hang indefinitely.
- If added, document clearly that it is an emergency fallback because it bypasses normal finalizers.

### Upstream tensogram feature requests (optional, not blockers)

- UNDECIDED

Two enhancement ideas surfaced while diagnosing the archive-restore fidelity bug (TODO §8, "Verified broken today"). Both would simplify firecube's restore path but the bug is fully fixable on our side without them:

- **tensogram-xarray — first-class variable-attrs convention:** the engine consumes `name`/`dim_names` from each `base` entry and passes the remaining keys through wholesale as variable attrs. A sanctioned `attrs` key (applied as actual variable attrs, with everything else ignored) would stop consumers from having to strip their own plumbing keys after decode.
- **tensogram — logical datetime dtype hint:** descriptors only carry numeric dtypes, so every consumer hand-rolls a datetime64→float64 epoch convention at encode and has no marker to invert it at decode. A logical dtype hint (e.g. `datetime64[ns]`) would let the xarray engine round-trip time coordinates natively.

File upstream at `https://github.com/ecmwf/tensogram` if Phase 1 implementation friction justifies it.

### Phase 4 — AppendStrategy parallel ingestion (speculative)

- UNDECIDED

- **Goal:** Extend slot-range parallelism to `GenericZarrIngestor` / `AppendStrategy` plugins.
- **Blocker:** `AppendStrategy` uses a process-local lock and xarray-append semantics. The append cursor is mutable state that cannot be safely shared across pods without a distributed lock or a fundamentally different write model.
- **Possible direction:** Replace the append cursor with a pre-declared time-index mapping (similar to Phase 3's `timestamp_to_ts_index`) and switch `AppendStrategy` to region writes for the parallel path. This would effectively converge `GenericZarrIngestor` toward `DirectZarrIngestor` for the parallel case.
- **Non-goals:** Do not break the existing single-pod `AppendStrategy` path. Any parallel extension must be opt-in.
- **Prerequisite:** Phase 3 (`DirectZarrIngestor` parallelism) must be stable in production before this is considered.

### §21 Promote shared slot-range machinery to core (cross-plugin dedup)

- Idea 2: SUPERSEDED (2026-08-18) - the mixin path was replaced by the `IndexSpec` clean cut. Ideas 1 and 3 remain UNDECIDED.

- **Origin:** Surfaced while reviewing two production parallel-capable plugins.
  Both plugins now opt into
  `SUPPORTS_SLOT_RANGE_PARALLELISM` and independently implement the same generic
  slot-anchor machinery (the data-physics differences are legitimate; the
  *generic* anchor/epoch/shard scaffolding is what's duplicated).
- **Idea 1 — epoch/ISO↔seconds helpers as a shared util.** Both plugins convert
  between ISO timestamps and Unix seconds (one used a private `_epoch.py`,
  since deleted in favour of the new `firecube.core.api` epoch helpers; the other uses
  inline `datetime` math). The core helpers (`iso_to_epoch_s`/`epoch_s_to_iso`/
  `normalize_epoch_iso`) already cover the first; confirm the second adopts them too so
  there's one implementation.
- **Idea 2 — a core `SlotIndexModel` / `SlotRangeSupport` mixin.** Superseded
  by the `IndexSpec` clean cut. The engine now owns `IndexSpec` and `ResolvedIndex`.
  Keep this note only as history for the cross-plugin dedup question.
- **Idea 3 — expose `read_chunk_grid_with_shards` on the public API.** One plugin's
  former `compat.py` hand-read shard layout (a real bug source, now deleted);
  the canonical `firecube.core.zarr.validation.read_chunk_grid_with_shards`
  lives below the public `firecube.core.api` line, so any plugin needing
  shard-aware layout must deep-import it. Promoting it (or having core own
  existing-store compat end-to-end) removes the second shard reader.
- **Status:** Plugin-side cleanup is already done (that plugin deleted `compat.py`/
  `_epoch.py`, made `zarr_schema` pure, added `slot_index_model`). These three
  items are *core-side* promotions, only worth doing if a second/third
  parallel-capable plugin keeps the duplication alive — which is now the case.

### §22 Make `firecube zarr preallocate` usable by cadence-based plugins — RESOLVED (2026-06-25)

- RESOLVED (2026-06-25)

- **Origin:** Trying to pre-size a cadence-based plugin's store for long-horizon parallel
  appends (axis can't grow in parallel mode, so it must be allocated up front).
  `firecube zarr preallocate` is the intended tool but currently does not work
  for that plugin; the working stand-in is ingest-side
  over-allocation (`--option expected_timesteps_per_group`, wrapped in a
  plugin-side ingest script).
- **Gap 1 — preallocate ignores plugin `--option`.** `cli/zarr/_preallocate.py:preallocate`
  coerces `--option` pairs into `IngestContext.options` but never builds/applies
  the plugin's typed `plugin_config` from them (unlike `firecube ingest`). So
  hooks that read `self.plugin_config` (`reference_epoch`,
  `expected_timesteps_per_group`, `product_groups`, `cadence_overrides`) see
  only defaults. Net: epoch/horizon can be supplied **only** via `--input-data`
  day directories, not via `--option`. Fix: configure the ingestor from the
  coerced options before calling `slot_index_model`/`global_expected_time_count`/
  `zarr_schema` (mirror the ingest path).
- **Gap 2 — preallocate creates arrays without their declared attributes.** The
  arrays are allocated with shape/dtype/chunks but not the spec's `attrs` (e.g.
  `units`), so a subsequent `firecube ingest` fails in `verify_array_spec` with
  `SchemaDriftError: attrs['units'] existing=None spec='mm h-1'`. Preallocate
  must write the same attrs the ingest path declares, or the two paths will
  never agree for any plugin that sets variable attributes.
- **Why it matters:** Without these, cadence-based plugins cannot use the
  sanctioned preallocate workflow and must fall back to ingest-side
  over-allocation. Fixing both makes `preallocate` the single clean way to size
  a store before a parallel backfill/append campaign.
- See: DONE.md "firecube zarr preallocate — typed-config and spec-attrs parity" (2026-06-25).

### §F3 Lazy / file-backed payload for `WriteIntent`s

- PROMOTED (2026-07-12) — see TODO.md §F3 for accepted scope, evidence, and design constraints.

### §A — `kind="static"` for `time_indexed=True` arrays (pure-static intent model)

- DEFERRED-V2+

- **Problem:** Plugins wanting a "write-once time-indexed array" must currently use `time_indexed=False` + `kind="static"` as a workaround. The `time_indexed=False` declaration forces an explicit `shape=(N,)` and opts the array out of time-axis preallocation sizing. The TODO §30 union fix (commit 7ff079c) makes this safe: the `time_indexed=False` array is correctly excluded from the time-axis bounds check, and xarray still joins it with `time_indexed=True` data arrays on the shared `time` dim name. Two production callers both work fine today.
- **What a pure model would look like:** `time_indexed=True` + `kind="static"` — "this array IS time-indexed (its size grows with the time horizon), but its values are deterministic and written once". The `firecube_static_written` marker would still gate write-once semantics: marker absent means write and stamp; marker present means replay-or-raise.
- **Why deferred:** The `time_indexed=False` workaround is non-invasive and self-documenting. No third plugin has surfaced the confusion yet, and no OOM or preallocation mismatch has been observed in practice.
- **Trigger conditions (when to revisit):**
  - (a) A third plugin finds the `time_indexed=False` workaround confusing or error-prone, OR
  - (b) Someone wants `time_indexed=True` static arrays to participate in time-axis preallocation sizing (the workaround skips this, which is currently fine), OR
  - (c) A refactor simplifies `IndexedRegionStrategy._dispatch_static_intent` enough that handling the `time_indexed=True + kind="static"` combination becomes a small, standalone change.
- **Architectural shape if pursued:** A small bookkeeping change in `IndexedRegionStrategy._dispatch_static_intent` (`src/firecube/ingestor/runtime/zarr/strategies/indexed_region.py`, lines 334-367) to handle `time_indexed=True + kind="static"` without assuming the array is non-time-indexed. `RegionZarrWriter.write_static` likely needs no change — the write-once marker logic is already array-content-agnostic.
- **Cross-references:** DONE.md entry for "firecube zarr preallocate — typed-config and spec-attrs parity" (2026-06-25).

### §16 — Wave 2: LSM active-run index + completed-slots bitmap for O(range) resume-guard

- UNDECIDED. The active-run markers exist since 2026-11-21. The rest is open.

- **Built (2026-11-22):** The markers `.firecube/active/<run_id>` and the store mark `.firecube/active/_mark.json` exist. The writer takes the order of the structural design below. The run events carry the `schema_version` `v3`. One listing of `.firecube/active/` answers whether the store is marked and which runs are marked. `ChunkManager.unfinished_runs` is that question. The question never creates `.firecube/`. The spec is `docs/reference/control-plane-spec.md`.
- **The mark path (2026-11-22):** The store mark lives in the marker prefix, in the file `active/_mark.json`. An absent prefix and an emptied prefix both read as unmarked, on every driver. The first layout kept the mark in `.firecube/active.json`. On S3, an empty `active/` prefix does not exist, so the listing failed and the question scanned every run record. The mark inside the prefix keeps the prefix non-empty. A marker name escapes a leading `_`, so no marker equals the mark.
- **The cost (measured, moto S3):** An append ingest after 1,000 prior runs sends 4,125 requests on the `fsspec` driver. It sends 4,114 on the `obstore` driver. The same ingest sent 8,133 on `fsspec` before the work of 2026-11-22. At 10 and 100 prior runs, `fsspec` sends 164 and 524, and `obstore` sends 153 and 513. The slope is approximately 4 requests for each prior run. The listing of `active/` does not grow with the size of the completed history. More active or leftover markers can need more LIST requests. The 4 requests are 1 LIST and 3 GET. The measurement counted 3,058 GET and 1,015 LIST at 1,000 runs.
- **Dropped:** Filling the run-entry cache from the full scan. The marker layout makes the question cheap. The cache fill would not lower the 4 requests of each prior run.
- **Left:** (1) The completed-slots bitmap and the span index. (2) A remover for a marker that stays beside a terminal run. It is in `plans/TODO.md`. Neither is built.

- **Goal:** Reduce `ResumeGuard.enforce()` from O(N) to O(range) by adding a derived read-model (per DESIGN §27) that captures active runs and completed slots without depending on full run-directory enumeration. Wave 1 (commit `7847254`) added memoization as a short-term fix; Wave 2 replaces the underlying scan with a purpose-built index.

- **Structural design (LSM-style):**
  - **Active-run marker files** under `.firecube/active/<run_id>` — created BEFORE `EVENT_RUN_STARTED` WAL append, deleted AFTER terminal event append. Ordering ensures the marker overhangs both crash windows (prefer false blockers over missed conflicts).
  - **Completed-slots bitmap:** immutable base per `(group, fixed_slot_block)` rebuilt at snapshot time, plus immutable per-completion delta shards. Sharded by STABLE `(group, fixed_slot_block)` — not pod-assigned ranges — so orchestration replay produces identical index layout.
  - **Write-ordering rules:** prefer false blockers over missed conflicts at every crash window. A marker present with no WAL entry is a safe false-positive; a missing marker with a WAL entry is a missed conflict.
  - **Rebuild-from-WAL protocol:** snapshot compaction rebuilds the base bitmap; delta shards can be discarded after inclusion in the next base.

- **Code sites this design addresses:**
  - `_snapshot.py:138` — second `list_run_entries` call that full-scans the run directory; Wave 2's active-run index eliminates this.
  - `resume_guard.py:405-410` — completed-span check with no slot-range predicate; Wave 2's bitmap replaces the linear scan with a range lookup.

- **Test gaps to cover before accepting:**
  - Crash-window ordering: marker written but no WAL entry yet; WAL terminal written but marker delete failed; delta shard written but WAL append failed.
  - Boundary correctness: adjacent inclusive vs half-open slot ranges in the bitmap.
  - Corruption/missing bitmap fallback: must degrade gracefully to full WAL replay, not silent skip.

- **Blocked on:** Wave 2 planning session confirming schema bump is acceptable and that the active-run marker directory does not conflict with any existing `.firecube/` layout invariants.

- **Cross-links:**
  - DONE.md entry closing Wave 1 (added by T16 of this plan).
  - Wave 1 memoization foundation: commit `7847254` (`perf(resume-guard): memoize run-entry scan`).
  - DESIGN.md §27 (derived read-model doctrine).

- **Related work**: Issue #26 Wave 1.5 (DONE.md 2026-08-25) reduced sweep-time
  enumeration cost in `abandon_stale_runs`, `clear_stale_claims`, and
  `_get_run_entry` via targeted per-run/per-claim reads. The
  `_snapshot.py:136` bullet above and the `resume_guard.py:405-410`
  bitmap remain OPEN — the full remedy for the snapshot cost still
  belongs to this Wave 2 design.

### §17 — Wave 3: terminal run pruning + auto-rebuild triggers

- UNDECIDED / DEFERRED (until Wave 2 lands)

- **Goal:** Bound the growth of `.firecube/runs/` directory count and eliminate manual-rebuild-on-completion friction. Wave 2 makes reads cheap regardless of directory count, but doesn't shrink it. Wave 3 addresses the accumulation problem.

- **Fix 4 — prune terminal run dirs past a cutoff:**
  - Caveat: `_load_history_records` at `_projection.py:182-193` iterates ALL runs to reconstruct `chunks list --include-replaced` history. Pruning breaks that history for pruned generations.
  - Safe options:
    - (a) Prune only `complete` runs (not `failed` or `abandoned`) past the cutoff, accepting replaced-chunk-history loss for that generation.
    - (b) Archive rather than delete: compress and move to `runs-archive/`, preserving history at the cost of a two-tier scan.
  - Decision deferred: neither option is obviously correct without knowing how often `--include-replaced` history is queried in practice.

- **Fix 5 — auto-rebuild snapshot on ingest completion:**
  - Caveat: at K8s scale, "completion" is one pod ending out of potentially hundreds per campaign. Auto-rebuild on every pod exit would thrash and mostly fail (rebuild is blocked by non-terminal runs from concurrent pods).
  - Need either a "quiet period" heuristic (rebuild only when no active runs remain) or a scheduled maintenance job decoupled from the ingest path.
  - Decision deferred: the right trigger depends on operational topology (single-pod vs multi-pod campaigns) and is not yet known.

- **Code sites this design addresses:**
  - `_projection.py:182-193` — `_load_history_records` that iterates all runs; pruning must not silently break this.

- **Blocked on:** Wave 2 landing (the active-run index and bitmap make it safe to reason about "no active runs" without a full scan, which is a prerequisite for the quiet-period heuristic in Fix 5).

### §34 Gridding extensions — boundary correctness (grid/healpix binners)

- UNDECIDED

- **Origin:** Surfaced 2026-08-05 while evaluating GitHub #27 (slot-allocation automation) against the existing extension/mixin surface. These are spatial-binning findings in `src/firecube/ingestor/extensions/`, orthogonal to slot allocation and not previously recorded anywhere in plans/.
- **Findings:**
  - **`np.arange` float endpoint jitter** (`grid.py:113-114`; same pattern in `healpix.py:125-126` `cells_in_bbox`): `arange(min, max + spacing, spacing)` with a non-binary-representable step (e.g. 0.1°) can yield N or N+1 centers depending on accumulated rounding — the "extra empty last row/col" bug class the module docstring claims fixed persists in this variant. Fix direction: `np.linspace` with an integer count.
  - **Bounds semantics mismatch** (`grid.py:79-83` docstring vs behavior): documented as "input points outside bounds are dropped", but cell edges extend half a cell beyond the declared bounds — effective coverage is `[min − s/2, max + s/2)` — and the top edge is half-open, so a point exactly on the last edge is silently dropped while one epsilon below is kept.
  - **No antimeridian handling:** `lon_min > lon_max` boxes (crossing ±180) are unsupported in both `build_latlon_binner` and `cells_in_bbox`; points at exactly 180 vs −180 bin differently.
  - **`cells_in_bbox` edge-cell coverage is probabilistic** (`healpix.py:107-129`): mesh sampling at half the mean cell side guarantees a sample in every *interior* cell only; boundary cells that barely intersect the box can be missed entirely, and input points in those cells are then silently dropped by the `target_cells` filter in `build_healpix_binner`.
- **Impact:** pinned-axis workflows (the sanctioned cross-granule append pattern per `_binning.py`) can silently lose edge samples, or produce differently-shaped axes from nominally identical bounds. No known production incident yet.
- **Why not TODO yet:** the fixes change output grid shape/coverage for existing cubes (a `linspace` fix can alter N for previously-jittered grids), so remediation needs a compat/design discussion before acceptance.
- **Cross-links:** TODO.md §33 design constraint 1 cites this bug class as the anti-pattern the slot mixin must exclude by construction (integer-only slot math).

### §39 Decode outside the append write gate

- UNDECIDED

- **Origin:** Surfaced 2026-09-12 when the ordered write gate replaced the append lock (DONE.md 2026-09-12). Today `build_dataset` runs inside a batch's write turn, so with `pipeline_workers>1` only `prepare_batch_data` overlaps; every decode of a batch waits for the previous batch's commit.
- **Goal:** Run `build_dataset` in parallel across workers and keep only the append itself behind the gate, committing in batch order. Decode-heavy plugins (NetCDF/HDF5 with per-granule preprocessing) would overlap decode with the previous batch's write.
- **Constraint:** Appends must still commit in planner batch order and the time axis must stay monotonic, so the gate stays; only the section inside it shrinks. A dataset built outside the gate is built without knowing the group's cursor or the resolved existing layout, so anything that today reads the store during `build_dataset` (cursor-dependent coordinates, existing-group probes) has to move to the write section or be forbidden. Failure semantics stay per `(batch, group)`: a decode that fails before its turn still forfeits the turn and stops the run.
- **Trade-off:** Higher throughput for decode-bound plugins against holding several fully built datasets in memory at once (one per in-flight worker) and a wider window in which a later batch has decoded before an earlier one has failed, all of which then count as not attempted. Memory ceiling and the store-read-in-`build_dataset` audit need a decision before this leaves IDEAS.
- **Cross-links:** DESIGN.md "Append failure and ordering?"; DONE.md 2026-09-12; the parallelism figure in `docs/concepts/output-formats/zarr/generic-append.md` would change.

### §40 Separate storage contexts for source vs target

- UNDECIDED

- **Origin:** Surfaced 2026-09-17 during the v0.1.7 remote-source-access work. Anonymous public buckets as sources needed a way to configure source-side signing/credentials independently from the target's. The v0.1.7 work landed `--storage-anonymous` as a top-level CLI flag, but the current CLI accepts one storage-type / storage-driver / credentials context and applies it uniformly to reads and writes, so the flag applies to both sides at once rather than being selectable per side. The v0.1.7 handoff explicitly deferred the source/target split.
- **Goal:** Give operators separate, named storage contexts for `--input-data` and `-t/--target`. An ingestion can then read from an unsigned public bucket and write to a signed private target, or the reverse. It needs no plugin-side workaround and no env-var pinning that breaks the write path.
- **Preferred direction:** Add a named storage context as a first-class object, then select it per side (e.g. `--source-storage-context` / `--target-storage-context`, or `--storage-type-src` / `--storage-type-tgt`). The earlier plan reused the storage-context concept of a `feat/cli-unification` branch. That plan no longer holds. No local or remote-tracking branch of that name exists (checked 2026-11-07). The CLI surface rework of 2026-11-07 did not add storage contexts. It made `-t/--target` the one spelling of the product URI. Defaults keep the current single-context behaviour.
- **Trade-off:** Adds a dimension of CLI flag surface; docs must distinguish read-side from write-side clearly and the config file needs to accept per-side storage blocks. Without it, operators either use env-var pinning (broad, breaks target signing) or `--storage-anonymous` applied uniformly (works only when both sides tolerate anonymous access, or when the target's credentials come from env-var/instance metadata rather than the CLI).
- **Blocked on:** a design for storage contexts as first-class objects. The per-side split is clean only when they are no longer a bag of top-level flags.
- **Cross-links:** v0.1.7 remote-source-access work; §41 (bulk async prefetch — same handoff document); §42 (moto anonymous coverage — same feature area).

### §41 Bulk async prefetch via obstore `get_async` in Workspace

- UNDECIDED

- **Origin:** Surfaced 2026-09-17 in the v0.1.7 remote-source-access handoff. The handoff measured 7.4 s for 8k small objects using `obstore.get_async` in bulk versus ~30 s using serial-per-item fetches over the same workload on s3fs — roughly a 4× wall-clock reduction on object-count-heavy runs. The handoff deferred adoption because plugin `materialize` calls arrive one item at a time inside the pipeline, so a per-item async wrapper on `obstore.get` would not capture the bulk win; the change belongs at a stage that can see the next N items at once.
- **Goal:** Speed up large-object-count runs from remote sources by issuing many object gets concurrently before the pipeline touches them, so per-item `Workspace.materialize` calls hit warm cache instead of round-tripping to S3.
- **Preferred direction:** In `Workspace` (or an adjacent prefetch stage that sits ahead of the batch dispatcher) issue a bulk `obstore.get_async` for the next N items when `storage_driver=obstore`, so per-item `materialize` calls hit warm cache. Serial per-item fetch on `s3fs` / `fsspec` remains the fallback. Behaviour should be an opt-in knob (workspace-level prefetch batch size) with a sensible default enabled only for `obstore`, since s3fs is unlikely to benefit and the code paths already have their own bulk primitives.
- **Trade-off:** Adds a prefetch queue with its own memory ceiling and error paths (a prefetch failure must not preempt the item that finally requests it — the item retry has to be independent of the prefetch attempt). Prefetch is wasted work if the pipeline skips items (resume, dedup), so the queue should be conservative near known skip regions. Also introduces a behavioural divergence between drivers that needs documenting.
- **Blocked on:** Nothing hard; needs a `Workspace`-level prefetch API design that keeps `materialize` semantics unchanged for callers and avoids double-fetching when a prefetched item is later requested.
- **Cross-links:** v0.1.7 remote-source-access work; §40 (separate source config — same handoff document); §42 (moto anonymous coverage — related feature area).

### §42 Moto behavioural tests for anonymous S3 sources

- UNDECIDED

- **Origin:** Surfaced 2026-09-17 during the v0.1.7 remote-source-access work; Metis review recommended end-to-end moto coverage as complementary to the direct kwarg-assertion tests. The v0.1.7 plan covered config-mapping via direct kwarg assertions (tasks T2, T5, T6, T12), and deferred end-to-end behavioural coverage because moto's anonymous-mode fidelity is uneven across the s3fs and obstore code paths and would risk false-red or false-green results without careful version pinning and skip management.
- **Goal:** Add end-to-end tests that verify anonymous S3 listing and fetch succeed with `anonymous=True` and fail without it, using an in-process moto server so the path exercises real driver code (both s3fs and obstore) rather than mocked constructors. Catches regressions in the actual driver plumbing that the direct kwarg tests cannot see.
- **Preferred direction:** New test module `tests/integration/test_anonymous_source_moto.py`, marked `@pytest.mark.s3`, spinning up a moto server with an unsigned bucket policy. Parameterise over both drivers (`s3fs`, `obstore`). Assertions: listing and fetch succeed only when `anonymous=True` (both via CLI flag and via `--option`), and fail as expected when the flag is absent. Use targeted skip guards keyed on moto and driver versions rather than a single global pin.
- **Trade-off:** Moto's anonymous-mode support has historically drifted between versions and between the s3fs/boto and obstore code paths, so the fixture needs targeted skip guards. The value is catching regressions in real driver plumbing that direct kwarg tests cannot; the cost is another moto-dependent integration test file with skip management overhead.
- **Blocked on:** Nothing hard; a short spike is worth running first to verify the current moto version handles anonymous listing for both drivers before committing to full parameterisation.
- **Cross-links:** v0.1.7 remote-source-access work; §40 (separate source config); §41 (bulk async prefetch).

### §43 Streaming obstore materialization for large single-object sources

- UNDECIDED

- **Origin:** External review of the v0.1.7 anonymous S3 read work (Finding 6b). `WorkspaceManager._materialize_remote_uri` on the obstore path currently buffers the entire object into memory before writing to the cache file. For very large single-object sources (multi-GB files), this can exhaust worker memory when multiple concurrent workers materialize different large objects.
- **Goal:** Bound peak memory during materialization on the obstore driver regardless of source object size, so multi-GB single-object sources do not exhaust worker memory when several workers materialize different large objects concurrently.
- **Preferred direction:** Use obstore's chunked GET (`get_range` or streaming API) with a reasonable chunk size (e.g. 8 MB), matching the fsspec path's `shutil.copyfileobj` streaming behaviour. Keep the fsspec path unchanged.
- **Trade-off:** Adds an obstore-specific code path; keeps memory bounded regardless of object size. The current behaviour is acceptable for workshop-scale sources.
- **Blocked on:** Nothing structural; ready when someone reports a memory issue at scale.
- **Cross-links:** §40 (named source/target contexts); §41 (obstore async prefetch).

### §44 Encoded time-coordinate storage for every calendar

- DEFERRED-V2+

- **Origin:** Follow-up to the 2026-09-23 calendar decision (see DONE.md). Only a non-Gregorian calendar stores its time coordinate as an encoded number with `units` and `calendar` attributes. A Gregorian axis keeps the `datetime64` representation, so that every store written so far stays byte-identical.
- **Goal:** One storage representation for every calendar. Then the coordinate-materialization and write-verification code does not branch on Gregorian versus not.
- **Direction:** Move the Gregorian path onto the CF-encoded storage that the non-Gregorian path uses. Two identities are involved. Keep them apart.
  - The group identity hash (`_compute_group_identity_hash`) is stored on the coordinate array as `firecube_group_identity_hash`. It already includes the dtype string. A Gregorian group on `int64` gets a different hash from the same group on `datetime64[ns]`. It needs no new field. The change moves the stored value of every existing Gregorian group. That needs a migration of the stored attribute, and a period in which ingest accepts both the old and the new value.
  - The resolved-index record (`as_resolved_index_record`) holds a payload from `canonical_index_payload`. The payload has no dtype and no group hash. The record hash comes from that payload and the items. The change does not alter this record. Adding the encoding identity to the record is a proposed schema change. It is not an existing relationship. Only that proposal needs a schema version bump for the record.
- **Blocked on:** The schema-version and dual-acceptance mechanism does not exist. Build it in general form first, not for this one field.
- **Cross-links:** The calendar follow-ups in TODO.md.

### §45 Tell the plugin author when the plugin and the store disagree

- UNDECIDED

- **Origin:** The canon decision of 2026-11-11 withdrew the ingest check that refused an owned attribute (`plans/DONE.md`, 2026-11-12). Ingest and `zarr preallocate` keep the attribute behaviour of `v0.1.8`.
- **Goal:** After an ingest, someone can change an attribute of the cube. A Zarr metadata revision or `zarr metadata set` does it. The plugin keeps emitting its own value. The plugin author should learn that the plugin and the store now disagree.
- **Not the goal:** A refusal of the ingest. The first design refused, and the maintainer withdrew it. A signal that leaves the ingest running is the open question.
- **Questions a design must answer:**
  - A value that changes every run, such as a `history` or a timestamp. It disagrees on every ingest. The design must tell a deliberate difference from a run-time value.
  - A key that the store does not have. The design must say whether an absent key is a disagreement.
  - The first ingest into an adopted store. The store holds values that no plugin wrote.
  - `zarr preallocate` on an existing store. It writes group attributes and is not an ingest.
  - The dry run. The design must say whether a dry run reports the disagreement.
  - A change that lands during an ingest. The design must say which value counts as the stored one.
  - The cost. The release rework set a cost rule for anything added to ingest. The design must meet it. An example is no extra storage request for an ingest whose values equal the stored ones.
- **Blocked on:** Two decisions. The first is where the signal appears: the ingest log, a report command or the release record. The second is what counts as a disagreement.
- **Cross-links:** `plans/DONE.md`, 2026-11-12, "The ingest attribute check is withdrawn and reversed".

## Notes

Move an idea to [TODO.md](TODO.md) only after the workflow, constraints, and tradeoffs are agreed and the decision is recorded in [DONE.md](DONE.md) with a date.
