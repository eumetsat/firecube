# Ideas

Speculative ideas only. Items here are not accepted scope. Promote to [TODO.md](TODO.md) only after the workflow, constraints, and tradeoffs are discussed and the decision is recorded in [DONE.md](DONE.md) with a date. An idea that is built or turned down leaves this file.

## Status Tags

- **DEFERRED-V2+** — plausible, blocked on a prerequisite
- **UNDECIDED** — open for discussion

## Ideas

### A locked DuckDB connection for a plugin batch

- UNDECIDED

- **Goal:** The plugin context hands a plugin a locked DuckDB connection for one batch. The plugin runs SQL on its batch and closes nothing itself.
- **Today:** No plugin has DuckDB. The decision of 2026-12-14 removed `DuckDbMixin` and its `duckdb_*` options, because their connections ran with no lock-down. `open_locked_connection` in `src/firecube/core/duckdb/connection.py` is the one way to open a connection, and only `parquet consolidate` calls it.
- **What the mixin offered:** A connection in memory or backed by a file in the run workspace. Settings for the memory limit, the threads and the temporary directory size. A hook, `prepare_duckdb_schema`, that created the schema when a batch started. One connection for each worker thread, closed when the batch ended.
- **Open questions:** The lock-down allows only the paths that the caller names, so the context must name the files of a batch. A file-backed database needs a path inside the allow-list. A schema hook runs plugin SQL, which the lock-down does not make safe against the plugin itself. The settings need a typed route, which the removed `[database.duckdb]` section never had.
- **What would promote it:** A named plugin that needs SQL on a batch. A decision on the paths that the plugin may read and write.

### Dependency-aware control-plane metadata

- UNDECIDED

- **Goal:** Capture primary/derived relationships in run/span control-plane records and `ChunkManager`, without changing the Zarr physical layout.
- **Direction:** Treat this as a control-plane upgrade that paves the way for a future dependent-arrays native mode and client adaptation. Nothing of it exists yet: there is no dependency metadata, no dependency-aware query and no rebuild planning.
- **Scope (optional for now):**
  - Add dependency metadata fields in span/run `meta` (e.g. `role`, `artifact_kind`, `depends_on`, `staleness`).
  - Add dependency-aware list/filter in `ChunkManager` and the CLI.
  - Add staleness propagation on replace/delete (append-only markers, no manifest rewrite).
  - Add `chunks verify-deps` and `chunks plan-rebuild` commands.
- **Phases (optional):**
  - Safety and interop guardrails with no layout change: a dependent-array metadata parser and validator in the core Zarr helpers, fail-closed write guards when dependency metadata is present but unmanaged, and read-only inspection commands.
  - Bridge mode: keep the materialized multires and groups as they are, record the dependency relationships in the control plane, add dependency-aware filters and stale/rebuild planning helpers.
  - Native mode, deferred until client adaptation exists: an opt-in experimental native dependent-arrays writer with strict chunk isolation, coordinated writes and fail-closed behavior. Promote only after cross-repo tests and operational soak.
- **Non-goals (for this item):**
  - No native dependent-arrays physical writer yet.
  - No mandatory external client/backend adaptation yet.
  - No breaking schema reset; evolve the schema with backward-compatible optional fields.
- **References:** the dependent-arrays proposal at `https://github.com/d-v-b/dependent-arrays`.

### Process exit after an error or SIGTERM

- UNDECIDED

- **Verify the real failure mode first.** Add an integration-style process check that verifies three cases explicitly: the `ClickException` path exits non-zero, the uncaught-exception path exits non-zero, and `SIGTERM` during an active ingest eventually terminates the process. Capture stdout, stderr and the process exit code so the failure mode is observable instead of inferred. Do not assume Firecube itself prints structured JSON errors on unhandled exceptions until that path is located and verified.
- **Secondary checks.** Verify that pipeline worker threads are always unwound by executor context managers during exceptions. Treat this as a lower-priority audit item, not the primary suspect. The only `threading.Thread` creations in `src/firecube` are the claim heartbeat in `src/firecube/core/controlplane/claims.py` and the attempt-marker heartbeat in `src/firecube/core/controlplane/_ledger.py`, and both use `daemon=True`.
- **SIGTERM handling, only if the diagnosis proves it necessary.** Verify the current SIGTERM behavior of the running process before adding a custom handler. The behavior observed without one is recorded in `plans/TODO.md`, "Interrupted ingest leaves the run started". Only add a Firecube-level SIGTERM handler if default Python/Click shutdown is proven insufficient for flushing logs and telemetry, for releasing resources promptly, or for returning a correct non-zero termination signal to the orchestrator. Avoid a handler that bypasses normal cleanup or introduces new shutdown races.
- **Last-resort safeguard.** Consider a process-level forced-exit watchdog only if the real root cause is understood, cleaner shutdown paths are still insufficient, and the process can otherwise hang indefinitely. If added, document clearly that it is an emergency fallback because it bypasses normal finalizers.

### Upstream tensogram feature requests (optional, not blockers)

- UNDECIDED

Two enhancement ideas surfaced while diagnosing the archive-restore fidelity bug. Both would simplify firecube's restore path, but the bug is fully fixable on our side without them:

- **tensogram-xarray — first-class variable-attrs convention:** the engine consumes `name`/`dim_names` from each `base` entry and passes the remaining keys through wholesale as variable attrs. A sanctioned `attrs` key (applied as actual variable attrs, with everything else ignored) would stop consumers from having to strip their own plumbing keys after decode.
- **tensogram — logical datetime dtype hint:** descriptors only carry numeric dtypes, so every consumer hand-rolls a datetime64→float64 epoch convention at encode and has no marker to invert it at decode. A logical dtype hint (e.g. `datetime64[ns]`) would let the xarray engine round-trip time coordinates natively.

File upstream at `https://github.com/ecmwf/tensogram` if the restore-fidelity work meets friction that justifies it.

### Parallel ingestion across processes for `AppendStrategy`

- UNDECIDED

- **Goal:** Extend slot-range parallelism to `GenericZarrIngestor` / `AppendStrategy` plugins.
- **Blocker:** `GenericZarrIngestor` commits appends in planner batch order through an in-process `OrderedWriteGate`, and the append cursor is mutable xarray-append state. Two processes or pods cannot share it without a distributed lock or a fundamentally different write model.
- **Possible direction:** Replace the append cursor with a pre-declared time-index mapping (an `IndexSpec`, as `DirectZarrIngestor` uses) and switch `AppendStrategy` to region writes for the parallel path. This would effectively converge `GenericZarrIngestor` toward `DirectZarrIngestor` for the parallel case.
- **Non-goals:** Do not break the existing single-process `AppendStrategy` path. Any parallel extension must be opt-in.

### `kind="static"` for `time_indexed=True` arrays (pure-static intent model)

- DEFERRED-V2+

- **Problem:** Plugins wanting a "write-once time-indexed array" must currently use `time_indexed=False` + `kind="static"` as a workaround. The `time_indexed=False` declaration forces an explicit `shape=(N,)` and opts the array out of time-axis preallocation sizing.
- **What a pure model would look like:** `time_indexed=True` + `kind="static"` — "this array IS time-indexed (its size grows with the time horizon), but its values are deterministic and written once". The `firecube_static_written` marker would still gate write-once semantics: marker absent means write and stamp; marker present means replay-or-raise.
- **Why deferred:** The `time_indexed=False` workaround is non-invasive and self-documenting.
- **Trigger conditions (when to revisit):**
  - (a) A third plugin finds the `time_indexed=False` workaround confusing or error-prone, OR
  - (b) Someone wants `time_indexed=True` static arrays to participate in time-axis preallocation sizing (the workaround skips this), OR
  - (c) A refactor simplifies `IndexedRegionStrategy._dispatch_static_intent` enough that handling the `time_indexed=True + kind="static"` combination becomes a small, standalone change.
- **Architectural shape if pursued:** A small bookkeeping change in `IndexedRegionStrategy._dispatch_static_intent` (`src/firecube/ingestor/runtime/zarr/strategies/indexed_region.py`) to handle `time_indexed=True + kind="static"` without assuming the array is non-time-indexed. `RegionZarrWriter.write_static` likely needs no change — the write-once marker logic is already array-content-agnostic.

### Prune terminal runs and checkpoint versions

- UNDECIDED. `plans/TODO.md` accepts the pruning for v0.2.0; the choice between the two options below is open.

- **Goal:** Bound the growth of `.firecube/runs/` and `.firecube/checkpoint/`. The ledger makes reads flat in the number of runs. It does not shrink the store.
- **Open part:** Prune the run directories of terminal runs past a cutoff. A pruning job must also remove the old manifests and block versions under `checkpoint/`.
- **Caveat:** `_load_history_records` in `src/firecube/core/controlplane/_projection.py` reads every run to answer `chunks list --include-replaced`. Pruning a run loses that history for its generation.
- **Safe options:**
  - Prune only `complete` runs past the cutoff, and accept the loss of replaced-chunk history for them.
  - Move the runs to an archive prefix, and keep the history at the cost of a second tier.
- **Constraint:** A pruning job bumps the layout version. Every writer of an earlier layout then refuses the store.
- **Blocked on:** A decision between the two options. It needs to know how often `--include-replaced` history is queried.

### Gridding extensions — boundary correctness (grid/healpix binners)

- UNDECIDED

- **Findings** in `src/firecube/ingestor/extensions/`, orthogonal to slot allocation:
  - **`np.arange` float endpoint jitter** in `build_latlon_binner` (`grid.py`) and the same pattern in `cells_in_bbox` (`healpix.py`): `arange(min, max + spacing, spacing)` with a non-binary-representable step (e.g. 0.1°) can yield N or N+1 centers depending on accumulated rounding — the "extra empty last row/col" bug class the module docstring claims fixed persists in this variant. Fix direction: `np.linspace` with an integer count.
  - **Bounds semantics mismatch** (the `build_latlon_binner` docstring vs behavior): documented as "input points outside bounds are dropped", but cell edges extend half a cell beyond the declared bounds — effective coverage is `[min − s/2, max + s/2)` — and the top edge is half-open, so a point exactly on the last edge is silently dropped while one epsilon below is kept.
  - **No antimeridian handling:** `lon_min > lon_max` boxes (crossing ±180) are unsupported in both `build_latlon_binner` and `cells_in_bbox`; points at exactly 180 vs −180 bin differently.
  - **`cells_in_bbox` edge-cell coverage is probabilistic:** mesh sampling at half the mean cell side guarantees a sample in every *interior* cell only; boundary cells that barely intersect the box can be missed entirely, and input points in those cells are then silently dropped by the `target_cells` filter in `build_healpix_binner`.
- **Impact:** pinned-axis workflows (the sanctioned cross-granule append pattern, per the `grid.py` module docstring) can silently lose edge samples, or produce differently-shaped axes from nominally identical bounds.
- **Why not TODO yet:** the fixes change output grid shape/coverage for existing cubes (a `linspace` fix can alter N for previously-jittered grids), so remediation needs a compat/design discussion before acceptance.

### Decode outside the append write gate

- UNDECIDED

- **Context:** `build_dataset` runs inside a batch's write turn, so with `pipeline_workers>1` only `prepare_batch_data` overlaps; every decode of a batch waits for the previous batch's commit (`plans/DESIGN.md`, Zarr Runtime Surfaces, "Append hosts stop at the first failed batch").
- **Goal:** Run `build_dataset` in parallel across workers and keep only the append itself behind the gate, committing in batch order. Decode-heavy plugins (NetCDF/HDF5 with per-granule preprocessing) would overlap decode with the previous batch's write.
- **Constraint:** Appends must still commit in planner batch order and the time axis must stay monotonic, so the gate stays; only the section inside it shrinks. A dataset built outside the gate is built without knowing the group's cursor or the resolved existing layout, so anything that today reads the store during `build_dataset` (cursor-dependent coordinates, existing-group probes) has to move to the write section or be forbidden. Failure semantics stay per `(batch, group)`: a decode that fails before its turn still forfeits the turn and stops the run.
- **Trade-off:** Higher throughput for decode-bound plugins against holding several fully built datasets in memory at once (one per in-flight worker) and a wider window in which a later batch has decoded before an earlier one has failed, all of which then count as not attempted. Memory ceiling and the store-read-in-`build_dataset` audit need a decision before this leaves IDEAS.
- **Cross-links:** the parallelism figure in `docs/concepts/output-formats/zarr/generic-append.md` would change.

### Separate storage contexts for source vs target

- UNDECIDED

- **Context:** The CLI accepts one storage-type / storage-driver / credentials context and applies it uniformly to reads and writes. `--storage-anonymous` is a top-level flag, so it applies to both sides at once rather than per side.
- **Goal:** Give operators separate, named storage contexts for `--input-data` and `-t/--target`. An ingestion can then read from an unsigned public bucket and write to a signed private target, or the reverse. It needs no plugin-side workaround and no env-var pinning that breaks the write path.
- **Preferred direction:** Add a named storage context as a first-class object, then select it per side (e.g. `--source-storage-context` / `--target-storage-context`, or `--storage-type-src` / `--storage-type-tgt`). Defaults keep the current single-context behaviour.
- **Trade-off:** Adds a dimension of CLI flag surface; docs must distinguish read-side from write-side clearly and the config file needs to accept per-side storage blocks. Without it, operators either use env-var pinning (broad, breaks target signing) or `--storage-anonymous` applied uniformly (works only when both sides tolerate anonymous access, or when the target's credentials come from env-var/instance metadata rather than the CLI).
- **Blocked on:** a design for storage contexts as first-class objects. The per-side split is clean only when they are no longer a bag of top-level flags.

### Bulk async prefetch via obstore `get_async` in the workspace

- UNDECIDED

- **Context:** Plugin `materialize` calls arrive one item at a time inside the pipeline (`WorkspaceManager.materialize` in `src/firecube/ingestor/runtime/workspace.py`), so a per-item async wrapper on `obstore.get` would not capture a bulk win. The change belongs at a stage that can see the next N items at once.
- **Goal:** Speed up large-object-count runs from remote sources by issuing many object gets concurrently before the pipeline touches them, so per-item `materialize` calls hit a warm cache instead of round-tripping to S3.
- **Preferred direction:** In `WorkspaceManager` (or an adjacent prefetch stage that sits ahead of the batch dispatcher) issue a bulk `obstore.get_async` for the next N items when `storage_driver=obstore`. Serial per-item fetch on `s3fs` / `fsspec` remains the fallback. Behaviour should be an opt-in knob (workspace-level prefetch batch size) with a sensible default enabled only for `obstore`, since s3fs is unlikely to benefit and the code paths already have their own bulk primitives.
- **Trade-off:** Adds a prefetch queue with its own memory ceiling and error paths (a prefetch failure must not preempt the item that finally requests it — the item retry has to be independent of the prefetch attempt). Prefetch is wasted work if the pipeline skips items (resume, dedup), so the queue should be conservative near known skip regions. Also introduces a behavioural divergence between drivers that needs documenting.
- **Blocked on:** Nothing hard; needs a workspace-level prefetch API design that keeps `materialize` semantics unchanged for callers and avoids double-fetching when a prefetched item is later requested.

### Streaming obstore materialization for large single-object sources

- UNDECIDED

- **Context:** `ObstoreFilesystem.open(..., "rb")` reads the whole object into memory (`get(...).bytes()`), so `WorkspaceManager._materialize_remote_uri` holds the full object on the obstore driver before `shutil.copyfileobj` writes the cache file. For very large single-object sources (multi-GB files), this can exhaust worker memory when several workers materialize different large objects concurrently.
- **Goal:** Bound peak memory during materialization on the obstore driver regardless of source object size.
- **Preferred direction:** Use obstore's chunked GET (`get_range` or the streaming API) with a reasonable chunk size (e.g. 8 MB). Keep the fsspec path unchanged.
- **Trade-off:** Adds an obstore-specific code path; keeps memory bounded regardless of object size.
- **Blocked on:** Nothing structural; ready when someone reports a memory issue at scale.

### Encoded time-coordinate storage for every calendar

- DEFERRED-V2+

- **Context:** Only a non-Gregorian calendar stores its time coordinate as an encoded number with `units` and `calendar` attributes. A Gregorian axis keeps the `datetime64` representation, so that every store written so far stays byte-identical (`plans/DESIGN.md`, Plugin Contract, "The calendar is a property of the time axis").
- **Goal:** One storage representation for every calendar. Then the coordinate-materialization and write-verification code does not branch on Gregorian versus not.
- **Direction:** Move the Gregorian path onto the CF-encoded storage that the non-Gregorian path uses. Two identities are involved. Keep them apart.
  - The group identity hash (`_compute_group_identity_hash`) is stored on the coordinate array as `firecube_group_identity_hash`. It already includes the dtype string. A Gregorian group on `int64` gets a different hash from the same group on `datetime64[ns]`. It needs no new field. The change moves the stored value of every existing Gregorian group. That needs a migration of the stored attribute, and a period in which ingest accepts both the old and the new value.
  - The resolved-index record (`as_resolved_index_record`) holds a payload from `canonical_index_payload`. The payload has no dtype and no group hash. The record hash comes from that payload and the items. The change does not alter this record. Adding the encoding identity to the record is a proposed schema change. It is not an existing relationship. Only that proposal needs a schema version bump for the record.
- **Blocked on:** The schema-version and dual-acceptance mechanism does not exist. Build it in general form first, not for this one field.
- **Cross-links:** The calendar follow-ups in `plans/TODO.md`.

### Tell the plugin author when the plugin and the store disagree

- UNDECIDED

- **Context:** Ingest and `zarr preallocate` make no attribute-ownership check (`plans/DESIGN.md`, Control-Plane Model).
- **Goal:** After an ingest, someone can change an attribute of the cube. A Zarr metadata revision or `zarr metadata set` does it. The plugin keeps emitting its own value. The plugin author should learn that the plugin and the store now disagree.
- **Not the goal:** A refusal of the ingest. The first design refused, and the maintainer withdrew it. A signal that leaves the ingest running is the open question.
- **Questions a design must answer:**
  - A value that changes every run, such as a `history` or a timestamp. It disagrees on every ingest. The design must tell a deliberate difference from a run-time value.
  - A key that the store does not have. The design must say whether an absent key is a disagreement.
  - The first ingest into an adopted store. The store holds values that no plugin wrote.
  - `zarr preallocate` on an existing store. It writes group attributes and is not an ingest.
  - The dry run. The design must say whether a dry run reports the disagreement.
  - A change that lands during an ingest. The design must say which value counts as the stored one.
  - The cost. The design must meet the cost rule of `plans/DESIGN.md` (a command's storage requests do not grow with the number of prior runs). An example that meets it is no extra storage request for an ingest whose values equal the stored ones.
- **Blocked on:** Two decisions. The first is where the signal appears: the ingest log, a report command or the release record. The second is what counts as a disagreement.

### Harden the `PluginContext` boundary

- DEFERRED-V2+

- **Goal:** Make the engine state behind a `PluginContext` unreachable for a plugin. Today `PluginContext(rc)._ctx` is the mutable `RuntimeIngestContext`, and a plugin that writes `ctx._ctx.options[...]` changes the options of the engine while its own `options` view stays unchanged.
- **Decision:** The convention stands: `_ctx` is engine-private, and no shipped plugin touches it. Core reads it in three places only, all to unwrap it (`_context_key` in `src/firecube/ingestor/runtime/base.py` and two cache keys in `src/firecube/ingestor/templates/direct_zarr.py`).
- **Why not accepted work:** A frozen snapshot replaces the reference at `PluginContext` construction sites, which build the context before the telemetry that needs it, so `BaseIngestor.run()` needs a two-phase construction and the three identity keys need another token. The snapshot still keeps `ctx.storage`, the documented door that writes to the store, so it closes no write path. A renamed slot (`__slots__`, name mangling) is cosmetic.
- **What would promote it:** An external plugin author is found reaching `_ctx`, or untrusted plugins are run. A cheaper step before that is one architecture test that only the three unwrap sites read `_ctx`.

### Accept an orchestrator's run id

- UNDECIDED

- **Goal:** A workflow engine (Argo, Kubeflow, Airflow) has its own job id. Someone who holds that id can find the run in the control plane. Today the id reaches spans and metrics through `KFP_RUN_ID` only (`docs/operations/carry-a-run-identifier.md`).
- **Today:** `firecube ingest` and `Product.ingest` refuse `--option run_id`. The refusal is a policy of the two doors (`_reserved_options` in `src/firecube/_api/ingest.py`, `UnknownOptionError` in `src/firecube/cli/_typed_options.py`), not a limit of the engine: `ensure_run_id` in `src/firecube/ingestor/runtime/configure.py` would take the caller's id.
- **Two shapes:** A job-id label recorded in `run.json` next to the engine's run id, which gives the lookup "find the run of job X" and a persisted-format change. Or a validated `--run-id` that becomes the id.
- **Why not accepted work:** A caller-chosen id is the directory name under `.firecube/runs/`, the key of the ledger and records, and the owner id of the maintenance claim. It needs a validator (a safe character set, no `.`, `..`, `/` or empty id), a length limit (a 300-character id failed with `File name too long` after the run had started), and a duplicate rule: a rerun with the same id merges three attempts into one directory today. A slot-window run derives one pod id per window from the base id (`derive_pod_run_id`), so a base id with `__slot=` or `__group=` is ambiguous. Nobody has said that a workflow engine needs the id inside the control plane rather than in spans and logs.
- **What would promote it:** A named workflow engine that needs the lookup, and a choice of shape. The label avoids the path-safety and duplicate questions and is the cheaper one. The writer-side validator is separate accepted work in `plans/TODO.md`.

### Admit fixed-width string arrays in the Zarr v2 export

- UNDECIDED

- **Goal:** `zarr rechunk --zarr-format 2` of a store with a fixed-width string array (`U` or `S`) exports it, and `zarr compare --strict` finds it equal. Today `plan_v2_documents` in `src/firecube/maintenance/zarr/rechunk/v2.py` projects each node through `src/firecube/core/zarr/crosswalk.py`, whose dtype rule admits bool, integers, floats and time types only, so the command exits 2 with "cannot cross v3_to_v2". A layout change and `zarr compare --strict` already admit these arrays.
- **Why not accepted work:** The choice is between a crosswalk row for the types and a documented refusal on the rechunk pages. The v3 dtypes are `fixed_length_utf32` and `null_terminated_bytes`, and `test_crosswalk_has_52_unique_row_ids` in `tests/unit/test_zarr_crosswalk.py` pins the row count of the crosswalk.
- **What would promote it:** A user who exports a store with a string array to v2. Then add the crosswalk rows with a round-trip test of the export, or write the refusal into `docs/operations/zarr/rechunk/`.
