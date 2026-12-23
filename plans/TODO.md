# TODO

Accepted work only. Speculative ideas go to IDEAS.md until a design discussion promotes them. New decisions are recorded in DONE.md with a date.

Every entry has three parts: what, why, done when. Entries are grouped by area. "Before 0.1.9" holds the decided fixes of the release. "Next" holds what is due in v0.2.0 and the other work that blocks the 0.1.9 release. A fixed entry is deleted and the decision goes to `plans/DONE.md`.

## Before 0.1.9

These are decided fixes for the release. Each entry leaves this file when its fix lands.

## Next

### Remove the EngineConfig moved-field forward
**What.** Remove the forward in `_refuse_moved_fields` (`src/firecube/ingestor/config/engine.py`), the read of the attached `ExecutionParams`, and the attach in `TierConfigurator.configure` (`src/firecube/ingestor/runtime/configure.py`). Keep the `ConfigurationError` for construction. Decide whether `_MOVED_TO_EXECUTION_PARAMS` stays for it.
**Why.** v0.2.0 ends the deprecation of the moved fields.
**Done when.** A read of a moved field on `EngineConfig` raises with no `_execution` attached, and `CHANGELOG.md` lists it under `Removed`.

### Remove firecube.ingestor.api and firecube.core.api
**What.** Delete `src/firecube/ingestor/api.py`, `src/firecube/core/api.py` and the four stubs `api.pyi` and `_api_deprecated.pyi` in both packages. Update `CONTRIBUTING.md` and the section "Public Surface" of `plans/RELEASE.md`, which still name the modules.
**Why.** v0.2.0 removes the deprecated import paths.
**Done when.** The six files are gone, the two docs name only `firecube.plugin_sdk`, and `CHANGELOG.md` lists the removal under `Removed`.

### Remove the creation of tgm archives
**What.** Remove `--archive-format tensogram` from `archive create` (`src/firecube/cli/archive/_create.py`) and its deprecation warning in `src/firecube/_api/archive.py`. Keep the restore of existing `.tgm` files.
**Why.** v0.2.0 ends Tensogram creation.
**Done when.** `firecube archive create --help` offers `zip` only, `restore` still reads a `.tgm`, and `CHANGELOG.md` lists it under `Removed`.

### Move the DEFERRED_V020 commands onto the ledger
**What.** The 18 commands in `DEFERRED_V020` of `tests/architecture/test_command_cost_rows.py` read the whole run history through a collection method or a full scan. Answer each from a question method of `ChunkManager`, then move its row to `COST_TESTED` with a cost test. `chunks delete-span` is the measured case: `delete_span_plan` lists every span.
**Why.** Storage requests of these commands grow with the number of prior runs.
**Done when.** `DEFERRED_V020` is empty and each command has a flat-cost test.

### Prune terminal run directories, checkpoint manifests and block versions
**What.** v0.1.9 prunes nothing under `.firecube/runs/` or `.firecube/checkpoint/`. A pruning job must cover both and bumps the layout version. The design question is in `plans/IDEAS.md`, "Prune terminal runs and checkpoint versions".
**Why.** The control plane grows without bound.
**Done when.** A prune command removes terminal runs past a cutoff with their manifests and block versions, and a test shows a pruned store still reads.

### GenericZarr append reads the whole time coordinate
**What.** A GenericZarr run reads the whole time coordinate once (`time_arr[:]` in `src/firecube/ingestor/runtime/zarr/append_services.py`). v0.2.0 reads only the tail.
**Why.** The read grows with the age of the product.
**Done when.** A test shows an append reading only the last chunk of the time coordinate.

### Released claim records stay under .firecube/claims
**What.** A claim that a run releases stays as a `released` record (`FilesystemClaimService` in `src/firecube/core/controlplane/claims.py`). Listings read every record and drop the released ones. v0.2.0 removes released records.
**Why.** On S3 the claim listing grows with every run.
**Done when.** After a run ends, `.firecube/claims/` holds no released record, and a test checks it.

### chunks list --type help lists chunk and meta only
**What.** The help of `--type` in `src/firecube/cli/chunks/_list.py` says "chunk, meta". The option also accepts `span` and `run`.
**Why.** The help of a shipped command is wrong.
**Done when.** The help lists every accepted value, or the option refuses the others.

### zarr index show --derived help is wrong for non-Gregorian axes
**What.** The help in `src/firecube/cli/index.py` says "No-op for IrregularTimeAxis and IntegerAxis groups". `_derived_coordinates_for_group` returns decoded timestamps for a non-Gregorian `irregular_time` group.
**Why.** The help of a shipped option is wrong.
**Done when.** The help names the Gregorian case only.

### The CLI reference renders Sentinel.UNSET as a default
**What.** The generated `docs/reference/cli.md` (`mkdocs-click`) prints `Sentinel.UNSET` as the default of `--target`, `--pattern`, `--end-date` and other unset options.
**Why.** The shipped CLI reference shows a wrong default.
**Done when.** A docs build shows no `Sentinel.UNSET`, with a check in the docs lane.

### `archive restore` of an existing store names a Python argument instead of `--overwrite`
**What.** The refusal prints "Use overwrite=True to replace it". The sources are `src/firecube/core/archive/zip/archive.py` and `src/firecube/core/archive/tensogram/restore.py`, and the flag is `--overwrite`.
**Why.** A CLI user is told to pass an argument that does not exist.
**Done when.** The CLI refusal names `--overwrite` and a test pins the text.

### A root-group-only store exports to ZIP and `archive restore` refuses it
**What.** `archive create` of a store holding only a root group writes a zip, and `archive restore` of that zip stops with "Archive restore produced no output" (`src/firecube/maintenance/archive/restore.py`).
**Why.** An archive the command itself created cannot be restored.
**Done when.** The restore recreates the root group, or `archive create` refuses such a store.

### Control-plane metrics and summary keys still say snapshot rebuild
**What.** `src/firecube/core/observability/metrics.py` still names `firecube_control_plane_snapshot_rebuild_*` and the summary keys `wal_snapshot_rebuild_*`. They are documented output. Rename them with a Deprecated and a Changed entry in one minor release.
**Why.** The commands say checkpoint; the metrics say snapshot.
**Done when.** The metrics and summary keys carry the checkpoint names, `docs/_macros.py` and `RELEASE.md` follow, and `CHANGELOG.md` has both entries.

### The hidden `chunks snapshots` alias is still registered
**What.** `src/firecube/cli/chunks/_compact.py` registers `snapshots_alias_group`, the hidden alias of `chunks compact` that `--help` calls "kept for one release". Drop the group and its rows in `_audience.py` and `tests/cli/_command_contracts.py`.
**Why.** The alias was promised for one release.
**Done when.** `firecube chunks snapshots --help` fails as an unknown command and the contract tests carry no row for it.

### The `zarr_multi_res` refusal names a positional `<target>` the command lacks
**What.** `ZARR_MULTI_RES_REMOVED_MESSAGE` in `src/firecube/ingestor/templates/config.py` says "run '{multires} <target>'", while `firecube zarr multires --help` takes `-t/--target`.
**Why.** The advice shown to the user does not run.
**Done when.** The message shows the command with `-t/--target`, and a test renders it.

### `delete-span --dry-run` skips the pre-flight of a region-fill span
**What.** `_delete_span_by_region_fill` in `src/firecube/core/controlplane/deletion.py` returns before `delete_span_via_region_nan_fill` when `dry_run` is set.
**Why.** The dry run can report success for a span that execution refuses, and it omits the skipped-static-array warning.
**Done when.** The pre-flight runs in dry-run mode and its refusals and warnings are returned, with a test for a missing array.

## Ingest

### Ingest with pipeline_batch_size=1 fails on the second batch
**What.** `--option pipeline_batch_size=1` with the example plugin stops on the second batch with "incoming dates cannot be represented by the stored time encoding" (`src/firecube/ingestor/runtime/zarr/schema.py`). The cause is not investigated.
**Why.** A valid option value makes a run fail after it has written data.
**Done when.** The same run with `pipeline_batch_size=1` completes, or refuses at the start with a message that names the option.

### Tensogram ingest output
**What.** `open_product(<uri>.tgm, format="tensogram")` then `product.ingest(...)` with a `GenericTensogramIngestor` subclass ends in `IsADirectoryError` and the run is recorded `failed`. The control plane creates `<target>.tgm/` as a directory and `TensogramWriteStrategy` in `src/firecube/ingestor/runtime/tensogram/strategy.py` unlinks the target. `GenericTensogramIngestor` and `TensogramTemplateConfig` are left out of the reference pages (`tests/sdk/test_api_docs_coverage.py`).
**Why.** A shipped template cannot produce its output.
**Done when.** The three-step ingest writes a `.tgm` file, or the template is refused with a clear message, and the exclusions in `tests/sdk/test_api_docs_coverage.py` are removed.

### Staged resume of GenericZarrIngestor rewrites every slot
**What.** A second identical `--write-mode staged --option resume_existing=true` ingest re-encodes and re-uploads every slot and commits a new span with `timestamps_skipped: 0`. The skip in `src/firecube/ingestor/runtime/zarr/append.py` needs `resume_svc.mode == "a"`, and `append_services.py` sets mode `"w"` when the staged temp store has no group.
**Why.** A resume costs full I/O and replaces stored values when the source changed. Direct mode skips present timestamps.
**Done when.** A test in `tests/integration/test_staged_write_resume.py` shows the staged resume skipping present timestamps and writing no data file.

### An interrupt after the start record and before the run is marked started leaves the run started
**What.** The flag that tells the run it recorded its start is set after the start record returns. One interrupt in that gap leaves the run `started` with its attempt marker.
**Why.** A start with a conflicting scope is refused until the stale sweep removes the marker. An eligible stale resume needs no sweep.
**Done when.** A test interrupts in the gap and finds the run `failed` with no marker.

### zarr_consolidate option docstring promises a write that ingest does not make
**What.** The docstring of `zarr_consolidate` in `src/firecube/ingestor/templates/config.py` says "Consolidate Zarr metadata after writes". An ingest writes no consolidated image with the pinned `zarr`. `docs/operations/zarr/consolidate-metadata.md` describes the consolidation command.
**Why.** The option text is wrong.
**Done when.** The docstring states what the option does, or the option is removed.

### Direct resume is refused for a legacy 1d WriteIntent with a negative index
**What.** `_drop_written_slots` in `src/firecube/ingestor/templates/direct_zarr.py` raises `ConfigurationError` for a negative time index while the resume skip is active.
**Why.** A plugin that works on a first resume fails on the next.
**Done when.** The index resolves before the skip in direct mode, with a test.

### A first write in mode `w` removes the other children of a group that lacks `zarr.json`
**What.** A GenericZarr first write to a non-root group whose directory holds no `zarr.json` removes the other children of that group.
**Why.** A malformed store loses data. A valid store refuses before any write.
**Done when.** A test with such a group directory shows the write refuses or leaves the other children in place.

### Staged promotion drops curator keys of a named group
**What.** `_merge_promoted_document` in `src/firecube/ingestor/runtime/zarr/write_session.py` merges array documents only. For a group document it returns the promoted payload, so keys that a curator added to the target group are lost in a staged slot-window promotion.
**Why.** Curated group attributes disappear after a staged run.
**Done when.** A test promotes a staged window over a group that holds `{title: revision, curator_only: retain}` and finds `curator_only` kept.

### A failure after growth still pays one read of the root `zarr.json`
**What.** `run_left_consolidated_image_stale` runs after the failed-batch check in `src/firecube/ingestor/runtime/engine.py`, so a failure in completion or in the run record still pays the read. Only a failed batch pays none.
**Why.** One avoidable read on a failing run.
**Done when.** The check runs only on terminal success, with a request-counting test.

### Per-variable attribute drift on append is not detected
**What.** On append xarray keeps the attributes of the first batch and drops those of later batches. A later batch that changes `units` or `long_name` changes nothing in the store and nothing warns. `_decode_packed` in `src/firecube/ingestor/runtime/zarr/schema.py` compares the CF packing keys only.
**Why.** A change of meaning goes unnoticed.
**Done when.** An append whose later batch changes a non-packing attribute warns or refuses, pinned by a test.

### A CF packing outside the float64 bound is written by the create path
**What.** An append and a region write refuse such a packing with `ConfigurationError` through `_inexact_packing_reason` in `src/firecube/ingestor/runtime/zarr/schema.py`. The create path never calls it.
**Why.** A cube can hold a first batch that no later batch can extend.
**Done when.** The create path applies the same check, pinned by a test.

### A coordinate with CF keys in its attrs still fails on append
**What.** `decode_cf_packed_payload` in `src/firecube/ingestor/runtime/zarr/schema.py` covers time-indexed data variables only. A coordinate with a CF packing key in its attrs still fails.
**Why.** Packed coordinates cannot be appended.
**Done when.** A packed coordinate appends, or the refusal names the coordinate, pinned by a test.

### A CF value too large for a float raises `OverflowError`
**What.** `_inexact_packing_reason` converts each CF value with `float(...)`, so a `scale_factor` or `missing_value` such as `10**400` raises `OverflowError` instead of `ConfigurationError`. The call writes nothing.
**Why.** The error is not a configuration refusal.
**Done when.** The call raises `ConfigurationError` for such a value, pinned by a test.

### The keys of a drift message are unsorted when `dtype` drifts with a CF key
**What.** `_decode_packed` in `src/firecube/ingestor/runtime/zarr/schema.py` sorts the differing CF keys, then appends `dtype`, so a `scale_factor` drift with a `dtype` drift lists `scale_factor, dtype`.
**Why.** The message order is not stable by key.
**Done when.** The keys are sorted together, pinned by a test.

### `_Unsigned` of "false" on an unsigned integer fails inside xarray on append
**What.** When the fill of an unsigned integer array with `_Unsigned` of "false" lies outside the signed range, the append fails inside xarray itself. `_inexact_packing_reason` in `src/firecube/ingestor/runtime/zarr/schema.py` does not catch the case.
**Why.** The failure carries no Firecube message.
**Done when.** The case raises `ConfigurationError` or appends, pinned by a test.

### `ZarrWriteContext` leaks its async-concurrency setting
**What.** `ZarrWriteContext.__enter__` in `src/firecube/ingestor/runtime/zarr/write_context.py` calls `zarr.config.set({"async.concurrency": ...})` bare, and `__exit__` does not restore it.
**Why.** The setting stays changed for every later zarr operation in the process.
**Done when.** The setting is a scoped config entered on the exit stack, and a test shows `zarr.config.get("async.concurrency")` is restored after the context exits.

### A slot-window ingest is accepted on an unmarked time coordinate
**What.** A coordinate with neither `firecube_preallocated` nor `firecube_coord_managed` is written through `RegionZarrWriter._write_legacy_timestamp` (`src/firecube/core/zarr/region_writer.py`) under an in-process lock only, and `is_pod_written_slot_array` (`src/firecube/core/zarr/guard/engine_owned.py`) skips it at startup.
**Why.** Two processes with windows in one coordinate chunk can both exit 0 and lose a timestamp.
**Done when.** A slot-window ingest refuses an absent or unmarked time coordinate and names `firecube zarr preallocate`, with a test.

### Staged runs do not enforce static write-once
**What.** Seeding strips `firecube_static_written` from the workspace (`src/firecube/ingestor/runtime/zarr/staged_metadata.py`), so the check in `IndexedRegionStrategy` (`src/firecube/ingestor/runtime/zarr/strategies/indexed_region.py`) never sees the earlier run's values. Promotion keeps the target marker but does not consult it.
**Why.** A later staged run with another static payload exits 0 and overwrites the static array, although `WriteIntent.static` documents `SchemaDriftError`.
**Done when.** A second staged run with a different static payload raises `SchemaDriftError` and leaves the target values, with a test.

### A static array's write transaction is not serialised between processes
**What.** `IndexedRegionStrategy._write_groups` dispatches static intents outside the slot claims. The whole-array lock is held in one process only, and `suppress_static_emission_for_non_owner` defaults to false.
**Why.** Two slot-window processes that emit the same unmarked static array with different payloads can both pass the marker check, and the later write replaces the earlier.
**Done when.** Only the owner of the range that starts at slot 0 emits a static array, or the array is claimed across processes, with a two-process test.

### Staged seeding and promotion walk and read every object of the target
**What.** `staged_metadata.py` copies every coordinate chunk of a target that holds data and walks the final target twice per batch (`_discover_zarr_groups`, the group `find`). `list_workspace_objects` in `src/firecube/core/zarr/guard/promotion_plan.py` lists the whole workspace, and `_is_unchanged` in `src/firecube/core/storage/session.py` reads each unclaimed object twice.
**Why.** Start-up and promotion cost grow with the number of coordinate chunks of the target, not with what the run writes.
**Done when.** Seeding copies only the chunks of the pod's window, discovery runs once per run, and promotion lists only the prefixes the run wrote, shown by an operation-count test.

### The irregular-axis index record hashes every axis value
**What.** `canonical_index_payload` in `src/firecube/core/index_resolve.py` formats each value of an `IrregularTimeAxis` with explicit values, serialises the list and hashes it, once for the record and once for the identity hash.
**Why.** Start-up cost grows linearly with the axis length, twice per run.
**Done when.** The axis array bytes are hashed once, or a length and digest of the source are recorded, with a test that the identity hash is unchanged.

### Four places encode a unit store key
**What.** `unit_store_key` in `src/firecube/core/zarr/guard/guarded_write.py`, `_unit_object_key` in `guard/unit_ownership.py`, `_write_unit_store_key` in `src/firecube/ingestor/runtime/zarr/staged_metadata.py` and the key built by hand in `_delete_span_by_chunk_keys` (`src/firecube/core/controlplane/deletion.py`) each compute the key of a chunk.
**Why.** A change of key layout, such as a root array, must be made four times.
**Done when.** One helper computes the key and the other three call it.

### `_read_existing_append_values` has no caller in `src`
**What.** `_read_existing_append_values` in `src/firecube/ingestor/runtime/zarr/append.py` is referenced only by `tests/unit/test_zarr_append_engine.py`.
**Why.** Dead code with a test that keeps it alive.
**Done when.** The function and its test are removed, or a caller in `src/` is added.

### An `http(s)://` source download has no timeout setting
**What.** `download_http_source` in `src/firecube/core/filesystem/ops.py` passes no timeout, so the aiohttp default total of 300 seconds applies.
**Why.** A transfer that takes longer fails.
**Done when.** A timeout setting exists and a test with a stalled read fails after it.

### The `item_ids` list of the `stac_discovery` record is unbounded
**What.** `BaseIngestor.stac_discovery_record` in `src/firecube/ingestor/runtime/base.py` writes every discovered `collection/item_id`.
**Why.** The run record grows with the item count.
**Done when.** The record holds a bounded summary such as a count and a digest.

### The fallback materializer has no `file://`, `SourceItem` or `http(s)://` branch
**What.** `RuntimeIngestContext.materialize` in `src/firecube/ingestor/types/context.py` resolves an existing path or `local_path`, else raises `RuntimeError`.
**Why.** A plugin test without a workspace materializer cannot materialize those sources.
**Done when.** The fallback handles those three or refuses them with a typed error.

### STAC search paging has no limit on the number of pages
**What.** `src/firecube/core/discovery/_stac.py` stops on a repeated request and on `MAX_CONSECUTIVE_EMPTY_PAGES`, not on a page total.
**Why.** An API that returns new non-empty pages without end keeps the run paging.
**Done when.** A page cap exists and a test with an endless API raises.

### The STAC paging request key ignores a `request_modifier`
**What.** `_request_key` in `src/firecube/core/discovery/_stac.py` hashes the href, method, body and the headers of the session and link.
**Why.** Two requests that differ only in headers set by a `request_modifier` count as a repeat.
**Done when.** A test with a modifier-set header pages past the second request.

### A walk href and a STAC asset with the same href are not deduplicated
**What.** Discovery in `src/firecube/core/discovery/` deduplicates on `SourceItem` identity, which differs for a walk href and a `collection/item_id/asset_key`.
**Why.** A plugin without `SOURCE_ITEMS` can receive the same href twice.
**Done when.** A test with both sources reaching one href yields it once.

### `tensogram_message_granularity` has no effect
**What.** `TensogramTemplateConfig.tensogram_message_granularity` in `src/firecube/ingestor/templates/config.py` is read nowhere else in `src/`.
**Why.** The key passes strict validation but changes no output.
**Done when.** The field is implemented, or deleted together with its default test in `tests/unit/test_tensogram_ingest.py`.

### A Parquet span names no file, and `delete-span` deletes none
**What.** The span of a Parquet batch holds no file name (`src/firecube/ingestor/templates/generic.py`). `chunks delete-span` on the CLI opens every product as Zarr (`src/firecube/cli/chunks/`), so on a Parquet product it exits 0 and deletes nothing. Only the Python door refuses (`ProductChunks.delete_span` in `src/firecube/_api/chunks.py`).
**Why.** A span cannot be traced to its parts, and the CLI gives no refusal.
**Done when.** A span of a Parquet batch names its files, and `delete-span` deletes exactly those files. A CLI test shows the command on a Parquet product.

### The format of a product is not recorded in `product.json`
**What.** `product.json` holds no format. `snapshot take` on a Parquet directory exits 0 and prints `Documents: 0`, and `release create` and `archive create` exit 1 with "No Zarr v3 root metadata found". See "snapshot take accepts a Parquet directory, release create and archive create refuse it" below. The files are `src/firecube/core/controlplane/product_label.py` and `manager.py`.
**Why.** A command cannot refuse a product of the wrong format when the product does not say its format.
**Done when.** `product.json` records the format, and `snapshot take`, `archive create` and `release create` refuse a Parquet product with one message and exit code.

### `rows_processed`, `rows_ingested` and `PipelineResult.output_format` are not written
**What.** No template writes `rows_processed` or `rows_ingested` of `ResultMetrics` (`src/firecube/ingestor/types/result_metrics.py`), so `extract_rows_processed` in `src/firecube/ingestor/runtime/telemetry.py` returns 0 for every batch. Nothing reads `PipelineResult.output_format` (`src/firecube/ingestor/types/context.py`).
**Why.** The metric `firecube_rows_processed_total` stays at 0, and the field suggests a value it does not carry.
**Done when.** Each template writes the row counts of a batch, or the fields are removed, and a test reads the metric after a Parquet run.

### The listing of a glob target and the escape of a trailing `*`
**What.** `_glob_matches` in `src/firecube/_api/parquet.py` lists the whole parent recursively, so `s3://bucket/one*` lists the bucket. A target that ends in `*` is read as a glob, and a directory name that ends in `*` is not escaped.
**Why.** 29 objects were listed for 2 matches (measured, 2026-12-14).
**Done when.** The listing is scoped to the prefix, or a decision keeps it and records the cost.

### Open findings in the DuckDB and Parquet code
**What.** Nine items stay open.

1. An S3 prefix named `*.parquet` fails in `_ReadThroughFilesystem.modified` (`src/firecube/core/duckdb/bridge.py`) with `IsADirectoryError`.
2. The `obstore` driver with a single local Parquet file fails at the product label with "Not a directory (os error 20)" (`src/firecube/core/controlplane/product_label.py`).
3. `src/firecube/cli/catalog.py` still says in the help of `--output`: "s3:// accepted but runtime support coming later".
4. The remote branch of `replace_atomic` in `src/firecube/core/filesystem/fsspec_backend.py` still commits on an exception, as `write_atomic` did. The docstring of `FsspecAtomicWriter` says "single conditional PutObject on close", which holds only below the block size.
5. `parquet consolidate` relies on DuckDB 2.0.1 resolving a link before its allow-list check. The behaviour is measured and documented nowhere but the docstring of `_link_inputs` in `src/firecube/_api/parquet.py`.
6. An output inside a local product stays readable through the allowance of the product directory, despite its exclusion from the bound list of inputs.
7. The `obstore` driver reports an empty local directory named `x.parquet` as missing.
8. The docstring of `on_pipeline_start` in `src/firecube/ingestor/runtime/base.py` says "persistent DuckDB schema". The bandit comment in `pyproject.toml` names `ingestor/utils/duckdb_utils.py` and `_quote_ident()`, which no longer exist. `docs/guides/plugins/extensions.md` keeps bare public names without links. `plans/DESIGN.md` and `plans/DONE.md` keep semicolons that the sentence check flags.
9. Weak tests. Five `pytest.raises` blocks of `tests/unit/test_duckdb_connection.py` have no `match`. No test covers the glob boundary (a `one*` target reads only its matches and refuses siblings, local and S3) or a symlinked product. No test asserts the ordered trace of the lock-down or guards a second `duckdb.connect`. `tests/unit/test_tier_configurator.py` has no competing plugin section and carries the marker `unit` while it writes files. `tests/unit/test_duckdb_bridge.py` has an unneeded `type: ignore[override]`. `tests/cli/test_parquet_validate_contract.py` names a test `before_sql`.

**Done when.** Each item is fixed or deleted with a reason, and the entry is removed.

### Parquet slice identity and replay
**What.** `GenericParquetIngestor` accepts a fresh target only, and `tests/integration/test_parquet_target_safety.py` covers the guard. Resume and force-reingest need a stable, plugin-declared logical slice identity independent of batching and temporary paths.
**Why.** Without it a Parquet product cannot be resumed or replaced by slice, and the guard must stay.
**Done when.** Identity, part ownership, replay deduplication, exact-slice replacement and failure-safe promotion through `ChunkManager` are specified, with tests over disjoint runs, repeated inputs, changed batch sizes, partial replacement and failed promotion.

### Template-level codec drift is not checked on resume
**What.** `verify_array_spec` in `src/firecube/core/zarr/region_writer.py` compares stored codecs only with codecs a `ZarrArraySpec` declares, so codecs from the template's `zarr_codecs` escape it.
**Why.** A resume with a changed template codec raises nothing and the stored array keeps the old codec.
**Done when.** Decision: a changed template codec on resume is drift and raises `SchemaDriftError`, or it is allowed and documented. A plugin that declares no codec still appends to an existing store.

### An undeclared codec field is compared on a slot-range ingest
**What.** `compare_pipelines` in `src/firecube/core/zarr/codec_pipeline.py` compares an undeclared `filters` or `compressors` (None) with the stored codecs. It reads a stored chain without compressors as None, so a declared `compressors=()` does not match it. A spec that declares only a serializer is refused against a store with zarr's default `zstd` compressor. A spec with `compressors=()` is refused against a store without compressors. Both refusals hold on every array, sharded or not. Only a slot-range ingest runs this check.
**Why.** `plans/DESIGN.md` says the check compares only what the spec declares. A plugin that declares a serializer and no compressors cannot run a slot-range ingest into a store with zarr's default compressor.
**Done when.** An undeclared field is not compared. A declared `()` matches a stored chain without compressors. A declared `()` against a stored compressor still raises. `tests/unit/test_verify_array_spec_codec_drift.py` has one row for each case.

### GenericZarr discards the filters and serializer of `zarr_codecs`
**What.** `_build_zarr_encoding` in `src/firecube/ingestor/runtime/zarr/write.py` passes only the compressors of the validated pipeline to xarray. DirectZarr forwards all three.
**Why.** A config with `bytes(endian=big)` is written as little-endian.
**Done when.** `GenericZarrIngestor` forwards filters, serializer and compressors, and a test reads the stored codecs back.

### The repair of a failed append batch runs after its claim is released
**What.** `append_time_groups` in `src/firecube/ingestor/runtime/zarr/append.py` takes the claim of a group with `with claim_ctx:` and handles a failed batch in the `except` clause after that block. `_failed_batch` there calls `repair_failed_group`, which truncates or deletes the tail the batch touched. Only a lost claim (`claim_lost`) skips the repair.
**Why.** Between the release and the repair another writer can take the claim and append to the same group. The repair then cuts the tail of that writer.
**Done when.** The repair runs while the group's claim is held, or it is skipped when the claim is not held, and a test lets a second writer take the claim between the failure and the repair and shows its rows survive.

### A failed span record leaves a complete run with no span for the written batch
**What.** `_handle_completed_batch` in `src/firecube/ingestor/runtime/engine.py` catches any error of `on_batch_success`, logs it, counts a hook failure and keeps the batch as a success. That hook reaches `SpanRecorder.record_batch_success` and `_record_active_spans` in `src/firecube/ingestor/runtime/recording.py`, which do not catch. A failed `record_span` therefore ends as a logged hook failure.
**Why.** The data of the batch is in the store and the run ends `complete`, but no span names it. `chunks delete-span`, coverage questions and resume then cannot see those slots.
**Done when.** A failed span record fails the batch or the run, or is retried and reported, and a test with a failing `record_span` shows the run is not recorded `complete`.

### Repeated staged seeding replaces a root attribute set in the workspace
**What.** `_seed_root_metadata` in `src/firecube/ingestor/runtime/zarr/staged_metadata.py` is called by `seed_staged_store_metadata` whenever `coordinate_arrays` is given, which `seed_staged_metadata_pre_batch` does before every batch. It rewrites the workspace root `zarr.json` with the target's whenever the bytes differ (`_write_document` with `replace=True`).
**Why.** A root attribute that a plugin group spec for the root group or a schema step stamps in the workspace is gone after the next seed. Two seeds with an attribute added between them left the target's attributes only. The workspace root that promotion publishes then lacks the attribute.
**Done when.** A staged run of two batches whose first batch stamps an attribute on the root group promotes a target root that carries it, in a test that fails on the present code. Or the seed keeps workspace-only attributes and the test shows it.

### A failure inside a plugin call or a read is reported as a missing coordinate or index spec
**What.** `_discover_auto_irregular_axis` in `src/firecube/ingestor/runtime/index_binding.py` turns any exception of `inspect_item` into `MissingIrregularCoordinateError`. `plan_slots` in `src/firecube/ingestor/runtime/slot_plan.py` turns any exception of `resolved_index` into "Plugin ... returned no index_spec". The original error stays only as the cause.
**Why.** A storage or network failure reads as a plugin that lacks a coordinate or an index spec, and the operator edits the plugin instead of retrying.
**Done when.** The message names the original error type and text, or only the domain error is relabelled, with a test that makes the plugin call raise `OSError` and checks the refusal names it.

### The overlap refusal of a slot window mixes inclusive and half-open bounds
**What.** `_check_completed_spans_for_slot_overlap` in `src/firecube/ingestor/runtime/resume_guard.py` prints `slot_range` as the half-open window (for example `(0, 3)`) and lists the overlapping spans with their recorded `time_index_ranges`, which are inclusive (for example `[0, 2]`). The comparison itself is right (`_ranges_overlap_inclusive_vs_halfopen`). The text does not say which bound is which. Read by code, not run.
**Why.** An operator who reads `(0, 3)` against `[0, 2]` can believe the spans end before the window does, and pick the wrong disjoint range.
**Done when.** The message names both conventions, or prints both ranges in one, and a test asserts the text for a window of `(0, 3)` over a span `[0, 2]`.

### A staged ingest leaves per-pod working directories after it succeeds
**What.** A staged run of four slots leaves four per-pod working directories under the temporary directory, 2.7 GB in total (measured). A direct run leaves none. The cause is not traced: the code that creates and removes these directories was not read.
**Why.** Repeated runs fill the temporary volume.
**Done when.** A successful staged run leaves no per-pod working directory, and a test lists the temporary directory before and after the run.

### An append drops the consolidated image of a group it grew without a warning
**What.** An append that grows a group leaves that group's `zarr.json` without `consolidated_metadata`, exits 0 and prints no warning. `run_left_consolidated_image_stale` in `src/firecube/ingestor/runtime/zarr/stale_image.py` finds no image to report after the drop, while the image of the root gets the warning. The cause is not traced: the path that rewrites the group document was not traced.
**Why.** `docs/concepts/zarr-products/zarr-metadata.md` says the warning covers the images of the root and of the written groups. A reader of the group loses its image unannounced.
**Done when.** An append either keeps the image of a grown group or prints the warning for it, with a test on a store whose group carries an image.

### `resume_existing` over a hand-deleted array `zarr.json` drops the Firecube markers of the time coordinate
**What.** With `resume_existing=true` or `force_reingest=true`, a group whose array `zarr.json` files were deleted by hand exits 0. The run writes the metadata again without `firecube_coord_managed`, `firecube_group_identity_hash` and `firecube_static_written`. `_refuse_keys_under_absent_group` in `src/firecube/ingestor/runtime/zarr/append_services.py` refuses a group that reads as absent and holds keys, and this run does not reach it. The cause is not traced: the path taken was not traced. A garbage group `zarr.json` exits 70 with a raw `JSONDecodeError` that names no group.
**Why.** A later run treats the time coordinate as unmanaged, and no message says that markers were lost.
**Done when.** A run over a group that holds keys and no readable array metadata refuses and names the group, with a test that deletes the `zarr.json` of the time coordinate. A garbage group document is refused with the group named.

## Zarr layout and rechunk

### Growth diagnostic is shadowed for a clipped unit written in part
**What.** `verify_promotion` in `src/firecube/ingestor/runtime/zarr/write_session.py` runs the coverage refusal before `require_target_within_clipped_units`. A target that outgrew the workspace gets "written only in part" and not "staged promotion refused, target untouched".
**Why.** The target stays untouched but the message does not name both extents.
**Done when.** A test with workspace shape (3, 4), target shape (4, 4) and chunks (4, 4) shows the growth message.

### `zarr rechunk` resets the shard index options even without layout flags
**What.** A source with `index_location` `start` and `index_codecs` `[bytes]` comes out with `end` and `[bytes, crc32c]`, and the run prints `verified`. `_resolve_array` in `src/firecube/core/zarr/layout.py` writes the constant `end` and `_SHARD_INDEX_CODECS`. `docs/operations/zarr/rechunk/plan-and-run.md` documents the reset.
**Why.** An omitted option keeps the stored value for every other layout field, so this one surprises.
**Done when.** A rechunk with no layout flag keeps the stored shard index options and the page says so, or the reset is a recorded decision.

### `zarr rechunk` raises a raw `TypeError` for a malformed codec entry
**What.** A bare string such as `"crc32c"` in the codec list of a source array makes `zarr rechunk` exit 70 with "TypeError: Expected dict, got str". `_handle_dtype` runs before `_stored_layout_of` in `src/firecube/maintenance/zarr/rechunk/source.py`, so the string reaches zarr before the layout check.
**Why.** The command should refuse with `RechunkRefusedError` and exit 1, not crash.
**Done when.** The malformed source is refused with `RechunkRefusedError` naming the array, with a test.

### Two rechunk codec choices wait for a decision
**What.** `zarr rechunk --shards none` on a source with codecs after `sharding_indexed` exits 2, and `--codec` replaces those outer codecs too. The alternatives are to append the outer codecs to the flat chain or to drop them.
**Why.** `docs/operations/zarr/rechunk/plan-and-run.md` documents the refusal as it is. Either choice can be reversed later, so the refusal stays until one is chosen.
**Done when.** One alternative is chosen, `src/firecube/core/zarr/layout.py` and the page follow it, and a rechunk test pins the result.

### An interrupted rechunk leaves staging files outside the target data
**What.** The `StagedUploads` cleanup in `src/firecube/maintenance/zarr/rechunk/publish.py` removes `<name>#<digits>` staging files from the data of the target only. It does not clean `.firecube/` or the scratch directory of a two-stage copy.
**Why.** A hard kill leaves staging files there. The empty directories that the obstore driver cannot remove are a documented limit in `docs/operations/zarr/rechunk/resume.md`.
**Done when.** A rechunk resumed after a kill leaves no staging file under `.firecube/` or the scratch location.

### A v2 source with a non-null integer fill fails verification when exported with `--zarr-format 2`
**What.** `firecube zarr rechunk --zarr-format 2` of a v2 source whose integer array has fill 7 writes the fill as `null`, then exits 1 with "The fill of 'count' differs in its bytes: 7 and null" and records no completeness. The operator page promises v3 to v2 only.
**Why.** A v2 source cannot be exported to v2.
**Done when.** A decision is made between a crosswalk row for this case and a plan-time refusal, and a rechunk test with a non-null integer fill pins it.

### A completed rechunk copy stops being a source after later maintenance
**What.** The rechunk journal in `src/firecube/maintenance/zarr/rechunk/journal.py` ties a copy to the digests of its Zarr documents. A later ingest or `zarr metadata` revision changes a document and makes the copy unusable as a source, even after a new release.
**Why.** A finished product that later maintenance changed is treated like an unfinished copy.
**Done when.** The completeness record separates an unfinished copy from a finished product that later maintenance changed, and a test shows the second still usable as a source.

### An external rechunk scratch on obstore S3 is removed through the source session
**What.** `_remove` in `src/firecube/maintenance/zarr/rechunk/copy.py` removes the scratch through `source.session`, which addresses keys under the source prefix.
**Why.** A scratch outside the source prefix is removed through a session not bound to it.
**Done when.** The removal uses a session bound to the scratch location, and a test with an external scratch shows it removed.

### The strict null-fill check builds the set of every expected chunk key
**What.** `_missing_chunks` in `src/firecube/core/zarr/strict_compare.py` materialises every expected chunk key of a v2 array with a null fill before it lists the store.
**Why.** Memory grows with the chunk grid.
**Done when.** The check streams the expected keys or compares by count, and a test with a large grid stays small.

### Eight sites parse a v3 codec chain on their own
**What.** `read_codec_chain` in `src/firecube/core/zarr/codec_pipeline.py` serves `strict_compare.py` and the rechunk source. Eight sites keep their own parse. `stored_chunk_codecs` in the same file reads the codec objects of an opened array and leaves a chain with codecs after `sharding_indexed` unchanged. The other seven are `read_chunk_grid_with_shards` and its handle variant in `validation.py`, `_codec_is_lossless` and `_chunk_shape` in `guard/unit_buffer.py`, and `_has_shards`, `_is_big_endian` and the v3 to v2 chain conversion in `crosswalk.py`.
**Why.** A divergence between readers caused a past blocker.
**Done when.** Each site agrees with `read_codec_chain` on a sharded chain, or carries a note on why it differs, with a test that feeds one chain to all of them.

### Slot-coverage lookup builds its own manager
**What.** `_query_slots_coverage` in `src/firecube/ingestor/runtime/slot_plan.py` constructs a `ChunkManager` from a storage configuration instead of using the open product.
**Why.** A second manager repeats storage setup and bypasses the product door.
**Done when.** `rg 'ChunkManager\(' src/firecube/ingestor/runtime/slot_plan.py` finds nothing and `zarr slots` resume coverage still passes its tests.

### `zarr rechunk --dry-run` is refused while another rechunk holds the source claim
**What.** `Zarr.rechunk` in `src/firecube/_api/zarr.py` and `docs/operations/zarr/rechunk/plan-and-run.md` say a dry run takes no claim. With a rechunk running, `--dry-run` exits 1 with "active write claim(s) exist". `docs/operations/zarr/rechunk/resume.md` says the dry run refuses the same way. `run.admit(upgrade=not dry_run)` in `src/firecube/maintenance/zarr/rechunk/run.py` runs for a dry run too.
**Why.** The docstring and two pages disagree, and a plan cannot be previewed while a run is active.
**Done when.** A dry run is not refused by a claim held by another rechunk, or the docstring, the help and `plan-and-run.md` say that it is. A test pins it.

### `zarr rechunk --zarr-format 2` refuses a cube with fixed-width string arrays
**What.** A cube that holds `fixed_length_utf32` and `null_terminated_bytes` arrays exits 2 with "cannot cross v3_to_v2" and names the arrays. `CHANGELOG.md` says a rechunk handles fixed-width string arrays, and `docs/operations/zarr/export-zarr-v2.md` does not list these dtypes among the refusals.
**Why.** A cube of both shipped plugin kinds cannot be exported to v2, and the page gives no reason.
**Done when.** The crosswalk in `src/firecube/core/zarr/crosswalk.py` carries these dtypes, or `export-zarr-v2.md` lists them as a refusal. A test pins the outcome.

### A v3 to v2 export followed by `zarr upgrade` turns an integer fill of 65535 into 0
**What.** After `zarr rechunk --zarr-format 2` and `zarr upgrade` of the export, `zarr compare --strict` against the source exits 1: "The fill of 'counts' differs in its bytes: 65535 and 0". The cause is not traced: a v2 integer array records a null fill and the upgrade may map null to 0. The values are equal.
**Why.** A round trip changes the fill of an integer array without a message.
**Done when.** The round trip keeps the fill, or the export refuses at plan time, or the operator page states the loss. A test pins it.

### `ingest --dry-run` into a rechunked store passes where the real run fails
**What.** On a rechunked store, `ingest --dry-run` reports the resume guard as `pass` and exits 0. The real run exits 1 with "Cannot overwrite N timestamp(s)" for a slot already stored, or with `SchemaDriftError` on `chunks` for an aligned window. The cause is not traced: a rechunk output carries no span records, so the guard may enumerate none, and the dry run may skip the schema check.
**Why.** `firecube ingest --help` says `--dry-run` exits 1 when a check would block. The real run leaves a failed run.
**Done when.** The dry run and the real run agree on both cases, with a test on a rechunked store.

### A rechunk resume over an undecodable source chunk exits 70 with a bare `RuntimeError`
**What.** A source chunk with damaged compressed bytes ends the rechunk with exit 70 and "RuntimeError: Zstd decompression error". No object is named, the run stays failed and no completeness record is written. The cause is not traced.
**Why.** The post-copy check names the object of a changed chunk. This error does not.
**Done when.** The error names the source object and the array, with a test that corrupts one source chunk.

### `zarr rechunk --chunks` accepts a dimension name that no array has
**What.** `--chunks foo=3` with no array on dimension `foo` exits 0 and the plan equals the plan without it. The check in `src/firecube/core/zarr/layout.py` lists dimensions with no size and does not look for names that no array uses.
**Why.** `docs/operations/zarr/rechunk/plan-and-run.md` asks for every dimension of every array. A misspelt name is lost without a message, and a typo that replaces a real name is refused.
**Done when.** A size for an unknown dimension is refused or warned, with a test.

### A rechunk resumed after SIGINT finishes under a new run id
**What.** After SIGINT the resume prints the id of the interrupted run, then finishes in a different id. After SIGKILL and a claim clear the resume keeps the id. The output is equal in both cases. The cause is not traced.
**Why.** `docs/operations/zarr/rechunk/resume.md` shows the resumed run id on the final line.
**Done when.** A resume keeps the id of the run it resumes after either signal, or the page says when the id changes. A test pins it.

## Zarr metadata and coordinates

### Static-marker check of zarr validate depends on the group path
**What.** `zarr validate --group default/latitude` reports `static_marker_failures` for a static coordinate, and `-g G` does not list a static array that has no marker while `-g G/lat` does (`_collect_static_marker_failures` in `src/firecube/core/zarr/validation.py`). Whether the first behaviour is intended is not decided.
**Why.** The same array is valid or invalid depending on how the group is spelled.
**Done when.** `zarr validate` reports the same result for `-g G` and `-g G/lat`, or `docs/operations/zarr/validate.md` and the command help state the difference.

### adopt accepts a store that holds Zarr v3 and v2 metadata
**What.** `adopt_product` in `src/firecube/maintenance/zarr/metadata/adopt.py` exits 0 and prints "Zarr format 3" for a store with both `zarr.json` and v2 documents. `zarr rechunk` refuses it later. The helper `_mixed_formats` in `documents.py` is not called on the adopt path.
**Why.** The store gets a label and then fails later commands.
**Done when.** `firecube adopt` refuses a mixed store before it writes a label, and a test pins it.

### Attrs-drift message of zarr index verify skips the identity check
**What.** `_render_verification` in `src/firecube/cli/index.py` tells the reader to remove the root attrs and run `zarr index rebuild`. A same-name plugin with another declaration then replaces the identity. The message must route through `docs/operations/zarr/resolved-index/recover-from-attrs-drift.md` and `recover-a-missing-record-with-a-root-hash.md`.
**Why.** The printed recovery can change the product identity.
**Done when.** The message names the saved root hash check, with a test of its text.

### zarr index rebuild on an adopted Zarr v2 root writes a v3 zarr.json
**What.** `rebuild_index_record` (`src/firecube/ingestor/runtime/index_record.py`) has no Zarr v2 handling. A rebuild of an adopted v2 root writes a v3 `zarr.json` beside the v2 documents.
**Why.** The store ends with both formats.
**Done when.** The rebuild refuses a v2 root or writes v2 documents, with a test.

### `firecube_tail_generation` is not a reserved array attribute
**What.** `RESERVED_ARRAY_ATTRS` in `src/firecube/core/zarr/_reserved_attrs.py` omits `firecube_tail_generation` (`TAIL_GENERATION_ATTR` in `src/firecube/ingestor/runtime/zarr/append_failure.py`). A plugin spec or `zarr metadata set` can therefore write it.
**Why.** A GenericZarr run trusts it to decide whether its cached time coordinate is valid, so a written value can make a stale cache pass.
**Done when.** The name is in the set and a test refuses it in `assert_attrs_safe`.

### `AttributePatch` accepts a huge int and a lone surrogate
**What.** `_non_json_type` in `src/firecube/core/zarr/migration.py` accepts every `int` and every `str`. `10**5000` and `"\ud800"` pass, and `json.dumps` of `10**5000` then fails with the Python text "Exceeds the limit (4300 digits)".
**Why.** The refusal comes late and names no attribute.
**Done when.** Both values are refused at plan time with a text that names the attribute.

### The metadata format scan of the writer guard is serial
**What.** `refuse_v2_metadata` in `src/firecube/core/zarr/metadata_documents.py` reads up to five candidate documents for each node, one after the other, before a data writer writes.
**Why.** On a large remote cube the scan costs one request per candidate once per run.
**Done when.** One listing for each group replaces the per-node reads, and a request-counting test shows fewer reads.

### The array-spec check accepts declared shards for a stored unsharded array
**What.** `verify_array_spec` in `src/firecube/core/zarr/region_writer.py` compares declared `shards` only when the stored array is sharded. A spec with shards `(4, 3, 2)` passes against a stored array whose shards are `None`.
**Why.** The opposite direction refuses, so the check is lopsided.
**Done when.** A declared shard shape against an unsharded stored array raises `SchemaDriftError`, pinned in `tests/unit/test_verify_array_spec.py`.

### A consolidate after a failed metadata revision run can strand its resume
**What.** `consolidate_zarr_metadata` in `src/firecube/maintenance/zarr/metadata/apply.py` writes no journal and does not consult one. It rewrites an image that an interrupted revision planned, and the resume then refuses with "neither before nor after".
**Why.** The tree stays as it is and nothing is lost, but the resume needs manual work.
**Done when.** `zarr metadata consolidate` refuses while an image intersects an unresolved partial journal, and a test pins it.

### `zarr consolidate-time-coord --dry-run` on a missing target creates `zarr.json`
**What.** `consolidate_time_coords` in `src/firecube/core/zarr/coord_consolidation.py` opens the root group with `mode="a"` even for a dry run, which creates root metadata on a store that lacks it.
**Why.** A dry run writes.
**Done when.** A dry run on a missing target leaves the target unchanged, pinned by a test.

### Floor-mode placement on a non-Gregorian calendar axis
**What.** `RegularTimeAxis(mode="floor")` with a non-Gregorian `calendar` is refused in `src/firecube/core/index_spec.py`. xarray decodes the fill value of a `float64` non-Gregorian coordinate to a valid-looking date, and an `int64` fill value fails to open the store.
**Why.** A non-Gregorian coordinate must be complete before a reader opens it, and floor mode cannot keep that rule. The refusal stays until an upstream fill-masking fix exists.
**Done when.** A test builds a floor-mode axis with a non-Gregorian calendar and reads back a store whose unwritten slots do not decode to dates.

### `end_date` on a non-Gregorian calendar axis
**What.** `RegularTimeAxis` refuses `end_date` together with a non-Gregorian `calendar` (`src/firecube/core/index_spec.py`: "use slot_count instead").
**Why.** For a fixed cadence `end_date` equals `slot_count`, so the refusal costs plugin authors a conversion. The coordinate must still be complete up front.
**Done when.** An `end_date` string is parsed on the axis calendar and resolves to the same extent as the equivalent `slot_count`, with a unit test.

### Comparison of control-plane time bounds in the span calendar
**What.** A `360_day` span can record a bound such as 2049-02-30 that has no Gregorian date. `chunks list --time-range` and `chunks delete --time-range` refuse such a span with `UnparseableSpanBoundsError` (opt-in `refuse_unparseable`).
**Why.** These queries cannot select a span of a calendar store. The calendar must be recorded with the bounds, and the filter in `src/firecube/core/controlplane/_projection.py` must compare through it.
**Done when.** `chunks list --time-range` selects a `360_day` span without refusing.

### Appending a Gregorian batch to a `360_day` store names no calendar
**What.** `src/firecube/ingestor/runtime/zarr/append_services.py` and `append_order.py` hold no check that the batch calendar equals the stored calendar.
**Why.** The batch fails, the run is recorded failed, and the message is a library comparison error (`cannot compare cftime...`) that does not name both calendars.
**Done when.** The append refuses the mismatch with a `ConfigurationError` that names both calendars, with a test.

### `months since` units pass axis declaration and fail at encode time
**What.** No module under `src/firecube/core/time/` or `core/index_spec.py` refuses `months since` units on a calendar axis.
**Why.** A month has no fixed length in seconds, so the axis is accepted and then fails when the coordinate is encoded.
**Done when.** Declaring a calendar axis with `months since` units raises a `ConfigurationError` at declaration, with a test.

### A marked group at a calendar coordinate path passes startup and then fails
**What.** `_verify_calendar_axes_preallocated_at_startup` in `src/firecube/ingestor/templates/direct_zarr.py` reads `root[path]` and accepts any node whose attrs carry `firecube_preallocated`, a group included. `write_timestamp` then reads `dtype` from the group and raises `AttributeError`.
**Why.** No supported producer makes such a group, so the failure is a confusing crash in a damaged store.
**Done when.** The startup check requires an array before it accepts the marker and refuses a group with a clear error, with a test.

### A refused `zarr preallocate` leaves earlier arrays behind
**What.** `_refuse_ownership_change` in `src/firecube/ingestor/runtime/preallocate.py` fires per array inside the per-group loop of `preallocate_product`. Arrays declared before the refused one are already created, and earlier groups are materialized completely. Preallocate also rewrites the `zarr.json` of an existing regular coordinate in `materialize_regular_coord_array` (`src/firecube/core/zarr/coord_materialization.py`).
**Why.** A refused run exits 1 but changes files outside `.firecube/`.
**Done when.** Ownership refusals are decided for the whole plan before any array is created, and a test checks the target is byte-identical after a refused run.

### A `zarr preallocate` of a product with regular and irregular groups does not compare the irregular groups
**What.** The claimed branch of `preallocate_product` in `src/firecube/ingestor/runtime/preallocate.py` compares per-group coordinate windows and whole-extent groups only. An irregular group in neither set is not compared.
**Why.** A live ranged writer of such a group does not refuse the preallocate.
**Done when.** A test with a live ranged writer of the irregular group shows the refusal.

### `group_exists` ignores `group` in its fallback
**What.** `group_exists` in `src/firecube/core/zarr/validation.py` falls back to `zarr.open_group(store=store_target, ...)` without the group name and returns True when the store root opens.
**Why.** A missing group reads as present.
**Done when.** The fallback opens the named group and a test shows False for a missing group.

### A GenericZarr cube at `/` records span paths with a double slash
**What.** `src/firecube/ingestor/runtime/coverage.py` builds `state_array` as `f"{group}/{name}"`, giving `//name` for group `/`.
**Why.** Spans list `//<name>` array paths.
**Done when.** A root cube records `<name>` paths and a test pins them.

### CF005 reading of an undated `datetime64` time coordinate
**What.** `_check_cf005` in `src/firecube/core/cf/validator.py` reads the `units` attribute only, so a `datetime64` coordinate without `units` reports units `''`.
**Why.** The advisor flags a coordinate whose dtype carries the time encoding.
**Done when.** Decision recorded: the advisor reads the dtype, or flags it as now with a clearer message.

### A serial rerun resets a group attribute that `zarr metadata set` changed
**What.** `_setup_global_zarr_schema` in `src/firecube/ingestor/templates/direct_zarr.py` calls `RegionZarrWriter.set_group_attrs` for each declared group in every batch of a serial DirectZarr ingest, so 20 batches write the group `zarr.json` 20 times with the same bytes. A `resume_existing` rerun that skipped everything and a `force_reingest` rerun both reset a value set with `zarr metadata set` to the declared one, with exit 0. A windowed ingest on a preallocated cube writes none. `zarr metadata set` (`src/firecube/cli/zarr/metadata/_apply.py`, `apply_ad_hoc_zarr_metadata_revision` in `src/firecube/maintenance/zarr/metadata/adhoc.py`) warns when the attribute is one the plugin declares for that group, and needs an explicit flag to proceed.
**Why.** A curated attribute does not survive a serial ingest. The repeated write alone is harmless: one read and one write per batch and group.
**Done when.** `zarr metadata set` of a key that the plugin declares for the group warns that the next serial ingest resets it and refuses without the flag. A test sets such a key and finds the refusal without the flag and the revision with it. Another key is set without a flag.

### `zarr metadata consolidate` rewrites an image that equals the live documents
**What.** For an image written by zarr-python, `--dry-run` says "would write zarr.json" and the run writes it. The parsed document is equal before and after, the byte length is equal and one offset differs by key order. A second run says the image is current. The cause is not traced.
**Why.** The check for a current image compares bytes, not parsed documents, or the writer orders keys differently.
**Done when.** A parse-equal image is reported current and nothing is written, with a test on an image from zarr-python.

### A refused `zarr metadata set` leaves a failed run and a snapshot
**What.** Each refusal by class (a units change without `--allow`, `_FillValue`, a `firecube_` name, a reserved root attribute, removal of `firecube_static_written`, an unknown name without `--allow`) records a failed run and a `zarr-metadata-revision-before` snapshot. A refusal of an unknown node, an empty change or a missing confirmation records none. The cause is not traced: `_apply_step` in `src/firecube/maintenance/zarr/metadata/run.py` may start the run and take the snapshot before the plan is checked.
**Why.** Six refusals leave six failed runs and six snapshots, and the data stays unchanged.
**Done when.** A refusal by class writes no run and no snapshot, or the operator page says it does. A test counts runs and snapshots around a refusal.

### The `Product.zarr.metadata.set` docstring promises `MigrationPlanError` for a call that changes nothing
**What.** `src/firecube/_api/zarr.py` lists `MigrationPlanError: The call changes nothing`. A call whose values already hold, or that removes an absent attribute, returns outcome `adopted` and records a run and snapshots. Only a call with nothing to set or remove raises.
**Why.** The docstring says the call raises and it returns.
**Done when.** The docstring names the cases that raise and says that a call whose values already hold returns `adopted`.

## Control plane and claims

### The stale-image warning misses a batch that creates a static array and grows another group
**What.** `_grown_groups` in `src/firecube/ingestor/runtime/zarr/stale_image.py` reads the groups from `metrics["coverage"]`. A group that only gets a static array is not in the coverage.
**Why.** A batch that creates `side/lat` and grows `obs/value` prints no warning, and the image of `side` lacks `lat`. The docstrings of the module say "each group the run grew".
**Done when.** The run records the groups it grew beside `arrays_grew`, the check reads that list, and a test pins this case, a covered group and a nested parent.

### delete-span lets a doubled slash in an array name past the shared-paths guard
**What.** `_span_data_paths` in `src/firecube/core/controlplane/deletion.py` keeps a recorded name `default//a` as its own path, and the Zarr lookup reads it as `default/a`.
**Why.** A record that someone edited by hand can make `chunks delete-span` fill the array of another span. The engine writes no such name.
**Done when.** Both path sets drop empty path components, and a test refuses the case.

### delete-span does not guard two groups that record one root array
**What.** The shared-paths guard compares the spans of one group. Two groups that both record `/shared` over the same slots pass it.
**Why.** An aligned deletion in one group removes the data of the other.
**Done when.** The guard compares store paths across the groups of the product, with a test.

### delete-span raises KeyError when an active span outside the selection has no group
**What.** `_slots_held_by_active_spans` in `src/firecube/core/controlplane/deletion.py` reads the group of every active span. The refusal for a missing group covers the selected spans only.
**Why.** One damaged record of another run ends every `chunks delete-span` in a traceback.
**Done when.** The command names the damaged record and refuses, with a test.

### chunks list --include-replaced pairs a span with the span of a failed run
**What.** With `--include-replaced` the duplicate sweep of `list_spans_with_duplicates` pairs a complete span with the active-status span of a failed run.
**Why.** The duplicate warning names a failed run.
**Done when.** The sweep leaves out the spans of failed runs, or the warning says the run failed. A test pins it.

### No command frees a two-label store that has a started run or a held claim
**What.** On a store without `product.json` whose records name two labels, `chunks runs abandon` and `chunks claims clear` refuse with the label conflict, as every `chunks` command does. The label is checked at four places: the open, `open_for_writing` with the ledger upgrade, `_claim_path_for`, and the stamp of the run writer.
**Why.** The only way out is to remove a claim record and a run directory by hand.
**Done when.** `chunks runs abandon --run-id` and `chunks claims clear --domain` act under the label that the named record carries, on such a store only. They write no stamp and run no upgrade, `--all-stale` stays refused, and the label of the run record is unchanged after the abandon.

### chunks list hides one of two spans that share a slice and write different arrays
**What.** `_slice_dedupe_key` in `src/firecube/core/controlplane/manager.py` is the product, the group, the time bounds and the slot ranges. It does not hold the arrays.
**Why.** Two active spans of one slice that write different arrays show as one in `chunks list`, although each holds its own data.
**Done when.** The listing shows both spans, or the key holds the arrays.

### chunks runs list omits the run that a killed ingest left
**What.** After a killed ingest, `firecube chunks runs list` prints "No runs found" although the run exists in the store (`src/firecube/cli/chunks/_runs.py`, `ProductRecords.list_runs`).
**Why.** The operator cannot see the run that blocks the next ingest.
**Done when.** `chunks runs list` shows the killed run as `started` or `stale`, with a test that kills an ingest and lists.

### Refusal of an interrupted ingest ends with an incomplete abandon hint
**What.** The message "Abandon them first" (`src/firecube/ingestor/runtime/resume_guard.py`) leads to `chunks runs abandon --run-id`, which writes a tombstone marker. A tombstone keeps the run counted unfinished until `chunks runs abandon --all-stale` removes it after its stale age (`src/firecube/core/controlplane/repo.py`). The next ingest is refused again.
**Why.** The printed recovery does not work at once.
**Done when.** The message names the wait and the sweep, or `abandon --run-id` removes its own tombstone, with a test of the next ingest.

### OPERATION_FUNCTIONS names ChunkManager methods
**What.** The entries `clear_claim`, `write_checkpoint` and `delete_span` in `src/firecube/core/errors.py` name `ChunkManager` methods. A library refusal therefore tells a user to call an internal method.
**Why.** The advice is not callable through the public `firecube.Product`.
**Done when.** Each entry names the public method of `firecube.Product`.

### OPERATION_FUNCTIONS docstrings promise a dotted path
**What.** The docstrings of `OPERATION_FUNCTIONS` and `Operation` in `src/firecube/core/errors.py` call the value a dotted path. The value of `abandon_run` is a sentence.
**Why.** The docstrings are wrong.
**Done when.** Both docstrings say the value is the text a library caller reads.

### Library and CLI abandon check a damaged run differently
**What.** `p.chunks.runs.abandon` in `src/firecube/_api/chunks.py` refuses without `yes_i_really_mean_it` when `run.is_damaged` is true or `run.error` is a damage text. The command in `src/firecube/cli/chunks/_runs.py` tests `run.is_damaged` only, then passes `yes_i_really_mean_it=True`. Decide whether the CLI takes the same test and shows the warning.
**Why.** The CLI prompt does not warn for a run that the library refuses.
**Done when.** Both entries use one test, and a CLI test shows the warning.

### A deletion plan can be forged through ChunkDeletionPlan._records
**What.** `object.__setattr__` on `_records` of a `ChunkDeletionPlan` (`src/firecube/_api/chunks.py`) works. A forged plan removes a chunk that no record covers, and a deletion whose key falls outside the product still counts it in `deleted_chunks`. Every public route is closed. The fix keeps the records outside the plan object.
**Why.** The guard relies on a private field staying unwritten.
**Done when.** A test that forges `_records` is refused, and an outside key does not count in `deleted_chunks`.

### Footprint-filtered replay misses a span-key collision
**What.** `_replay_ledger_state` in `src/firecube/core/controlplane/_projection.py` and `_effective_run_entries` in `src/firecube/core/controlplane/repo.py` filter by footprint. For two spans with one key, the overlap question answers an empty list. Keep a span that shares a key with a span in the footprint.
**Why.** An overlap check misses a span.
**Done when.** A test with two spans of one key returns the overlap in the filtered replay.

### A damaged frozen segment of a complete run has no recovery path
**What.** One `events-*.jsonl` of a complete run holds a garbage line. `chunks runs abandon --run-id` exits 0 and leaves the run `complete`. The abandon command the refusal prints is a dead end, and `force_reingest` on the store is refused too.
**Why.** The store cannot be ingested into again, and no command repairs it.
**Done when.** A recovery for a damaged complete run is decided and built, and the strict `xfail` on `test_abandon_by_id_recovers_a_damaged_run_and_ingest_then_succeeds[segment_garbage_line]` in `tests/integration/test_damaged_run_records.py` is removed and passes.

### Two span calls can produce one span key
**What.** The key is built as `span_<run_id>_<batch_id>_<group>` in `src/firecube/core/controlplane/types.py`, so run `a`, batch `b`, group `c_d` and run `a_b`, batch `c`, group `d` both give `span_a_b_c_d`.
**Why.** Two spans collide on one key, so an overlap answer can be empty where a full replay returns the span.
**Done when.** A test builds both calls and gets two distinct keys, or the separator is refused in a part.

### A deletion admitted before an ingest starts keeps its claim while the ingest writes
**What.** An ingest checks only the exclusive maintenance claim (`check_exclusive_maintenance` in `src/firecube/core/controlplane/manager.py`). A deletion holds a different claim, so both can write payload at once.
**Why.** A deletion and an ingest can race on the same slots.
**Done when.** A test that starts an ingest while a deletion holds its claim sees one of the two refused.

### A resumed attempt that joins an earlier attempt loses the producer of its earlier segments
**What.** `LedgerRunWriter._inherit_footprint` in `src/firecube/core/controlplane/_ledger.py` replays earlier segments through `_note_footprint`. Only `append` sets the producer, so the ledger entry carries the producer of the new events only, or none.
**Why.** The ledger entry of a resumed run misstates who produced its spans.
**Done when.** A test resumes a run and the entry names the producer of all segments.

### A read scope on an absent control root can advance when a writer creates the store
**What.** `ChunkManager.history_read_scope` uses `run_entries_cache_scope` in `src/firecube/core/controlplane/repo.py`. The first span question on a store with no control root returns before it caches an empty run listing. After a second manager creates the store, later questions in the scope read the new runs. A second thread can also bypass the pin because `_layout` reads `_layouts` before the fresh set.
**Why.** Overlap and span-of-run answers change inside one scope.
**Done when.** A test creates the store between two questions of one scope and both answer alike.

### `list_runs` in a read scope is not pinned to the head of the span questions
**What.** `ManifestRepository._list_run_entries` in `src/firecube/core/controlplane/repo.py` lists the run directory at the first call of the scope. A run completed between the head pin and that call appears in the listing while span questions still answer at the earlier head.
**Why.** The scope has no single boundary for the run listing and the ledger view.
**Done when.** A test completes a run between the pin and the first listing and `list_runs` omits it.

### The stale sweep releases the claims of a run by run id, not by attempt
**What.** `_retire_attempt_claims` in `src/firecube/core/controlplane/manager.py` goes by run id. After a restart the old attempt is stale and the new one is live under the same run id, so a claim of the live attempt could be released for the old one.
**Why.** A live writer loses a claim. No test reaches it.
**Done when.** A test with a stale old attempt and a live successor leaves the successor's claims held.

### Two writers that join different upgraded runs share a commit token
**What.** `_commit` in `src/firecube/core/controlplane/_ledger.py` builds the token `<kind>:<attempt>`, and every upgraded run has the attempt `LEGACY_ATTEMPT`. Two such runs that end at the same ledger head build one token, so `Ledger.append` hands the second writer the first entry.
**Why.** The second completion raises `RunAlreadyTerminalError` and its `run.json` stays `started`.
**Done when.** A test ends two upgraded runs at one head and both complete.

### The upgrade refusals word a chronology the code cannot know
**What.** `_diverged` in `src/firecube/core/controlplane/_upgrade.py` says a run "ended after that" (after the fence). Two competing upgraders reach it for a run that ended before the fence. The refusal for a changed `schema.json` still ends "Run the command again."
**Why.** The message misleads the operator about what happened and what to do.
**Done when.** The competing-scan refusal states no chronology, and a test pins the text of both refusals.

### The sweep can report a run as abandoned when its successor started after the sweep listed the markers
**What.** `_sweep_attempts` in `src/firecube/core/controlplane/manager.py` decides a run is live elsewhere from the marker listing it already holds. A process that restarts a stale run after that listing is not in it, so the sweep lists the run as `abandoned` while its successor is live. A fix reuses the run record the sweep already reads for the settled attempt.
**Why.** The report names a live run as abandoned.
**Done when.** A test restarts the run between the listing and the settle and the report does not list it as abandoned.

### A renewed attempt keeps its old tombstone in the sweep
**What.** The `RENEWED` branch of `_sweep_attempts` in `src/firecube/core/controlplane/manager.py` continues before it appends to `settled_runs`, so the old tombstone stays.
**Why.** A renewed attempt leaves a tombstone behind that later sweeps meet again.
**Done when.** A test renews an attempt during a sweep and no stale tombstone remains.

### A writer that joins an attempt starts no marker heartbeat
**What.** `LedgerRunWriter._join` in `src/firecube/core/controlplane/_ledger.py` starts no `AttemptHeartbeat`, unlike `_open`. A maintenance run that a new process resumes works under a stale marker; only its exclusive claim keeps the sweep away.
**Why.** A resumed run without an exclusive claim can be swept as stale while it writes.
**Done when.** A test joins an attempt and the marker `hb` stays fresh.

### After a restore, no checkpoint exists until a later write
**What.** The restore skips `checkpoint/`, so readers replay the whole ledger. `checkpoint_hook` in `src/firecube/core/controlplane/repo.py` writes one only at a multiple of `CHECKPOINT_INTERVAL` or after a long tail.
**Why.** Every read of a restored store replays the ledger until some later write.
**Done when.** A restore of a ledger longer than the checkpoint interval ends with a checkpoint, or the first read after a restore is bounded.

### A writer kept after a failed `finalize` keeps its heartbeat thread
**What.** `LedgerRunWriter.finalize` in `src/firecube/core/controlplane/_ledger.py` leaves the `AttemptHeartbeat` running when it fails and the writer is kept. A CLI run ends with its process; a Python caller keeps the writer.
**Why.** In a long-lived process the marker of a dead attempt stays fresh and blocks the sweep.
**Done when.** A test fails `finalize` on a kept writer and the marker goes stale.

### The upgrade removes other manifests after its check that no one else finished
**What.** `_remove_other_manifests` in `src/firecube/core/controlplane/_upgrade.py` runs after the check. A checkpoint another process publishes in between is removed while the hint still names it.
**Why.** Answers stay right and read cost grows until the next checkpoint.
**Done when.** A test publishes a checkpoint in that window and the upgrade keeps it or repairs the hint.

### Maintenance code calls private run readers of `ChunkManager`
**What.** `_scan_runs` and `_list_run_journals` are called from outside `manager.py` in `src/firecube/maintenance/` (11 call sites in `adopt.py`, `revision_history.py`, `rechunk/journal.py`, `rechunk/guarantee.py`, `upgrade/upgrade.py`, `_journal.py` and `archive/incremental.py`).
**Why.** Maintenance depends on private methods, and a rename in the manager breaks them.
**Done when.** A public question method on the manager replaces them and a search for the private names outside `manager.py` is empty.

### The guard compares groups only where both runs carry a slot range
**What.** `scopes_meet` would admit three cases that stay refusals. A ranged start of group a meets a live range-less run of group b. A range-less start of group a meets a run of group b. `claim_coord_materialization_window` meets a serial peer of another group.
**Why.** A start is refused beside a run of another group.
**Done when.** Each case compares the groups.

### A write that `on_batch_success` makes is not waited for on interrupt
**What.** An interrupted ingest waits for its batches and for its startup and completion writes. It does not wait for a write of the `on_batch_success` hook or for a thread that a plugin starts.
**Why.** Such a write can land after the failure record and after a later start is admitted.
**Done when.** The interrupt waits for those writes, and a test holds one.

### A recapture of the run-record goldens rewrites three cells that the comparison refuses
**What.** `FIRECUBE_RECAPTURE_GOLDEN` rewrites the `append_ingest`, `release_create` and `stale_sweep` cells of both goldens of `tests/integration/test_run_record_backward_compat.py`. The comparison then fails on them.
**Why.** A maintainer who recaptures the goldens gets a red test and no way to a green one.
**Done when.** A recapture at the current commit leaves a comparison that passes.

### A colliding admission-claim create costs two claim reads
**What.** After a refused create, the claim service reads the held record. The retry then polls it again.
**Why.** The goal is one read for each retry.
**Done when.** An operation-count test shows one read for each retry.

### The concurrent-runs figure shows the old admission decision
**What.** `docs/assets/images/firecube-concurrent-runs-admission-light.svg` and its internal `<desc>` admit every forced run before the damage check. They admit an equal-range resume without staleness.
**Why.** The figure contradicts the rules of the page that shows it.
**Done when.** The figure, its dark pair and their `<desc>` show the current decision.

### The rename of `list_chunks` to `list_spans` stopped at the manager
**What.** `list_chunks` still exists on the repository (`src/firecube/core/controlplane/repo.py`) and the projection, with callers in `manager.py`, `deletion.py`, `_wal_writer.py` and the replacement listing in `src/firecube/ingestor/runtime/recording.py`. Mapping that listing to `list_spans(include_replaced=True, group=...)` returns the span of a later failed run, not of the run that replaced it.
**Why.** Two names for one listing, and the second cannot yet replace the first.
**Done when.** The replacement listing is rebuilt from the ledger and no caller of `list_chunks` remains.

### The public run writer accepts `''`, `'.'` and `'..'` as run ids
**What.** `_validate_run_id` in `src/firecube/core/controlplane/_paths.py` rejects an empty id, `.`, `..` and an id with an empty segment, but `RunEventWriter` in `src/firecube/core/controlplane/events.py` joins `runs/<run_id>` without calling it first. An engine run that bypasses the two doors (`Product.ingest` and the CLI refuse `run_id`) accepted `.`, `..` and `a/b`. `..` wrote `run.json` and the event files into `.firecube/` itself, and a 300-character id failed with `File name too long` after the run had started.
**Why.** A run record written outside its run directory corrupts the control plane. The decision keeps the refusal of an external run id and checks the id where the run record is written.
**Done when.** `RunEventWriter` calls `_validate_run_id` before the upgrade and before any path is built, with a test for `''`, `.`, `..` and `a/b`.

### `write_checkpoint` stamps `product.json` on a store without a label
**What.** `ChunkManager.write_checkpoint` in `src/firecube/core/controlplane/manager.py` calls `_stamp_label` before `ManifestRepository.write_checkpoint` returns early for a store with no ledger.
**Why.** A library call on an unlabelled store writes a label file though it has nothing to checkpoint.
**Done when.** A test calls it on an unlabelled store with no ledger and no `product.json` appears.

### `ClaimHandle` has no public method that stops its heartbeat
**What.** `MaintenanceRun` stops the heartbeat of a claim it cannot release by setting the private event `ClaimHandle._stop` (`_stop_heartbeat` in `src/firecube/maintenance/_run.py`; `ClaimHandle` is in `src/firecube/core/controlplane/claims.py`).
**Why.** Maintenance reaches a private field of another module.
**Done when.** `ClaimHandle` has a public stop method and `_run.py` uses it.

### The heartbeat stop of a maintenance run does not survive a second interrupt at its entry
**What.** `MaintenanceRun._stop_heartbeats` in `src/firecube/maintenance/_run.py` repeats the stop up to `_RELEASE_ATTEMPTS` times after an interrupt inside the stop. An interrupt that arrives before the first attempt skips the stop.
**Why.** In a long-lived host process the claim keeps its heartbeat and does not go stale.
**Done when.** A test that interrupts at the entry still stops every heartbeat.

### A multi-group direct refusal hides the committed group from the default listing
**What.** A DirectZarr ingest that writes group a and is then refused on group b records the run `failed`. The span of group a is absent from the default projection; `include_replaced=True` shows it.
**Why.** Committed data looks absent from `chunks list`.
**Done when.** After such a run, a test finds the committed span of group a in the default listing.

### On a store with the old layout a terminal record reads `run.json` and then replaces it without a condition
**What.** On a driver with no conditional write, `_refuse_terminal_run` in `src/firecube/core/controlplane/_wal_writer.py` reads the status first and the old-layout replace carries no condition. A stalled process that reaches `record_maintenance_completed` or `record_maintenance_failed` after another process abandoned the run can win that window. The callers differ in what they do with `RunAlreadyTerminalError`.
**Why.** The abandon is lost. On a ledger store the first terminal entry decides, so only the old layout is exposed.
**Done when.** The old-layout replace is conditional, or the old layout is dropped, and a test with a second writer shows the abandon kept.

### Ingest does not refuse a terminal record for a run that another process ended
**What.** `ingest` and `zarr index rebuild` pass `refuse_ended=False` in `src/firecube/ingestor/runtime/recording.py` and `index_record.py`, so a stalled ingest that another process abandoned can overwrite the abandon.
**Why.** The refusal was tried and reverted because it cost two storage requests more on fsspec and three on obstore against a budget of one.
**Done when.** The refusal costs exactly one extra request on both drivers, measured with the command-cost harness, and a test shows the abandon kept.

### The stale sweep skips the claim domains of `archive create` and `chunks delete`
**What.** `ChunkManager.abandon_stale_runs` protects a run only through the product's exclusive maintenance claim. `archive create` runs with `exclusive=False` and `chunks delete` takes a claim domain named for its operation, so the sweep does not look at either.
**Why.** A live run of that kind can be abandoned once its run record turns stale.
**Done when.** The sweep skips a run that holds a fresh claim of either domain, and a test with a live `archive create` shows it skipped.

### The ended-run memory of the control-plane run writer never shrinks
**What.** `_ended` in `src/firecube/core/controlplane/_wal_writer.py` gains one entry for each terminal run the writer records and is never pruned.
**Why.** A long-lived repository object keeps every entry.
**Done when.** The memory is bounded or cleared when a run's writer is dropped, and a test records many runs and sees it stay bounded.

### The held-claim check compares the owner id, not the claim incarnation
**What.** `is_exclusive_maintenance_holder` in `src/firecube/core/controlplane/manager.py` compares the domain and `owner_id`. A claim that another process cleared and took again under the same owner id passes `require_exclusive_maintenance`.
**Why.** A writer can continue under a claim it no longer holds.
**Done when.** The check compares an incarnation or heartbeat token, and a test with a cleared and retaken claim refuses.

### A kill between the claim and the start record of a maintenance run leaves a claim that `chunks runs abandon` cannot release
**What.** `MaintenanceRun.claimed` in `src/firecube/maintenance/_run.py` acquires the claims before `start` records the run. A kill in between leaves a claim with no run to abandon. This holds for `release create` and `archive restore` among others. `chunks claims clear` releases it.
**Why.** The recovery page for an abandoned run does not apply.
**Done when.** A kill before the start record is recoverable with `chunks runs abandon`, or the recovery page names `chunks claims clear` for it, with a test that kills in the window.

### Producer identity covers ingest and preallocate only
**What.** Index rebuild, archive, delete, scrub, `consolidate-time-coord` and `multires` record no producer. The producer sits on the `run_started` event, and the completed event of an ingest keeps it out, so the projected run meta of a completed ingest has none.
**Why.** `latest_producer` finds none for those runs.
**Done when.** `register_run` takes a separate terminal meta in `recording.py` and a completed ingest has a producer in its projected run meta.

### Canonical-JSON copies are not merged
**What.** `src/firecube/core/controlplane/types.py`, `src/firecube/core/slot_index.py`, `src/firecube/core/index_resolve.py` and `src/firecube/ingestor/runtime/producer.py` each hold a copy of the canonical-JSON dump. They feed stored identity hashes.
**Why.** Copies can drift apart and change a stored hash.
**Done when.** One shared helper replaces them after a hash-stability test pins every current hash.

### Sharded time coordinates are claimed by inner chunk, and their layout depends on the creator
**What.** `ChunkManager.claim_coord_materialization_window` in `src/firecube/core/controlplane/manager.py` compares a sharded coordinate by its inner chunk (`chunk_axis_range`), so two windows in different inner chunks of one shard are admitted. An observed (`mode="floor"`) preallocate makes unsharded `min(256, slots)` chunks (`resolve_coord_chunks`), while grid or irregular preallocate and ingest use the largest divisor of the shard (`_divisor_chunks` in `src/firecube/core/zarr/guard/_layout.py`).
**Why.** One coordinate declaration gets different layouts depending on who creates it, and a shard can be written by two owners.
**Done when.** A sharded coordinate is claimed by its shard and every creator produces one layout, with a test for each.

### A failed listing makes the next WAL segment index 0
**What.** `_discover_next_part_index` in `src/firecube/core/controlplane/events.py` returns 0 on any listing error, and `_write_segment` opens the segment with mode `"w"`.
**Why.** `flush` can then replace `events-00000.jsonl`, the first segment of the run. The readers in `_wal_reader.py` already raise `ControlPlaneCorruptionError` on a failed listing.
**Done when.** A failed listing raises `ControlPlaneCorruptionError` and no segment is overwritten, with a test using a failing `ls`.

### Run segment files sort lexically past 99999 segments
**What.** `events.py` names segments `events-{index:05d}.jsonl`, and `_segment_paths` in `src/firecube/core/controlplane/_wal_reader.py` sorts them by URI string.
**Why.** Replay goes out of order once a run has more than 99999 segments.
**Done when.** Segments sort by their numeric index, with a test across the 99999 to 100000 boundary.

### Two time-coordinate consolidations share one run id
**What.** `TIME_COORD_CONSOLIDATION_RUN_ID` (`time-coord-consolidation`, in `src/firecube/core/controlplane/types.py`) is the run id of every consolidation, recorded from `src/firecube/core/controlplane/manager.py`.
**Why.** Two consolidations of one product can lose events of one another.
**Done when.** Each consolidation records under its own run id, or a second one is refused, with a test.

### The delete `--pattern` glob does not escape regex characters
**What.** `ManifestRepository._matches_pattern` in `src/firecube/core/controlplane/repo.py` replaces `*` and `?` in the pattern and uses the rest as a regular expression, so `.` matches any character.
**Why.** A pattern selects more runs than it names.
**Done when.** A pattern with a literal `.` matches only that character, with a test.

### The lost-response heartbeat has only a fake as test
**What.** `_CasFilesystem` in `tests/unit/test_claim_heartbeat_warning.py` checks validators and keeps the writes that commit. No test drives a real driver through a write that commits and loses its response.
**Why.** The reconciliation of a lost response is untested on a real driver.
**Done when.** A test against the local fsspec and obstore drivers injects a lost response after a committed write and asserts the handle state.

### Archive restore of a missing `.tgm` file names no missing file
**What.** `tgm_product_label` in `src/firecube/core/archive/tensogram/restore.py` returns `None` when the file cannot be opened.
**Why.** `archive restore` without `--product-name` then says the archive records no label instead of saying the file is missing.
**Done when.** Restoring a nonexistent `.tgm` without `--product-name` names the missing file.

### An unparsable claim record lets a foreign label through
**What.** `_read_json` in `src/firecube/core/controlplane/product_label.py` returns `None` for text that is not JSON, so `_label_from_records` skips that record.
**Why.** An unlabelled store with a damaged claim record accepts a label that the record would have refused.
**Done when.** A damaged claim record raises a corruption error in the label check, shown by a test.

### Cached run-event writers outlive a deleted store
**What.** `ManifestRepository._writers` in `src/firecube/core/controlplane/repo.py` caches a writer per product and run, and `_wal_writer.py` reuses it.
**Why.** A store deleted and created again can receive a stale writer.
**Done when.** A test deletes and recreates a store in one process and the next run writes through a fresh writer.

### Label stamp runs before argument and compaction checks
**What.** `ChunkManager.take_snapshot` stamps an observation snapshot before `_check_take` validates, and `write_checkpoint` stamps before `_assert_compaction_allowed` refuses.
**Why.** A refused call can leave a new `product.json` in a store that had none.
**Done when.** A refused observation snapshot and a refused checkpoint leave an unlabelled store without `product.json`.

### A base run id containing `__group=` reads as a pod run id
**What.** `parse_pod_run_id_slot` in `src/firecube/core/controlplane/repo_utils.py` decodes the group with a regular expression.
**Why.** Recovery can attribute a base run to a group.
**Done when.** A base run id with `__group=` is not parsed as a pod run id, shown by a test.

### Index-mirror and schema claims can lose a root-document edit
**What.** `ChunkManager._write_root_mirror` and `set_group_attrs` in `src/firecube/core/zarr/region_writer.py` each edit the root `zarr.json` under their own authority.
**Why.** Two processes with different claims can interleave and drop an edit.
**Done when.** A test interleaves both writers or a document names the guarded order.

### Two group comparisons read the group raw
**What.** `_slice_dedupe_key` in `src/firecube/core/controlplane/manager.py` compares `span_meta["group"]` as recorded, and the slot-group check in `src/firecube/ingestor/runtime/resume_guard.py` does not normalise `""` against `"/"`.
**Why.** The spellings `""` and `"/"` name the root group and compare as different.
**Done when.** Both normalise the group before comparing and a test covers `""` and `"/"`.

### A DirectZarr span records a `state_array` DirectZarr never creates
**What.** `src/firecube/ingestor/runtime/coverage.py` sets `<group>/firecube_timestamp_state` for every span and `recording.py` persists it.
**Why.** The record names an array that does not exist.
**Done when.** Decision recorded: stop recording it for DirectZarr, or make the field optional.

### An upgraded store reads the whole run history on each refused plain rerun
**What.** `failed_with_spans` in `src/firecube/core/controlplane/_checkpoint.py` counts a failed run when its footprint names a group or when the entry came from the upgrade (`_UPGRADE_OP_PREFIX`), whatever its segments hold, and the count never decreases. `ResumeGuard._active_failed_run_spans` then asks `ChunkManager.failed_runs_may_hold_spans` and lists every run. `LegacyUpgrade` in `src/firecube/core/controlplane/_upgrade.py` already scans each run directory once, so at upgrade count only a failed run that wrote a span. A store that was already upgraded keeps its count.
**Why.** Measured: a refused plain rerun costs about 5 storage calls per prior run on an upgraded store with one old failed run (1062 calls at 200 runs, 41 with no failed run). A store born in the ledger layout is flat when its failed run wrote nothing (44 calls at 10, 50 and 200 runs). An admitted ingest and `resume_existing` are flat. Only the refusal pays.
**Done when.** A flat-cost test passes for an upgraded store with one failed run: a refused plain rerun makes the same number of calls at 10 and at 200 prior runs. The case has a row in `tests/architecture/test_command_cost_rows.py`.

### A claim taken over after the last confirmation read is not seen before the terminal record
**What.** `ClaimLossLatch.confirm_held_claims` in `src/firecube/core/controlplane/claims.py`, called by `BaseIngestor.run` in `src/firecube/ingestor/runtime/base.py`, and `MaintenanceRun.check_claims` in `src/firecube/maintenance/_run.py`, called by `MaintenanceRun.complete`, read each held claim once and write nothing. The terminal record follows (`register_run`, `record_maintenance_completed`). That write is conditional on the run state (`RunAlreadyTerminalError`), not on the claim. A claim that another process clears and takes between the read and the write is not seen.
**Why.** A run can record `complete` for work whose claim another writer already holds. The claim protocol fences claim records only, so the final read is the last check.
**Done when.** A test that clears and retakes a claim between the last confirmation read and the terminal record write ends with the run recorded `failed` with `ClaimLostError`, for an ingest run and for a `MaintenanceRun`.

### A marker-covered claim is created before its attempt marker is read
**What.** `ManifestRepository.acquire_claim` in `src/firecube/core/controlplane/repo.py` calls `claims.acquire` first. For a region, Parquet path, append or schema claim it then reads the attempt marker through `LedgerRunWriter.refuse_ended_marker`, and only for a writer that the same `ChunkManager` holds (`self._writers`). A manager that holds no writer for the owner id reads no marker.
**Why.** Between the create and the refusal, the claim of an ended attempt exists and a reader of the claim sees it held. A sweep that tombstoned the marker before it listed the claims is outrun only for a writer of the same manager.
**Done when.** `acquire_claim` refuses an attempt whose marker is a tombstone or gone before it writes the claim, and a test that tombstones the marker first finds no claim record written.

### A failed read of a claim record during acquire reads as corruption
**What.** `FilesystemClaimService._read_record` in `src/firecube/core/controlplane/claims.py` maps any `OSError` of the read to `ControlPlaneCorruptionError`. `_take_over_released` calls it when the create finds a record, so `acquire` raises that error for a read that failed and not for a record that is corrupt. The convergence loops catch `ClaimConflictError` only.
**Why.** A transient read error stops a loop that would retry on a conflict, and the operator reads "Unable to read claim file" as damage in the control plane.
**Done when.** A failed read raises an error of its own that the convergence loops treat as retryable, or `acquire` raises `ClaimConflictError` for it, and a test with a failing read during acquire shows the loop retries.

### `list_spans(include_replaced=True)` hides one of two duplicate active spans
**What.** `ChunkManager._deduped` in `src/firecube/core/controlplane/manager.py` runs `_dedupe_active_spans` on every listing, and `include_replaced=True` is no exception. Two active spans of one slice then show as one, although the option is documented as every recorded span.
**Why.** A listing that names itself complete leaves out a span.
**Done when.** A listing with `include_replaced=True` returns every recorded span, with a test that records two active spans of one slice.

### `SpanInfo` has no `replaced_by` attribute
**What.** `_event_processor.py` and `_checkpoint.py` in `src/firecube/core/controlplane/` write `replaced_by` into the span record. `SpanInfo` in `src/firecube/core/controlplane/types.py` has `replaces` and `replaced_at` and no `replaced_by`, so the replacing run is visible only in the raw record.
**Why.** A caller of `list_spans` cannot name the run that replaced a span without reading the record.
**Done when.** `SpanInfo` carries `replaced_by`, with a test on a replaced span.

### `list_spans()` returns schema verification records with no group and no slots
**What.** A record written by `record_schema_verification_event` in `src/firecube/core/controlplane/_wal_writer.py` has the key `<run id>:schema_verification:<group>`. `list_spans()` returns such records beside the spans, with no group, no slots and a `status` of `None`.
**Why.** A caller that reads every row of the listing as a span meets rows that are not spans.
**Done when.** The listing leaves them out, or marks them by a documented `chunk_type`. A test pins it.

### The duplicate warning of `chunks list` advises a `force_reingest` that can add another duplicate
**What.** `_duplicate_spans_warning` in `src/firecube/cli/chunks/_list.py` says "Ingest these slots again with --option force_reingest=true". `_list_prior_active_spans_for_replacement` in `src/firecube/ingestor/runtime/recording.py` looks up the span to replace by the whole slice meta except the run id and the time bounds. A plugin option that is part of the slice meta and differs between the runs leaves the old span active, so the advised run adds a third span.
**Why.** The advice makes the state it warns of worse when the slice identity differs.
**Done when.** The warning names the condition for the advice, which is the same slice meta and the same option values, or states how to remove a span. A test pins the text.

### The control-plane specification says a damaged run blocks writers, and a complete run with a damaged `run.json` blocks nothing
**What.** `docs/reference/control-plane-spec.md` says a `damaged` run blocks writers and that a reader of the spans refuses it. For a run that is complete in the ledger with an emptied or truncated `run.json`, `chunks runs list` shows `damaged: unreadable_run_meta`, the status column reads `complete`, and ingest, `chunks list`, `chunks delete-span --dry-run` and `chunks compact rebuild` run on. The cause is not traced: admission may read the ledger status and ignore `run.json`.
**Why.** The normative text and the behaviour differ for one state.
**Done when.** Either a damaged `run.json` of a complete run blocks writers and readers as the specification says, or the specification names this case and its effects. A test pins the chosen rule.

### `chunks compact status` reports a healthy checkpoint when a block is missing or corrupt
**What.** With one missing and one corrupt block, `status` exits 0 with a normal report. `chunks list` falls back to the ledger with a warning, and `rebuild` reports two repaired blocks. Only a damaged `_hint.json` makes `status` exit 1. The cause is not traced: `status` may read only the hint and the manifest.
**Why.** The docs tell an operator to use `status` to find a damaged checkpoint.
**Done when.** `status` checks the blocks and exits 1 when one is missing or corrupt, with a test for each case.

### `adopt` and `snapshot take` upgrade the layout silently, and `chunks compact rebuild --dry-run` does not say it would
**What.** `snapshot take` is documented as an observation that takes no claim, and on an old-layout store it upgrades the ledger. `adopt` leaves schema v3 and a ledger-upgrade run. The dry run of `rebuild` prints the same text as a rebuild that does not upgrade. The cause is not traced.
**Why.** The docs say the first writer upgrades and `rebuild` is the explicit upgrade. A store changes format without a line of output.
**Done when.** A command that upgrades says so in its output and in the dry run, or `snapshot take` does not upgrade. A test pins it.

### A slot-range `resume_existing` ingest refused by a live release is told to abandon the release run
**What.** Without `force_reingest`, the guard in `src/firecube/ingestor/runtime/resume_guard.py` prints "Non-range run 'release-...' is active ... Abandon it first" and the abandon command. The maintenance admission, which names the exclusive maintenance and says to retry, comes later in `src/firecube/core/controlplane/manager.py` and is not reached.
**Why.** `docs/concepts/maintenance-runs.md` gives the retry message. The guard sends the operator to abandon a live maintenance run.
**Done when.** The guard leaves a maintenance run to the admission, with a test of the message for a live release.

### A killed deletion keeps its claims when the kill comes before its `run.json` exists
**What.** A kill before the deletion writes its `run.json` leaves the claims of the deletion in place. This happens at 8 of about 54 crash points. The recovery is the stale sweep, `chunks claims clear --domain`, the stale sweep again and a re-run of the deletion.
**Why.** The operator needs a manual claim clear to finish a deletion that was killed early.
**Done when.** A killed deletion releases its claims at every crash point. The fix belongs with the entry "A span removal whose record fails still completes", and a crash-point test shows it.

### Two checkpoint repairs at one ledger head can leave the hint naming a superseded manifest
**What.** Two writers that repair the checkpoint at the same ledger head can leave `_hint.json` naming a manifest that the other writer replaced. Readers recover through the ledger. `chunks compact status` fails until a verified checkpoint write heals the hint. The race was reproduced on both local drivers.
**Why.** An operator who reads `chunks compact status` sees a failure that no operator action caused.
**Done when.** A test forces two repairs at one head, and the hint names a manifest that exists afterwards. Alternatively, the specification states the behaviour and how it heals.

### A committed segment deleted under a checkpoint goes unnoticed
**What.** If a checkpoint covers a committed segment and someone deletes the segment, no read notices. The listings, `chunks compact rebuild` and the resume ingest answer from the checkpoint. The resume skips the slots that the segment held. `chunks list --include-replaced` prints "No chunks found" and exits 0. Without a checkpoint, the reads refuse and name the segment.
**Why.** The segment digests do not cover a deleted segment, so a loss of control-plane records looks like an empty history.
**Done when.** A read that relies on a checkpoint refuses or warns when a segment that the checkpoint covers is missing, with a test. Alternatively, the specification states that a checkpoint is trusted over its segments.

## Maintenance commands

### A scrub lists the chunks of every product
**What.** `run_scrub` in `src/firecube/core/zarr/scrub.py` calls `create_deletion_plan()` with no filter. The first call lists every span of the control plane, and the cost gate does not cover `run_scrub`.
**Why.** A scrub reads the whole history before it replaces the chunks of its plan.
**Done when.** The plan is filtered to the scrubbed scope, or a cost row covers `run_scrub`.

### A span removal whose record fails still completes
**What.** `delete_spans` and `execute_deletion` in `src/firecube/core/controlplane/deletion.py` collect a `ManifestError` of the span removal in a list, then record the maintenance run complete after the payload was filled. `ReplanLimitError` joins that list.
**Why.** The run reads `complete` while its span records were not removed.
**Done when.** The deletion records the run failed and exits 1 after a record-removal error, and the four tests pass with their `xfail` marks removed.

### `chunks delete` and `zarr scrub` keep a run lifecycle of their own
**What.** `DeletionEngine.execute_deletion` in `src/firecube/core/controlplane/deletion.py` records start, completion and failure with its own methods and catches `Exception`, so Ctrl-C leaves the run `started`. `MaintenanceRun` records `failed` and exits 130, but `firecube.core` must not import `firecube.maintenance` (`tests/architecture/test_core_independence.py`).
**Why.** The two commands end differently from every other maintenance command.
**Done when.** The lifecycle sits in a module core can import, or the engine moves, and Ctrl-C on `chunks delete` records the run `failed` and exits 130.

### A refusal can drop its abandon hint, and a failed run record can drop the maintenance failure record
**What.** `MaintenanceRun._refusal` in `src/firecube/maintenance/_run.py` returns the refusal without the abandon commands when `get_product_root` raises. `MaintenanceRun._record_failure` writes no maintenance failure record when the run failure record raises.
**Why.** An operator is left with no next command, or with a run that has no failure record.
**Done when.** Each case has a test and either names the abandon command or records the failure.

### The `zarr metadata apply` refusal for unplanned documents names no restore run
**What.** The refusal in `src/firecube/maintenance/zarr/metadata/apply.py` for documents in neither the planned before nor after state says "stop the writer that changed them". After a killed restore it names no restore run.
**Why.** The operator is told to stop a writer that is not running.
**Done when.** The refusal names the interrupted restore run and its abandon command when a journaled restore explains the state.

### `chunks runs abandon --run-id` fails on a legacy store with no label when a stray file sits under `runs/`
**What.** The command exits 1 on both drivers. `open_product` in `src/firecube/core/product/open.py` takes the label from the records, and `_run_labels` in `src/firecube/core/controlplane/product_label.py` reads `runs/<name>/run.json` for every entry, which raises for a file at `runs/<name>`.
**Why.** The abandon is meant to recover a damaged run, and this store is the exception. Skipping non-directory entries is not enough, because a store holding only a stray file then has no trustworthy label.
**Done when.** An explicit recovery or adoption policy for such a store exists and the abandon follows it.

### `maintenance/zarr/upgrade/upgrade.py` is over a thousand lines
**What.** `src/firecube/maintenance/zarr/upgrade/upgrade.py` has 1110 lines. `plans/STYLE.md` says to split a growing module before adding more.
**Why.** The rechunk, release, archive and metadata revision engines are split; this one is not.
**Done when.** The module is split by responsibility with no behaviour change and the tests pass.

### A DirectZarr append on an adopted store needs an index record
**What.** `adopt` writes no index record, so the second run of `direct_zarr_capable_test_plugin` on an adopted store exits 1 with "zarr root attrs have resolved-index identity hash but no control-plane record".
**Why.** An adopted store cannot be appended to by a DirectZarr plugin.
**Done when.** A test adopts a store and appends twice, or the refusal names the command that writes the record.

### A failed metadata revision run cannot be set aside
**What.** `abandon_run` skips terminal runs, so a `failed` revision run stays. `_prior_runs` in `src/firecube/maintenance/zarr/metadata/resume.py` replays the journal of the latest failed run and refuses the step after a later change of a planned document, an unplanned drift or a new distribution version. The operator restores the documents by hand.
**Why.** There is no command to retire the failed run. Its name and shape are undecided.
**Done when.** An explicit abandon of a failed revision run keeps the earlier events and the journal and lets `_prior_runs` skip the run, with a test after a failed `zarr metadata apply`.

### `zarr preallocate --dry-run` skips the exclusive maintenance claim check
**What.** The dry-run branch of `preallocate_product` in `src/firecube/ingestor/runtime/preallocate.py` returns before any `check_exclusive_maintenance` call.
**Why.** A held claim makes the real run exit 1 and the preview exit 0.
**Done when.** A test holds a maintenance claim and the preview exits non-zero like the real run.

### Glob characters in an S3 product name reach `rm` in `delete-span`
**What.** `_delete_span_by_chunk_keys` in `src/firecube/core/controlplane/deletion.py` calls `fs.rm(uri, recursive=False)`, and non-recursive s3fs `rm` still expands glob characters.
**Why.** A product name or key with a glob character can delete objects of another product. The chunk-record delete already uses a literal delete.
**Done when.** `delete-span` deletes through the literal single-object delete, and a test on a key with `*` removes only that object.

### `execute_deletion` drops manifest records after a failed storage delete
**What.** In `execute_deletion` of `src/firecube/core/controlplane/deletion.py`, the manifest removal runs for every planned chunk even when `_delete_from_storage` returned `storage_errors`.
**Why.** `chunks delete` prints `Storage errors: 1` and exits 0, and the control plane then has no record of the object that remains.
**Done when.** Records of objects whose storage delete failed are kept, `--manifest-only` is unchanged, and a test with a failing delete shows the record still present.

### `chunks delete-span` fails on a span with no recorded arrays
**What.** `DeletionEngine` in `src/firecube/core/controlplane/deletion.py` appends the error `missing span.arrays` for a span whose `arrays` list is empty, and the command exits 1.
**Why.** A span with no coverage holds nothing to delete, yet it makes the whole command fail while the populated spans are still removed.
**Done when.** A span with no arrays is a no-op that exits 0, and a test with such a span passes.

### Legacy spans without a recorded time dimension trust the default name
**What.** `resolve_span_time_dims` in `src/firecube/core/controlplane/time_dim.py` falls back to `default` when a span records no `time_dim_name` and has no readable state array.
**Why.** A spatial axis named like the default can be taken for time, and `delete-span` then deletes chunk keys along that axis.
**Done when.** Such a span is refused, or resolved from the array metadata, and the refusal covers no more spans than the ambiguity needs.

### `delete-span` zero-fills integer arrays that have no fill value
**What.** `_fill_value_for_array_write` in `src/firecube/core/controlplane/deletion.py` returns `0` for an integer array with no zarr `fill_value` and no CF time units.
**Why.** A deleted span of such a variable cannot be told from data.
**Done when.** Decision: encode a `_FillValue` when such a variable is written, or make `delete-span` warn when it zero-fills an integer array with no declared fill.

### A metadata change walks the store root seven times
**What.** One `zarr metadata set` lists the store root 7 times (measured). Five are whole-hierarchy walks by `enumerate_metadata_documents` in `src/firecube/core/zarr/metadata_documents.py`: the plan in `apply_ad_hoc_zarr_metadata_revision`, the re-enumeration in `_apply_step` (`src/firecube/maintenance/zarr/metadata/run.py`), `take_snapshot_for_product` (`src/firecube/core/controlplane/metadata_snapshots.py`) and two in `apply_metadata_plan` (`src/firecube/maintenance/zarr/metadata/apply.py`). Two are top-level listings of the admission in `src/firecube/maintenance/_run.py`.
**Why.** A change makes about 280 requests on local and S3 stores and the figure is flat in the number of chunk objects (7 against 97 objects). The walks list directories only, so the cost grows with groups and arrays. Most requests are control-plane reads (145 to 204).
**Done when.** A metadata change walks the hierarchy once, proven by a cost test that pins the number of walks.

### Failed multires build leaves a partial layer with no run record
**What.** `zarr multires` (`ProductZarr.multires` in `src/firecube/_api/zarr.py`, `ZarrMultiresBuilder.build` in `src/firecube/core/zarr/multires.py`, `build_multires_layers` in `src/firecube/core/zarr/layers.py`) checks `check_exclusive_maintenance` once, takes no claim, records no run and does not remove a layer whose write failed.
**Why.** A failure part way leaves a half-written layer. No run record names it, `zarr validate` still reports the group valid, and a writer that starts during the build is not stopped.
**Done when.** `zarr multires` runs on `MaintenanceRun` like the other maintenance commands, and a forced failure of a layer write leaves a failed run record and no partial layer, or a record that names the layer.

## Archive and release

### snapshot take accepts a Parquet directory, release create and archive create refuse it
**What.** `snapshot take` on a labelled Parquet directory exits 0 and prints `Documents: 0`. `release create` and `archive create` exit 1 with "No Zarr v3 root metadata found". All three open the product with `format="zarr"` (`src/firecube/cli/snapshot/_common.py`, `src/firecube/cli/release/_common.py`, `src/firecube/cli/archive/_create.py`) and check no format.
**Why.** `snapshot take` records an empty snapshot of a product it cannot snapshot.
**Done when.** All three commands refuse a non-Zarr product with the same message and exit code.

### restore_preflight docstring contradicts the code
**What.** `src/firecube/maintenance/archive/restore_preflight.py` says "The run records a refused run". The claim refusal records no run and writes nothing into the target.
**Why.** The docstring is wrong.
**Done when.** The docstring states what the code does.

### The `s3-versions` inventory still lists `schema.json`
**What.** `_version_inventory` in `src/firecube/maintenance/release/versions.py` skips only the keys `excluded_from_inventory` names, and that function does not name `schema.json`. The digest inventory skips it because the upgrade rewrites it.
**Why.** An upgrade after the inventory makes the version inventory report a changed key.
**Done when.** The version inventory leaves out `schema.json`, with a test.

### A Tensogram restore into a target that holds only `.firecube/` keeps the old ledger
**What.** `_prepare_target` in `src/firecube/core/archive/tensogram/restore.py` returns before `clear_target` when a local target holds nothing but `.firecube/`. The restore then replays its runs beside the old `ledger/` and `checkpoint/`.
**Why.** The old checkpoint can give coverage the restored data does not have. No test covers this case.
**Done when.** A test restores into such a target and the old ledger and checkpoint are gone, or the restore refuses.

### An archive taken while writers run can lack an entry below the hint
**What.** The archive then holds a ledger with a gap.
**Why.** A restore of such an archive meets a ledger that is no prefix.
**Done when.** A test takes an archive with a concurrent writer and the archive either holds every entry below the hint or is refused.

### Local release documents are published with `os.link` outside the storage driver
**What.** `_create_document` in `src/firecube/maintenance/archive/artifact.py` writes a reserved temporary file and links it with `os.link`. The driver's local create-if-absent leaves a permanent `.firecube-claims.lock`, which the exact-contents check would count as an added key. The alternative is to use the driver and exclude the guard file in `src/firecube/core/archive/store/check.py`, which reopens the rule that a hidden foreign guard file is reported.
**Why.** The rule that all I/O goes through the chosen driver has an exception.
**Done when.** The documents go through the driver, or the exception is recorded in `plans/DESIGN.md`.

### A hard exit between the artifact and the release record leaves an orphan artifact
**What.** `release create` writes the artifact (`src/firecube/maintenance/archive/artifact.py`) before the release record. A rerun refuses an occupied output location and no command removes the artifact. A zip staging file of the `release-partial` kind and empty directories of a failed local store artifact can also stay.
**Why.** The output location stays occupied with no owner.
**Done when.** A rerun after a hard exit either reuses or removes the orphan, with a test.

### A hard exit during `release export` leaves partial objects
**What.** The cleanup promise of `release export` excludes process death. The reserved temporary name is a uuid, not an exclusive reservation, so a forced collision overwrote a foreign `.firecube-publish-*.tmp`. Two concurrent exports to one store destination can remove each other's shared keys, because nothing fences writers.
**Why.** An export can leave partial objects or damage a concurrent one.
**Done when.** The temporary name is reserved exclusively and a second export to one destination is refused.

### A restored pinned record fails `release verify`
**What.** A product restored from an exported artifact has a release that still pins the version ids of the source (`src/firecube/maintenance/release/verify.py`). `release verify` there reports the pins lost, or refuses the driver.
**Why.** A restored product cannot verify its own releases.
**Done when.** `release verify` on a restored pinned release verifies against the restored store, or says the pins belong to the source.

### `release diff` lists the `.firecube/` keys among the data objects
**What.** The release inventory includes the control plane, and `_compare_inventories` in `src/firecube/maintenance/release/diff.py` does not filter those keys.
**Why.** Control-plane churn reads as a change of data.
**Done when.** The keys are filtered or grouped, with a test.

### An incremental `archive create` does not check the health of the chain of its predecessor
**What.** `src/firecube/maintenance/archive/create.py` takes an observation snapshot, not a coherent one, and does not check the chain of the predecessor archive. A user snapshot with an inventory but no recorded archive refuses and points to the snapshot id `archive create` printed.
**Why.** An incremental archive can chain onto a broken base.
**Done when.** A test chains onto a damaged predecessor and the create refuses.

### A fresh pinned release lists the object versions three times instead of two
**What.** The check under the claim, before the start record, in `src/firecube/maintenance/release/create.py` adds one listing through `preflight_version_inventory`. A settings-only check in `versions.py` that reads the versioning and the lifecycle would remove it.
**Why.** One extra listing per pinned release on a large bucket.
**Done when.** A request-counting test shows two listings for a fresh pinned release.

### Archive publication fails on a filesystem without hard links
**What.** `zarr_to_zip` in `src/firecube/core/archive/zip/archive.py` publishes without `overwrite` through `os.link`. On a mount that refuses hard links, such as fuse.rclone, it raises an `OSError`. A fallback to check-then-replace keeps the old race on those mounts.
**Why.** `archive create` fails on such mounts.
**Done when.** The behaviour on a mount without hard links is decided and tested with a monkeypatched `os.link` raising `PermissionError`.

### The digest inventory sees a rewritten S3 key only by its effect
**What.** A listing rewrites a key with an empty, `.` or `..` segment. `build_digest_inventory` in `src/firecube/core/controlplane/inventories.py` refuses the product on a duplicate key, a missing object or a publication-temporary name, but cannot compare the raw key. The tests ran against moto only.
**Why.** A real RGW or AWS listing of such a key is not checked.
**Done when.** A test or a documented run against a store that rewrites such keys shows the inventory refusing the product.

### A local product with a file named `<name>#<digits>` cannot be retained
**What.** `excluded_from_inventory` refuses a local key that ends in `#<digits>`, the name of an interrupted staged write. `build_digest_inventory` also refuses a regular file that the listing lacks, so `release create --output` and `archive create` fail and write nothing.
**Why.** The operator must rename the file.
**Done when.** The refusal names the file and the rename, pinned by a test, or a listing that shows the name lifts the limit.

### A failed backup chain restore leaves a partial target
**What.** `restore_backup_chain` in `src/firecube/core/archive/zip/backup_chain.py` puts the full backup, then applies each incremental backup. A failure in the middle stops there with no rollback, and the run is recorded failed.
**Why.** The target holds a partial product.
**Done when.** A staged restore or a record of the keys already put leaves the target restorable, with a test that fails the second backup.

### `archive list` ignores a bad archive marker
**What.** `list_zip` in `src/firecube/core/archive/zip/archive.py` does not call `marker_problem`. A zip with a root `zarr.json` and the marker `{"mode":"garbage"}` gets a normal listing, while `archive validate` reports it INVALID and `archive restore` refuses it.
**Why.** The three commands disagree on one archive.
**Done when.** `list_zip` refuses a marker that `marker_problem` rejects, pinned by a test.

### A local file whose name holds a backslash is accepted into a full archive and refused by `archive restore`
**What.** `_refuse_unsafe_entries` in `src/firecube/core/archive/zip/archive.py` runs at restore and validation of a chain, not at creation. `archive create` and `archive validate` of a full archive accept a product with the file `back\slash`, and `archive restore` then exits 1 with "Unsafe entry".
**Why.** The archive is written and cannot be restored.
**Done when.** Creation refuses the name, as `deleted_key_problem` does for a control character, or restore accepts it, with a test.

### The exact key `.firecube/claims` passes the deleted-key admission
**What.** `deleted_key_problem` in `src/firecube/core/archive/zip/marker.py` refuses the prefix `.firecube/claims/`, so descendants are refused and the exact name returns `None`.
**Why.** A marker can name a claims entry as a deleted key.
**Done when.** The exact name is refused too, pinned by a test.

### `zip_info` skips the hierarchy walk for an archive without a root `zarr.json`
**What.** `zip_info` in `src/firecube/core/archive/zip/archive.py` walks the hierarchy only when `zarr.json` is among the keys. The skip holds for an unmarked or full archive too, and the result then has a synthetic root.
**Why.** An archive that lacks its root document reports a root that does not exist.
**Done when.** The skip applies only to an archive with an admitted incremental backup marker, pinned by a test.

### The inventory maps `FileNotFoundError` only
**What.** The handlers in `src/firecube/core/controlplane/inventories.py` catch `FileNotFoundError`. The `NotFoundError` of obstore escapes them.
**Why.** An object that vanishes during an inventory raises a raw driver error on obstore.
**Done when.** Both errors map to the same refusal, pinned by an obstore test.

### The symlink refusal of backup chain restore gives a wrong reason
**What.** `_symlink_reason` in `src/firecube/core/archive/zip/backup_chain.py` says the restore would follow the link outside the product. `_refuse_symlink` refuses every symlink component, including one that stays inside the product.
**Why.** The message misleads the operator.
**Done when.** The text says what is refused, or a link that stays inside the product is admitted, pinned by a test.

### `create_archive` closes the control plane without a guard
**What.** The `finally` of `create_archive` in `src/firecube/maintenance/archive/create.py` calls `run.manager.close()` bare, while `restore_archive` guards the same call and warns.
**Why.** A failing close replaces the archive error or the record error that is pending.
**Done when.** `create_archive` guards the close and warns, as `restore_archive` does, with a test.

### `validate_zip` does not check that a snapshot agrees with the documents
**What.** `validate_zip` in `src/firecube/core/archive/zip/archive.py` parses every document and checks the marker, and compares no consolidated snapshot with the documents it summarises.
**Why.** A stale but well-formed snapshot passes validation.
**Done when.** `validate_zip` reports a snapshot that disagrees with a child document, with a test.

### Coherent snapshots do not capture the label record
**What.** `_CONTROL_DOCUMENTS` in `src/firecube/core/zarr/metadata_documents.py` lists the index and the slot index, not `.firecube/product.json`.
**Why.** A restore from a snapshot cannot recover the product label.
**Done when.** A coherent snapshot of a labelled store holds `product.json`, shown by a test that restores it.

### Release preflight reads the snapshot ref outside `ChunkManager`
**What.** `src/firecube/maintenance/release/create.py` calls `latest_snapshot_id` from `metadata_snapshots.py` with `session.fs()`.
**Why.** The facade rule is bypassed for one read.
**Done when.** The preflight reads the ref through a `ChunkManager` method.

### A `.tgm` archive drops nested multires groups
**What.** `zarr_to_tgm` in `src/firecube/core/archive/tensogram/converter.py` archives root arrays and the direct subgroups of the root only.
**Why.** A cube at the root loses the groups below `multires/`.
**Done when.** A root cube with `multires/` groups round-trips through `.tgm` with all groups.

### Zip restore omits the `Groups:` line for a root cube
**What.** `src/firecube/cli/archive/_restore.py` prints `Groups:` only when `result["groups"]` is non-empty.
**Why.** A root cube restore prints no group line.
**Done when.** The restore prints `Groups: (root)` for a root cube.

### The `.tgm` restore drops the shard layout
**What.** `src/firecube/core/archive/tensogram/restore.py` builds the write encoding from the base entries with chunks, compressors and fill value, and no sharding.
**Why.** A restored cube keeps its codecs and loses the sharding wrapper of the source.
**Done when.** A restore of a `.tgm` made from a sharded array yields the same shard shape, checked by a test.

### `archive list` accepts a `.tgm` with no messages
**What.** `open_tgm_listing` in `src/firecube/core/archive/tensogram/inspection.py` does not refuse `message_count == 0`, while the info reader and `archive validate` do.
**Why.** `archive list` prints `Messages: 0` and exits 0 on a file that the other two commands call broken.
**Done when.** `firecube archive list` on an empty `.tgm` exits non-zero with the same error as `archive info`.

### Abandoning a killed `archive restore` unlocks a store whose ledger has a gap
**What.** `restore_order` in `src/firecube/core/archive/_common.py` writes the ledger entries from the highest number down and entry 1 last, so a zip or backup chain restore killed in between leaves a suffix with no entry 1 (a Tensogram restore replays upward and leaves a prefix). The claim of the restore keeps writers out. After `chunks runs abandon` of the restore run and the 120 s stale sweep, `number_abandon` in `src/firecube/core/controlplane/_ledger.py` numbers the abandon from the head, an ingest completes with exit 0, and the restored runs stay `started` with no coverage. Only `archive restore --overwrite` rebuilds the history, and it drops what the ingest wrote. It takes two operator overrides.
**Why.** The payload is complete when the ledger is written, so the coverage of the half-restored store is invisible without a refusal. No chunk data is lost. The multi-shard case was reproduced with a shard size of 3.
**Done when.** Abandoning a killed restore must not unlock a store whose ledger has a gap. A test kills a restore in the middle of the ledger, abandons it, runs the stale sweep, and the next writer is still refused with the recovery command (`archive restore --overwrite`) named.

### Zip archive validate and restore do not check the recorded digests
**What.** `validate_zip` and `zip_to_zarr` in `src/firecube/core/archive/zip/archive.py` check the entry CRC (`ZipFile.testzip`) and the Zarr metadata only. They never hash an entry against the digest inventory the archive records, which `check_zip_artifact` in `src/firecube/maintenance/archive/artifact.py` does for `release verify`.
**Why.** A chunk altered with a recomputed CRC passes `archive validate` and restores, so the restored cube differs from the archived one without any message.
**Done when.** `archive validate` and `archive restore` refuse a zip whose entry was rewritten with a valid CRC and a changed byte, and name the key, in a test that fails on the present code. Or the command help and `docs/operations/` state that only the CRC is checked.

### Release verify of a zip with a failing entry CRC names no key
**What.** `_verify_artifact` in `src/firecube/maintenance/release/verify.py` catches `zipfile.BadZipFile` from `check_zip_artifact` and returns `archive="changed"` with an empty `changed_keys`. A flipped byte in a stored entry fails the CRC while `check_zip_artifact` reads it, before any digest is compared.
**Why.** The command help and `docs/operations/releases/verify-a-release.md` show the changed key, and the operator gets only "archive: changed" for the commonest kind of damage.
**Done when.** `release verify` on a zip with one flipped byte lists the key of the damaged entry in the table and in `--format json`, in a test that fails on the present code.

### No command checks a live cube against a digest inventory
**What.** `diff_release_for_product` in `src/firecube/maintenance/release/diff.py` gives the live side no inventory, so `release diff` of a release against the live cube reports `not compared: the live cube has no inventory`. `release verify` reads the artifact only and never the product.
**Why.** An operator cannot tell whether the chunks of the live cube still equal the bytes a release or snapshot inventory recorded.
**Done when.** One command hashes the live objects against a stored digest inventory and lists the changed, lost and added keys, in a test that alters one chunk of a live cube.

### `archive restore` of a truncated zip says the archive records no product label
**What.** A zip cut at the end exits 2 with "records no product label. Name the restored product with --product-name". With `--product-name` it exits 70 with `BadZipFile`. `zipfile.ZipFile(local_path)` in `src/firecube/maintenance/archive/restore_preflight.py` has no handler for `BadZipFile`. `archive validate` says "not a zip file" for the same file.
**Why.** The message names the wrong problem, and the second exit is an unhandled error.
**Done when.** A truncated zip is refused with "not a valid zip archive" and a nonzero exit in both cases, with a test.

### `archive restore --dry-run` of an incremental chain onto an existing target hashes every predecessor before it refuses
**What.** The refusal "Target Zarr already exists" came after 159 s on a cold cache and 4.9 s warm (measured under load). A restore of an archive that is not a chain refuses in about 1 s. The cause is not traced: the order of the checks in `restore_preflight.py` and `backup_chain.py` was not traced.
**Why.** A refusal that needs no data should come first.
**Done when.** The target check runs before the chain is hashed, with a test that counts the reads of a refused chain restore.

### The unmet-version refusal of `release create` names a `zarr metadata apply` step that does not exist for the plugin
**What.** The message in `src/firecube/maintenance/release/admission.py` says "Write it with firecube zarr metadata apply first". For a plugin with no installed metadata revision, `zarr metadata revisions` lists none, and `zarr metadata set` writes the attribute.
**Why.** The operator is told to run a step that cannot run.
**Done when.** The message names `zarr metadata set` when no revision is installed, with a test.

## Storage and S3

### A session token reaches part of the S3 requests only
**What.** `Credentials` in `src/firecube/core/credentials.py` holds `session_token`. `StorageConfig` in `src/firecube/core/config.py` has no token field, and `storage_config_from_binding` in `src/firecube/core/storage/session.py` builds the Zarr stores from it. The store factories must take the binding.
**Why.** Requests of Zarr stores go out without the token on temporary credentials.
**Done when.** A test with a forced token shows every request carrying it on `fsspec` and `obstore`.

### list_products on S3 with the obstore driver returns nothing
**What.** `list_products("s3://bucket/")` returns `()` with `obstore`. The store is rooted at the product prefix and `_resolve_path` in `src/firecube/core/filesystem/obstore_backend.py` returns a URI outside the prefix unchanged. `chunks --all-products` calls it.
**Why.** The CLI lists no product on an obstore bucket.
**Done when.** `list_products` finds products on an obstore S3 store, with a moto test.

### StorageCacheKey omits path_style and anonymous
**What.** `StorageCacheKey` in `src/firecube/core/storage/cache_key.py` has `driver`, `protocol`, `authority`, `endpoint_url`, `region` and `credential_fingerprint`. Two bindings that differ in `path_style` or `anonymous` can share one cached filesystem.
**Why.** A handle can use settings that another binding chose.
**Done when.** Both fields are in the key, with a test of two bindings.

### The global storage config has a setter and no reader
**What.** `set_global_storage_config` is called in `src/firecube/cli/_resolve.py`. `get_global_storage_config` in `src/firecube/core/runtime.py` has no caller under `src/`.
**Why.** Dead global state.
**Done when.** The global is removed, or a reader is named.

### Conditional put of a merged chunk-sized object has no Ceph run
**What.** The `s3` test lane runs on moto only. No Ceph test covers the conditional put of a merged unit in a staged resume over a partly written chunk, with `fsspec` and with `obstore`.
**Why.** Real `If-Match` behaviour is not tested.
**Done when.** A Ceph-gated test (`FIRECUBE_OBJSTORE_URL`) runs the staged resume on both drivers.

### Staged promotion can restore an older generation and length of the time coordinate
**What.** A concurrent writer's cleanup truncates the tail and sets a new generation after the workspace was seeded. `StorageSession.upload_tree` in `src/firecube/core/storage/session.py` then publishes the workspace `zarr.json` unless `_should_skip_upload_tree_zarr_json` skips it.
**Why.** A later resume run can trust a time coordinate that no longer exists. No test reproduces it.
**Done when.** A test reproduces the interleaving and passes after a fix, or shows the path is safe.

### An exclusive create of zero bytes through `s3fs` is unconditional
**What.** `S3File.commit` calls `touch` for an empty buffer with no `IfNoneMatch` condition. `FsspecAtomicWriter.write_atomic` in `src/firecube/core/filesystem/fsspec_backend.py` opens with mode `xb`, so an empty create-if-absent on S3 replaces an existing object.
**Why.** The create-if-absent promise fails for an empty object.
**Done when.** A test on moto shows an empty exclusive create refusing an existing key, or no caller writes an empty object this way.

### A staged ingest on the `obstore` driver lists `.firecube/` names it does not need
**What.** `_ensure_product_control_root` in `src/firecube/core/controlplane/repo.py` probes `.firecube/` with `exists`, and the `obstore` `exists` falls back to a delimiter listing that returns `product.json` and `schema.json`. `obstore` has no max-keys option.
**Why.** Every probe returns names the caller discards; the `fsspec` driver lists fewer.
**Done when.** The preflight probes with a head request on a known key and the request-count row for `obstore` drops.

### On `obstore`, an existence probe of a wide directory pages through all its children
**What.** The `obstore` `exists` of a directory reads every page of the delimiter listing. Other readers probe a wide directory and then list it: `exists(runs_dir)` before `ls` in `src/firecube/core/controlplane/_wal_reader.py`, `exists(chunk_dir)` in `src/firecube/core/zarr/validation.py` and `exists(records_dir)` in `src/firecube/core/controlplane/metadata_snapshots.py`.
**Why.** Above 1,000 children the probe doubles the pages of the listing.
**Done when.** Each caller lists once and treats an absent directory as empty, and a moto row shows the page count.

### `copy_file` cannot copy a local key that holds `#` or `?`
**What.** `copy_file` in `src/firecube/core/storage/transfer.py` converts typed local URIs to strings and back (`local_path_from_target(src.to_str())`), and its local branches ignore the sessions. The `obstore` path also buffers a whole object. The store-to-store container copies through its own streaming copy.
**Why.** A key with `#` or `?` is mangled or refused.
**Done when.** A test copies a local key holding `#` and `?` through `copy_file`.

### `_read_stamp` hides a denied read on obstore
**What.** `_read_stamp` in `src/firecube/core/controlplane/product_label.py` calls `fs.exists` before it reads. On obstore the probe swallows a denied HEAD and reports no stamp.
**Why.** A denied read looks like an unlabelled store.
**Done when.** `_read_stamp` reads the stamp directly and maps only a missing object to `None`, and a test with a denied read raises.

### `release create --retain-versions` refuses the obstore driver
**What.** `ObstoreFilesystem.capabilities()` in `src/firecube/core/filesystem/obstore_backend.py` does not report `ObjectVersions`, because obstore has no version listing. A rechunk from an S3 version-id release needs the fsspec driver for the same reason.
**Why.** Pinned releases and version-pinned reads work on fsspec only.
**Done when.** The capability is added once obstore lists versions, and a pinned-release test runs on obstore.

### An obstore write buffer saves a partial body after a failed copy
**What.** `StreamingObstoreWriteBuffer.close()` in `src/firecube/core/filesystem/obstore_backend.py` always calls `store.put` with what it holds, also when the copy that fed it failed partway.
**Why.** On S3 or GCS a failed copy can overwrite the object with a partial body.
**Done when.** A failed copy through the obstore driver leaves the existing object unchanged, with a test.

### `StorageSession.ls` raises on local fsspec targets
**What.** `StorageSession.ls` in `src/firecube/core/storage/session.py` passes the bare paths that `FsspecFilesystem.ls` returns to `_storage_uri_from_path`, and `StorageUri.parse` rejects a bare path ("bare paths are not supported"). No caller in `src/` uses it.
**Why.** The method is a latent failure for the first caller.
**Done when.** `StorageSession.ls` lists a local `file://` directory in a test, or the method is removed.

### Control-plane `ls` callers can read a stale s3fs listing
**What.** With the fsspec driver on S3 a listing comes from a per-instance cache that never expires. `src/firecube/core/controlplane/_wal_reader.py` (run directory and runs directory listings), `_projection.py`, `events.py`, `claims.py` and `src/firecube/core/zarr/validation.py` call `ls` without `refresh`.
**Why.** A listing taken once can stay stale for the process, and a write by another process does not invalidate it.
**Done when.** Each caller either passes `refresh=True` or documents why a cached listing is safe, and a test lists after an out-of-process write.

### `ls` is missing from the `StorageFilesystem` Protocol
**What.** Both drivers define `ls(uri, detail, refresh)`, but `src/firecube/core/filesystem/protocol.py` declares none. Callers in `src/` reach it through `type: ignore` comments.
**Why.** Pyright cannot check the callers or the test doubles that override `ls`.
**Done when.** The Protocol declares `ls(uri, detail=False, refresh=False)` and `uv run pyright` passes with the test doubles updated.

### `ObstoreFilesystem._absolute_key` treats a relative key as absolute
**What.** `_absolute_key` in `src/firecube/core/filesystem/obstore_backend.py` returns a relative key unchanged when it equals or starts with the store prefix.
**Why.** Two objects list as one URI and the wrong body is read.
**Done when.** A key under a store whose prefix is also a relative directory name resolves to the right object, with a moto test.

### Credential fingerprints collide on the `|` separator
**What.** `Credentials.fingerprint` in `src/firecube/core/credentials.py` joins access key, secret key and token with `|` before hashing.
**Why.** Two different credential triples can give one fingerprint, and the fingerprint is the cache identity.
**Done when.** The hash input is unambiguous (length-prefixed or encoded), with a test of two colliding triples.

### `_literal_delete` reaches into the private fields of both drivers
**What.** `_literal_delete` in `src/firecube/core/storage/session.py` reads `_fs`, `_to_path`, `_store` and `_resolve_path` of the fsspec and obstore drivers.
**Why.** A driver change breaks it silently. The single-object delete belongs in `src/firecube/core/filesystem/` as a capability.
**Done when.** The drivers expose a literal delete and `session.py` reads no private driver field.

### A `file://` path is literal and RFC 8089 does not read it so
**What.** `file:///tmp/a%20b` names a directory `a%20b`; RFC 8089 and `url2pathname` read it as `a b`. Brackets from `Path.as_uri()` percent-encode the same way.
**Why.** A URI built by `Path.as_uri()` can miss its store.
**Done when.** Decision recorded: decode once in the local adapters and encode in `StorageUri.to_str`, or document the literal rule.

### URI helpers match a lowercase `file://` only
**What.** `local_path_from_target` and `storage_uri_from_target` in `src/firecube/core/uris.py` do not match `FILE://`, so `local_path_from_target("FILE:///tmp/x")` returns a path under the working directory.
**Why.** A library caller that passes an uppercase scheme, and `ctx.materialize` through `LocalSourceFile`, get a wrong path.
**Done when.** Both helpers match the scheme case-insensitively and a test covers `FILE:///x`.

### `StorageUri.parse` keeps userinfo and port in the bucket name
**What.** The authority of an `s3://` URI in `src/firecube/core/storage/uri.py` is the parsed network location.
**Why.** A bucket name can hold `user@host:port`.
**Done when.** Bucket-name validation refuses userinfo and port, or an entry records the policy.

### `_delete_from_s3` passes `str` paths to the filesystem
**What.** `DeletionEngine._delete_from_s3` in `src/firecube/core/controlplane/deletion.py` calls `fs.exists` and `fs.rm` with strings and silences pyright, marked `TODO(uri-refactor)`.
**Why.** The path bypasses `StorageUri` and the typed filesystem.
**Done when.** It builds `StorageUri` paths, the pyright ignores and the TODO are gone, and a deletion test passes.

### Control-plane deletion imports a private name of the storage session
**What.** `src/firecube/core/controlplane/deletion.py` imports `_literal_delete` from `src/firecube/core/storage/session.py`.
**Why.** The import couples control-plane deletion to a private name of another subsystem.
**Done when.** A public name in the storage or filesystem layer replaces the import, and no cross-subsystem private import of it remains.

### A leftover temporary file of a killed writer is listed, inventoried and archived
**What.** A write killed with SIGKILL leaves `<name>.<32 hex digits>.partial` beside the chunk, and an older writer left `.firecube/claims/.firecube-atomic-*.tmp`. `_is_hidden_path` in `src/firecube/core/filesystem/fsspec_backend.py` and `_is_hidden_key` in `src/firecube/core/filesystem/obstore_backend.py` hide neither. `.firecube-atomic-*.tmp` is already filtered from inventories, releases and archives (`_ATOMIC_WRITER_TEMP` in `src/firecube/core/controlplane/inventories.py`) and breaks only `chunks claims list`, which fails with "Corrupt claim file". `*.partial` is filtered nowhere.
**Why.** A 1 MiB `.partial` grew a release and an archive from 0.05 MB to 1.05 MB (measured), appears in the inventory, and `zarr validate` calls the store valid. An artifact should equal the cube.
**Done when.** Both predicates hide `*.partial` and `.firecube-atomic-*.tmp` from the listings of both drivers, so inventories, releases and archives skip them and `chunks claims list` succeeds. `zarr validate` reports the leftover paths. Nothing is deleted automatically. A test plants each file and finds the object counts of a clean store.

## Python API

### ChunkDeletionPlan pickling raises a raw TypeError
**What.** `ChunkDeletionPlan` refuses pickling with a raw `TypeError` (`src/firecube/_api/chunks.py`). `SpanDeletionPlan` pickles and its use is refused with the intended message.
**Why.** The two plans refuse differently.
**Done when.** `ChunkDeletionPlan` gives the same refusal as `SpanDeletionPlan`, with a test.

### Public FirecubeError subclasses are missing from firecube.errors
**What.** About 50 of 107 `FirecubeError` subclasses, such as `CoordinateRelabelError` and `ReleaseExistsError`, are not in `firecube.errors.__all__`.
**Why.** A caller cannot import the error that a public method raises.
**Done when.** Every error that a public method documents is exported, and a test lists the exceptions.

### cleanup_workspace removes the whole directory that workspace names
**What.** `Product.ingest` with `workspace=` and `cleanup_workspace=True` removes the whole directory. The docstring in `src/firecube/_api/product.py` says only "Remove the workspace directory when the run ends".
**Why.** A caller can delete a directory of other files.
**Done when.** The docstring warns, or a non-empty workspace is refused.

### A Product.ingest handle keeps a stale label when another handle stamps the store
**What.** A handle opened on an unlabelled store keeps its URI label. If another handle stamps the store first, its next ingest raises `ProductLabelMismatchError` (`src/firecube/_api/ingest.py`).
**Why.** The refusal is false. The caller must open a new handle.
**Done when.** The handle reads the recorded label again before it refuses.

### `AppliedMetadataRevision` is not exported from `firecube.plugin_sdk` or `firecube`
**What.** `AppliedMetadataRevision` is defined in `src/firecube/maintenance/release/records.py` and `src/firecube/core/zarr/migration.py` and is in no facade. `ReleaseNotPinnedError` is exported from `firecube.errors` and from no other facade.
**Why.** A caller of `Product.records` gets a type it cannot import from a public path.
**Done when.** The decision is made, and the name is exported or documented as internal.

### `SnapshotRestoreRefusedError` has no `__reduce__`
**What.** `SnapshotRestoreRefusedError` in `src/firecube/maintenance/zarr/metadata/errors.py` takes a keyword-only `snapshot_id`. `pickle.loads(pickle.dumps(...))` raises `TypeError` for the missing `snapshot_id`. `MetadataStateError` has the same shape.
**Why.** The error cannot cross a process boundary (Dask, multiprocessing).
**Done when.** Both errors round-trip through `pickle` with their fields.

### Result-record literal aliases are not exported from `firecube`
**What.** `ReleaseOutcome`, `ArchiveState`, `RecordedState`, `InventoryState` and `CheckedScope` are defined in `src/firecube/maintenance/release/` and are in no `__all__`.
**Why.** A caller cannot annotate the fields of a release or verify result without a deep import.
**Done when.** The five names import from `firecube` and appear in `__all__`, or an entry records why they stay internal.

### Refusals raised on the Python door name internal functions
**What.** `ProductLabelMissingError` says to record a label with `firecube.maintenance.zarr.metadata.adopt_product`. `ArchiveRefusedError` says `create_archive`. `RechunkRefusedError` ends with `firecube.core.controlplane.metadata_snapshots.take_snapshot_for_product`. The `library=` spelling of `CommandName` in `src/firecube/maintenance/release/admission.py` is the internal function. The deprecation warning of `Product.archive.create` names the CLI flag `--archive-format`.
**Why.** A caller of `firecube.Product` is told to call functions that are not its API.
**Done when.** A refusal on the Python door names `Product.adopt`, `Product.snapshot.take` and `Product.archive.create`, with a test for each message.

### Result types differ in `to_dict`, mutability and `dataclasses.asdict`
**What.** Only `ChunkDeletionPlan`, `SpanDeletionPlan`, `ZarrValidation`, `NodeDiff` and `SnapshotDiff` have `to_dict`. `RunInfo` and `SpanInfo` in `src/firecube/core/controlplane/types.py`, `ClaimInfo` and `IngestResult` are not frozen. `dataclasses.asdict` raises on `ReleaseDiff` and `RechunkResult` (a `mappingproxy` field) and on `ArchiveRestorePlan` (bytes). `SpanListing` is frozen and has no `to_dict`.
**Why.** The CLI prints JSON of data that the Python caller cannot serialise by a stdlib route.
**Done when.** One rule is decided for results: frozen, with `to_dict`, or the reference page states which types offer which. A test checks every exported result type.

### `Product.ingest(dry_run=True)` on a blocked plan returns normally
**What.** `run_ingest` in `src/firecube/_api/ingest.py` returns the result without looking at the blocked checks of the plan. The CLI exits 1 for the same plan, and Python returns with `plan.blocked == ['resume_guard']`. Python accepts a bare local source path, and the CLI refuses it with exit 2.
**Why.** A script that trusts a normal return runs a blocked ingest.
**Done when.** The two doors give one verdict for a blocked dry run, or `docs/operations/ingest-from-python.md` says a caller must read `plan.blocked`. A test pins it.

### `open_product` accepts a store in a format it does not hold and names a missing target as unlabelled
**What.** A nonexistent target with `require_label=True` raises `ProductLabelMissingError` with "records no product label", not "does not exist". `open_product(zarr_store, format="parquet")` opens without error. With `require_label=False`, an unlabelled store takes its URI as label.
**Why.** The message names the wrong cause, and the format argument is not checked against the store.
**Done when.** A missing target is refused as missing, and a format that the store does not hold is refused. A test pins both.

### Exceptions named in `Product.ingest` Raises are private to `firecube._api.ingest`
**What.** `SourceNotFoundError`, `ReservedOptionError`, `UploadWorkersError` and `DryRunPluginError` are defined in `src/firecube/_api/ingest.py` and are not in `firecube.errors`. The first three subclass builtins.
**Why.** A caller cannot import a class that the docstring names.
**Done when.** Each class named in a Raises section imports from `firecube.errors` or is a builtin, and a test walks the Raises sections.

## Plugin SDK

### Export StorageConfig and coordinate helpers from plugin_sdk
**What.** `StorageConfig`, `ATTR_CONSOLIDATED_AT` and `assert_coord_markers_consistent` are exported only from the deprecated `firecube.core.api`, and `docs/reference/config.md` and `docs/reference/core-utilities.md` target that module. `plans/DESIGN.md` still says `StorageConfig` stays internal.
**Why.** Reference pages must target the public facade, and `firecube.core.api` goes in v0.2.0.
**Done when.** The three names are importable from `firecube.plugin_sdk`, the reference directives target it, and `plans/DESIGN.md` states the export.

### `reset_plugin_discovery_cache` followed by rediscovery finds no plugin
**What.** `reset_plugin_discovery_cache` in `src/firecube/ingestor/registry/loader.py` clears the registry and `_LOADED`, but cached modules do not rerun their decorators. The version-attribute resolver then reports that no plugin resolved.
**Why.** A long-lived process that resets discovery loses every plugin.
**Done when.** A test resets and rediscovers an entry-point plugin and finds it.

### `register_ingestor("firecube")` is not refused
**What.** `register_ingestor` in `src/firecube/ingestor/registry/loader.py` accepts the name `firecube`.
**Why.** A plugin can register under the product's own name.
**Done when.** `register_ingestor("firecube")` raises, and a test pins it.

### Importing `firecube.plugin_sdk` loads `xarray`
**What.** `src/firecube/core/zarr/io.py` and `src/firecube/core/zarr/layers.py` import `xarray` at module level, and importing `firecube.plugin_sdk` pulls them in.
**Why.** Every plugin pays the import cost even when it never uses Zarr I/O.
**Done when.** `python -I -c "import sys, firecube.plugin_sdk; assert 'xarray' not in sys.modules"` exits 0.

### Run id that plugin hooks see in `zarr preallocate`
**What.** `_api/zarr.py` configures the plugin with run id `zarr-preallocate`, while the control plane records `preallocate:<hex>` (`src/firecube/ingestor/runtime/preallocate.py`).
**Why.** A hook that correlates its run id with the control-plane record never matches.
**Done when.** Decision recorded: hooks get the recorded id, or keep the fixed id; the code and docs agree.

### Refusal message types are not exported from a facade
**What.** `Message`, `Param`, `PluginOption`, `Operation`, `CommandName`, `Placeholder` and `RefusalContext` live in `firecube.core.errors` and are in no `__all__` of `firecube`, `firecube.errors` or `firecube.plugin_sdk`.
**Why.** A plugin author cannot raise a refusal that carries facts without a deep import.
**Done when.** The names import from `firecube.plugin_sdk` or `firecube.errors`, or an entry records why not.

### A public typed writer for custom pipeline output
**What.** `StorageContext.output` in `src/firecube/ingestor/types/context.py` is annotated with the concrete `StorageSession`, which `firecube.plugin_sdk` does not export.
**Why.** A custom `BaseIngestor._process_batch` can use the bound session only through an internal import, duck typing or `Any`.
**Done when.** A narrow writer `Protocol` exported from `firecube.plugin_sdk` types `StorageContext.output`, keeps the one-driver rule, has local and S3 behaviour tests, and the plugin docs name the protocol and not `StorageSession`.

## CLI

### Record times differ between Python and CLI output
**What.** `ProductSnapshot` returns `taken_at` as Unix seconds. `snapshot` tables print ISO 8601 (`_iso` in `src/firecube/cli/snapshot/_render.py`) and its JSON prints Unix seconds. `release` JSON adds `created_at_iso`. `chunks runs list --format json` prints `started_at` with no ISO field.
**Why.** A script that reads times from three commands needs three rules.
**Done when.** One rule (Unix seconds plus an `_iso` field) holds on `snapshot`, `release` and `chunks runs list` JSON, and a test pins it.

### chunks runs list order is not stable
**What.** `src/firecube/cli/chunks/_runs.py` calls `product.records.list_runs(status=status, order="listing")`, which keeps the store's enumeration order.
**Why.** The table can change its order between two calls.
**Done when.** The rows are sorted by `started_at` (the default `order="oldest_first"`) and a test checks the order.

### zarr multires and consolidate-time-coord skip the writable guard
**What.** `src/firecube/cli/zarr/_multires.py` and `src/firecube/cli/zarr/_consolidate.py` build the storage settings themselves. They accept `--storage-anonymous`, which the helper in `src/firecube/cli/zarr/_common.py` refuses when `writable` is set.
**Why.** An anonymous write fails late and unclearly.
**Done when.** Both commands route through the helper with `writable` set and refuse `--storage-anonymous` with a usage error.

### Exit codes of zarr multires and consolidate-time-coord differ for one cause
**What.** `zarr multires` exits 1 for "Cannot open root dataset" and 2 for "Coordinate not in the dataset". `zarr consolidate-time-coord --chunk-size 0` raises `click.ClickException` (exit 1) in `src/firecube/cli/zarr/_consolidate.py`, while other bad option values exit 2.
**Why.** Scripts cannot rely on the exit code.
**Done when.** A bad `--chunk-size` raises `click.UsageError` (exit 2), and `zarr multires` maps its causes to one rule that `plans/DESIGN.md` states.

### zarr validate has no format option
**What.** `firecube zarr validate --format table` exits 2. The other read commands of the group offer `table` and `json`. Add the option, or record the single JSON format as a decision.
**Why.** The command is the odd one in its group.
**Done when.** `zarr validate --help` lists `--format`, or `docs/reference/cli-conventions.md` names `zarr validate` as JSON only.

### Kill hint of zarr rechunk is incomplete
**What.** The hint prints `chunks claims clear ... --force` (`_clear_operation` in `src/firecube/core/controlplane/manager.py`). Off a terminal the command also needs `--yes-i-really-mean-it`. An interrupted two-stage copy also leaves an empty `<output>.rechunk-scratch` (`SCRATCH_SUFFIX` in `src/firecube/maintenance/zarr/rechunk/places.py`) until a rerun completes.
**Why.** The printed command fails when it is pasted into a script.
**Done when.** The hint carries `--yes-i-really-mean-it`, and the scratch directory is removed on interruption or named in the message.

### zarr multires branches on getattr(result, "plan", None)
**What.** `src/firecube/cli/zarr/_multires.py` tests `getattr(result, "plan", None)`. It can use `isinstance(result, MultiresPlan)`.
**Why.** The branch does not narrow the `MultiresResult | MultiresPlan` union.
**Done when.** The branch uses `isinstance` and `pyright` passes.

### `chunks runs list -f json` does not carry `ledger_number`
**What.** `RunInfo.ledger_number` exists in `src/firecube/core/controlplane/types.py`. `src/firecube/cli/chunks/_runs.py` builds the JSON field by field and leaves it out.
**Why.** A script that reads the JSON cannot see the ledger order of runs.
**Done when.** The decision is made, and either the field appears in `-f json` output or the page for `chunks runs list` says it is absent.

### A log line on standard output can precede the JSON of `snapshot diff -f json`
**What.** A JSON log line stood ahead of the JSON document of `snapshot diff -f json` in the fast lane under `-W error::DeprecationWarning`, and the same line explains a second flake in `tests/integration/test_zarr_metadata_command.py`. The tests parse the whole output with `json.loads`.
**Why.** A stdout contract that holds only without the log line makes the lane flaky.
**Done when.** `snapshot diff -f json` and `zarr metadata apply -f json` print only the JSON document on standard output, with a test that sets the warning filter.

### `_REQUIRED_OPTIONS` has no row for `release export`, `release diff` or `snapshot restore`
**What.** `_REQUIRED_OPTIONS` in `src/firecube/cli/_groups.py` lists the Required option group per command and omits these three commands.
**Why.** Their help does not show `--target` under Required like the others.
**Done when.** The three commands have rows and `firecube <command> --help` shows a Required group.

### Catalog source names collide for groups `g/a` and `g_a`
**What.** `default_catalog_source_name` and `_normalize_source_suffix` in `src/firecube/core/intake.py` map every non-alphanumeric run to `_`.
**Why.** Two groups of one product get one Intake source name.
**Done when.** `g/a` and `g_a` give different source names, with a test.

### Empty the CLI import allowlist
**What.** `_SURFACE_PHASE_B` (10 rows) and `_SURFACE_UNSCHEDULED` (36 rows) in `tests/architecture/test_cli_boundary.py` allow CLI modules to import from outside the allowed list. The rows `chunks/_manager.py` and `index.py` need a `p.chunks` and `p.zarr.index` call behind them, and `archive/_inspect.py` needs a dispatch.
**Why.** Each row is a CLI module that bypasses `firecube.Product`.
**Done when.** Both tables are empty and `tests/architecture/test_cli_boundary.py` passes.

### The all-products scan reads each store label twice
**What.** `list_products` reads each label through `discover_products`, and `open_product` in `scan_products` (`src/firecube/cli/chunks/_manager.py`) reads it again.
**Why.** Every store in a scan costs two label reads on remote storage.
**Done when.** A scan reads each store label once, shown by a storage-call count in a test.

### Library refusals that raise a plain `ValueError` exit 70
**What.** The slot range checks, the reserved attribute check and the tensogram decode check raise `ValueError`; `src/firecube/ingestor/extensions/patterns.py` raises `ImportError` for a missing trollsift; `zarr multires` converts to `click.ClickException`.
**Why.** The operator sees an internal error and the debug hint instead of a usage error (2) or a missing-extra error (4).
**Done when.** Those sites raise `ConfigurationError` or `OptionalExtraMissingError` and a test pins exit 2 and exit 4.

### Network errors from an HTTP or `stac://` source exit 70
**What.** `classify` in `src/firecube/cli/_errors.py` sends an `OSError` to exit 4 only for an errno in `_STORAGE_ERRNOS` or a botocore or aiobotocore class (`_REMOTE_CLIENT_PACKAGES`). An S3 connection reset already exits 4, because botocore wraps it. The gap is the aiohttp errors of `download_http_source` (`src/firecube/core/filesystem/ops.py`), the requests and urllib3 errors of `stac://` discovery, and a bare `ConnectionError` or `TimeoutError`: all exit 70. Classify by exception family. Connection and timeout errors and the aiohttp, requests and urllib3 classes exit 4. `MemoryError`, ENOMEM and EMFILE stay 70.
**Why.** A retry wrapper that retries on 4 only does not retry a flaky network on a source, and the on-call is paged for what looks like a bug.
**Done when.** A parametrised test of `classify` pins exit 4 for those families and exit 70 for `MemoryError`, ENOMEM, EMFILE and EINVAL, and the exit 4 row of `docs/reference/cli-conventions.md` reads "storage or source".

### `zarr validate` on a missing store reports a missing group
**What.** `src/firecube/cli/zarr/_validate.py` turns `FileNotFoundError` into `click.ClickException` with "Group ... not found".
**Why.** A nonexistent store looks like a wrong group name and exits 1.
**Done when.** `zarr validate` on a nonexistent store exits 4 with a message naming the store.

### Exit code of a configuration refusal inside a batch
**What.** `PipelineFailedBatchesError` in `src/firecube/ingestor/runtime/engine.py` wraps the error, and the boundary classifies the wrapper as check-failed (1) instead of usage (2).
**Why.** A moved-field refusal raised in the batch hook reports as a check failure.
**Done when.** Decision recorded: batch aggregation preserves the configuration class (exit 2), or exit 1 is documented.

### Two hint texts under `cli/` do not run
**What.** `create_plugin` in `src/firecube/cli/plugins/commands.py` prints `cd` and `plugins install --editable` with the path unquoted, and the shared `--dry-run` help in `_shared_options.py` promises no changes while `chunks claims clear` refuses it without `--all-stale`.
**Why.** A project path with a space splits into two arguments, and the help promises what one command refuses.
**Done when.** The printed commands quote the path and `tests/cli/test_help_conformance.py` covers them; the claims-clear help names the `--all-stale` rule.

### Some refusals reach the operator as a traceback
**What.** `ZarrTemplateConfig.from_options` in `src/firecube/ingestor/templates/config.py` and `src/firecube/ingestor/runtime/configure.py` raise `ValueError` for `zarr_multi_res`, unknown options and the obstore driver with another storage type.
**Why.** The operator sees a traceback ending in a library sentence.
**Done when.** Those sites raise `ConfigurationError` subclasses that the boundary maps, shown by a CLI test.

### Eight exception-text helpers do one job
**What.** `exception_text`, `_error_text` (five modules), `_text_keeping_message` and `_cause_text` each return a `Message` when the exception carries one, else its text.
**Why.** Eight copies drift apart.
**Done when.** One helper sits beside `Message` in `src/firecube/core/errors.py` and `rg 'def _error_text' src` finds none.

### `verify_index_record` flattens a `Message` into text
**What.** `verify_index_record` in `src/firecube/ingestor/runtime/index_record.py` builds the unreadable-record detail with `str(exc)`.
**Why.** A structured refusal loses its facts in that verdict.
**Done when.** The detail keeps the `Message`, shown by a test.

### Two refusals carry the repr of a `StorageUri`
**What.** `src/firecube/core/duckdb/bridge.py` and `src/firecube/core/archive/tensogram/metadata.py` pass `str(StorageUri)` as the `product_uri` fact.
**Why.** The text shows an object repr instead of the URI.
**Done when.** Both pass `.to_str()`.

### The multires removal advice names a positional `<target>`
**What.** `ZARR_MULTI_RES_REMOVED_MESSAGE` in `src/firecube/ingestor/templates/config.py` says `run '{multires} <target>'` and `zarr multires` takes `--target`.
**Why.** The advice cannot be run as printed.
**Done when.** The message uses `Operation("multires")`, the `multires` entries are restored in `OPERATIONS`, and the sample in `tests/cli/test_click_error_boundary.py` passes.

### The CLI URI rule does not check the `[storage]` config base URI
**What.** `_storage_uri_from_base` in `src/firecube/cli/chunks/_manager.py` refuses only a value without `://`, and `derive_target_uri` in `src/firecube/core/config.py` returns `target_path` unchanged.
**Why.** `FILE:///data` or `file://localhost/data` in a config file passes unchecked.
**Done when.** The config base URI goes through the CLI URI rule and a test refuses those values.

### The coherence refusal says "change --target" for every option
**What.** `validate_uri_storage_coherence` in `src/firecube/cli/_uri_policy.py` ends with `change --target to ...` for `--source`, `A_URI` and `--target`.
**Why.** The advice names the wrong option.
**Done when.** The sentence names the option that was checked and the pinned tests carry the new text.

### The fsspec S3 instance has a pool of 10 connections
**What.** `src/firecube/core/filesystem/fsspec_backend.py` builds the S3 instance with `fsspec.filesystem("s3", ...)`. It sets no `max_pool_connections`. The botocore default is 10 connections. DuckDB reads remote Parquet through this instance. The reads stay near 10 requests in flight.
**Why.** Measured on 2026-12-14 with a `COPY` benchmark against a local S3 emulator behind a delay proxy: 500 small parts, 40 ms added to each request. The `COPY` took 2.59 s at a pool of 10 and 1.37 s at a pool of 64. The same read through httpfs took 1.17 s. Without added latency the three times differ by less than 0.2 s.
**Done when.** The pool size is a decided, configurable setting of the instance, and a measurement on the 500-part case shows the time at the chosen size.

### Plain opens of the fsspec S3 instance read ahead 50 MiB
**What.** The s3fs default is the `readahead` cache with a 50 MiB block. The instance in `src/firecube/core/filesystem/fsspec_backend.py` keeps it, so every plain `open` reads the bytes it needs plus up to 50 MiB. Only the DuckDB wrapper opens with `cache_type="none"`.
**Why.** Measured on 2026-12-14, one read of 2 MiB became a ranged GET of 54.5 MB. A consolidation of 20 parts of 28.5 MB moved 4,579 MB for 570 MB of data. Other reads that open without arguments, such as `verify-read`, pay the same cost.
**Done when.** A decision names the cache and the block size of plain opens. A measurement shows the bytes of one read at an offset.

### The `--in-memory` flag of `ingest` does nothing
**What.** `--in-memory` of `firecube ingest` ("use in-memory DuckDB") configured the DuckDB of `DuckDbMixin`, which is removed. The flag does nothing. The flag, `IngestContext.in_memory`, `PluginContext.in_memory` and the `in_memory` argument of the Python API are to be removed.
**Why.** A flag that does nothing misleads whoever passes it.
**Done when.** The four names are gone and the flag has a rename hint in `src/firecube/cli/_rename_hints.py`. `CHANGELOG.md` lists the removal under `Removed`.

### Bandit skips `B608` for the whole project
**What.** `pyproject.toml` skips bandit's `B608` (SQL built from strings) with the comment that the SQL is safe by construction. Every DuckDB statement now binds the values that vary, and the consolidation `COPY` statement binds every value, the codec included.
**Why.** The skip hides a new string-built statement from the scanner.
**Done when.** The skip is removed, and each remaining finding is fixed or carries an inline `# nosec B608` with its reason.

### DuckDB 2.0 reserves a large address space
**What.** A process that imported Firecube reserved 7.3 GB of address space after a trivial DuckDB query with DuckDB 2.0.1, against 1.1 GB with 1.5.5. Under `ulimit -v 12000000` the process aborted. `MALLOC_ARENA_MAX=2` brought it to 1.0 GB.
**Why.** An Argo or Kubeflow container with an address-space limit can fail on the first DuckDB call. The cause is inferred to be the glibc arenas.
**Done when.** A run of `parquet consolidate` under a `ulimit -v` is measured, and the operations docs state the limit that works, or the cause is removed.

### The finding order of `advise compliance --profile cf-18` changes between runs
**What.** `validate_cf18` in `src/firecube/core/cf/validator.py` appends the findings of each check in the order of the dataset variables, and `src/firecube/core/cf/report.py` does not sort them. On a throwaway cube of eight variables, four runs of `firecube advise compliance --profile cf-18 -f json` gave four different outputs: the `CF010` findings named `v3, v4, v7, v2, ...` in one run and `v4, v2, v3, v7, ...` in the next.
**Why.** A diff or a stored report of two runs on one unchanged cube differs. A test of the output order cannot pin it.
**Done when.** The findings come out in a fixed order (check id, then target), and a test runs the command twice on a cube of several variables and compares the JSON.

### `chunks list` shows no status, so a replaced span looks active
**What.** `src/firecube/cli/chunks/_list.py` builds the table, csv and json rows from the record without `status`, `replaces` or `replaced_at`. With `--include-replaced` a replaced span cannot be told from an active one. Only the Python view carries `status`. `docs/operations/` shows the flag and not how to read replacement.
**Why.** The flag lists replaced spans and gives no way to tell them apart.
**Done when.** Table, csv and json carry the status, and the page shows how to read it. A test lists a replaced span with the flag in each format.

## Observability

### Global --config-file does not set pushgateway_url
**What.** `load_pushgateway_url` and `load_allowed_meta_keys` in `src/firecube/core/observability/telemetry/pushgateway.py` call `load_config_file()` with no path. `src/firecube/cli/main.py` passes `--config-file` to its own call only. Only `FIRECUBE_CONFIG` or `~/.config/firecube/config.toml` sets the value.
**Why.** `firecube --config-file f.toml ingest ...` silently pushes no metrics.
**Done when.** The explicit path reaches both loaders and a test shows `pushgateway_url` read from `--config-file`, or the pages state the limit.

### run_id in the metrics label allowlist emits no sample
**What.** With `FIRECUBE_METRICS_INCLUDE_RUN_ID_LABEL=true` and `run_id` in `FIRECUBE_METRICS_LABEL_ALLOWLIST`, `src/firecube/core/observability/telemetry/pushgateway.py` lists `run_id` twice in `_labelnames`, and the allowlisted key overwrites the injected run id.
**Why.** The push emits no sample.
**Done when.** A test with both settings pushes the sample with the real run id.

### An override of a host tracer provider that is not an SDK `TracerProvider` is still attempted
**What.** `configure_tracing` in `src/firecube/core/observability/tracing.py` leaves a host provider alone only when it is an SDK `TracerProvider`. For another provider, such as `NoOpTracerProvider`, it calls `set_tracer_provider`, and OpenTelemetry logs "Overriding of current TracerProvider is not allowed" on each command.
**Why.** Every command logs a warning in a host that installed its own provider.
**Done when.** The host provider is tested by its API type, and a test with a `NoOpTracerProvider` logs no override.

### A second tracing configuration keeps the first service name
**What.** `configure_tracing` in `src/firecube/core/observability/tracing.py` returns the provider it already holds, so two configurations with no `shutdown_tracing` between them keep the first `service.name`.
**Why.** Spans of the second caller carry the wrong service identity.
**Done when.** A test configures tracing twice with two names and shows the second name on the spans of the second call.

### A tracer obtained before a reconfigure stops exporting
**What.** A tracer taken from a provider that `shutdown_tracing` retired keeps its reference to the retired span processor and exports nothing after `configure_tracing` installs a new provider. `telemetry/sinks.py` and `telemetry/pushgateway.py` under `src/firecube/core/observability/` cache such a tracer in `self._tracer`.
**Why.** A long-lived sink may drop its spans after a reconfigure.
**Done when.** A test reconfigures tracing while a sink is alive and sees its spans exported. The fix resolves the provider on each span or resets cached tracers at shutdown.

### `InstrumentedFilesystem` does not time `read_version`
**What.** `read_version` is not in `_timed_methods` of `InstrumentedFilesystem` in `src/firecube/core/filesystem/instrumentation.py`, so the call passes through unrecorded.
**Why.** Version-pinned reads are missing from the filesystem call metrics.
**Done when.** A test shows `read_version` recorded through `record_fs_call`.

### Direct-S3 completion reports zero byte and file counts
**What.** `complete_s3_direct` in `src/firecube/core/storage/completion.py` returns a `storage_result` with zero counters.
**Why.** The run summary of a direct S3 write shows no bytes or files.
**Done when.** Per-run counters are wired into the completion path through filesystem instrumentation, and a test shows non-zero counts.

## Documentation

### Planned documentation pages that do not exist
**What.** Twelve pages are planned and absent from `docs/` and the `mkdocs.yml` nav. Concepts: "Source Discovery And STAC Sources", "Adopting A Foreign Store", "Catalogs", "Validation And Comparison". Operations: "Ingest From The Command Line", "Re-Run Or Resume An Ingest", "Validate A Parquet Dataset", "Consolidate A Parquet Dataset", "Advise On Batch Size", "Check CF-1.8 Compliance", "Check The Health Of A Product". Getting Started: "Install For Production".
**Why.** `firecube advise batch-size`, `advise compliance`, `parquet validate` and `parquet consolidate` have no task page, and the quickstart is the only page that shows `firecube ingest`.
**Done when.** Each title is an H1 under `docs/` and an entry in the `mkdocs.yml` nav.

### Reference page for re-applying a metadata revision
**What.** No page in `docs/reference/` states when `firecube zarr metadata apply` runs a metadata revision again and when it refuses ("already applied by run", "undone" rows). `docs/operations/zarr/apply-a-metadata-revision.md` shows only the two table rows.
**Why.** Operators cannot tell which option change makes a second apply run.
**Done when.** A reference page states the rule and `mkdocs.yml` lists it.

### Archive pages omit the Tensogram deprecation
**What.** `archive create --archive-format tensogram` warns "deprecated" (`src/firecube/cli/archive/_create.py`, `src/firecube/_api/archive.py`) and `plans/DESIGN.md` says v0.2.0 ends the creation. `docs/operations/archive/create-a-full-archive.md` and `docs/concepts/versioning/tensogram.md` carry no deprecation notice.
**Why.** A reader chooses a format that v0.2.0 removes.
**Done when.** Both pages state the deprecation and the v0.2.0 removal.

### OTEL_DEBUG accepted values are not documented
**What.** `configure_tracing` in `src/firecube/core/observability/tracing.py` accepts `1`, `true` and `yes` in any case. `docs/operations/export-traces-over-otlp.md` names `true` only.
**Why.** A reader does not know the other accepted values.
**Done when.** The page lists the three values.

### Concept page titles that start with How
**What.** `docs/concepts/plugin-model.md` ("How A Plugin Runs") and `docs/concepts/parallel-writes/index.md` ("How Parallel Writes Stay Safe") are not noun phrases. `.prompts/docs-policy.md` bans "What" only and asks for a noun phrase. Decide: align the policy or the two titles.
**Why.** The policy and the pages disagree.
**Done when.** The policy and the titles agree.

### memory-budget of zarr rechunk has three meanings
**What.** `docs/operations/zarr/rechunk/plan-and-run.md` and the CLI help call `--memory-budget` a plan limit for all writers. The docstring of `memory_budget` in `src/firecube/_api/zarr.py` says "one array's copy". Decide one meaning, then align the texts.
**Why.** The same word means different limits.
**Done when.** The page, the CLI help and the docstring give one meaning.

### The archive-create page has no section on recovery after a kill
**What.** `docs/operations/archive/create-a-full-archive.md` has no "Recover After A Kill" section. `docs/operations/recover/recover-after-a-killed-maintenance-command.md` sends the reader of its `archive create` row to that page. A kill during the work leaves the claim `<label>:maintenance:archive_create` and no run, with no archive, a `.partial` file or a whole archive.
**Why.** The stale sweep finds no run to abandon, so an operator has no stated way to free the product or to know whether the archive is whole.
**Done when.** The page has the section, with one row for each state a kill can leave and the recovery of each, and its failure table links to it.

### Three commands have no row in the recovery table
**What.** `zarr index rebuild`, `zarr metadata consolidate` and `chunks compact rebuild` have no row in `docs/operations/recover/recover-after-a-killed-maintenance-command.md`. What a killed run leaves is not known.
**Why.** An operator cannot recover after a kill.
**Done when.** Each command is killed once, its leftovers are known, and the table has a row for it.

### `replaces_index_ranges` is visible in span metadata and the specification does not name it
**What.** `REPLACES_INDEX_RANGES` in `src/firecube/core/controlplane/_ledger.py` is written into span metadata, and `docs/reference/control-plane-spec.md` does not name the field.
**Why.** A reader of the specification cannot account for a field they see in span records.
**Done when.** The field is in the specification, or hidden from the metadata.

### A docstring compares with nothing
**What.** The docstring of `ManifestRepository.write_checkpoint` in `src/firecube/core/controlplane/repo.py` says "as the checkpoint did", which no longer compares anything.
**Why.** The sentence misleads a reader.
**Done when.** The clause is removed.

### Three comments still say "compact cache"
**What.** `tests/fixtures/stores/build_store.py`, `tests/integration/test_pipeline_manifest_creation.py` and `tests/integration/test_run_record_backward_compat.py` say "compact cache". Output, errors and pages say "checkpoint".
**Why.** The old name remains in the tests.
**Done when.** `rg 'compact cache' src tests` finds none of them.

### The process-replaced entry of the changelog names the refused completion as the place of detection
**What.** `CHANGELOG.md` says Firecube detects a replaced attempt "when it refuses the completion of that process". A failure record or a maintenance failure check can also detect it.
**Why.** The entry is narrower than the code.
**Done when.** The entry names every place of detection.

### Docstrings describe the lifecycle check as a difference from the recorded rule
**What.** The `lifecycle` attribute and class docstring in `src/firecube/maintenance/release/verify.py` and the `Raises` section of `_require_pins` in `create.py` say the lifecycle "differs from the recorded one". `_lifecycle_changed` in `versions.py` reports a change only when the lifecycle cannot be read or a rule expires noncurrent versions of the product.
**Why.** The docstrings misstate what `release verify` and a resumed pinned release refuse on.
**Done when.** The docstrings name the rule that `_lifecycle_changed` applies.

### A comment in `staged_metadata.py` overstates when the root differs
**What.** The comment in `_seed_root_metadata` of `src/firecube/ingestor/runtime/zarr/staged_metadata.py` says a root "the writer created empty differs". An empty-attrs target root can be byte-identical, and the seed then leaves it alone.
**Why.** The comment states a case the code does not take.
**Done when.** The comment says the root is replaced only when its bytes differ.

### `RangeOverlapError` docstring prints a shell command
**What.** The docstring in `src/firecube/ingestor/errors.py` says "firecube chunks runs abandon ..." and the exceptions reference page renders it.
**Why.** The reference page carries CLI text that the library gate forbids elsewhere.
**Done when.** The docstring names the operation without shell text and the page is regenerated.

### The refusal to upload the home directory or `/` is undocumented
**What.** `src/firecube/core/storage/completion.py` raises `StorageError` ("Critical Safety") when the staged upload source resolves to the home directory or `/`. No page under `docs/` names it.
**Why.** An operator who hits the error has no page that explains it.
**Done when.** The staged-run documentation names the refusal, or the refusal becomes configurable and the page says how.

### Resume-time codec drift is not documented
**What.** `docs/guides/plugins/configure-zarr-compression.md` and `docs/reference/config.md` do not say what a resume does when the codecs change.
**Why.** A reader with an existing cube cannot tell that a changed declared codec raises `SchemaDriftError`, how to keep the codecs, or that no in-place codec migration exists.
**Done when.** Both pages state the error, the two ways to keep codecs on append, and the re-ingest path, matching the decision of the template-level codec entry.

### Operator pages do not say which array attribute change makes a slot ingest refuse with schema drift
**What.** After `zarr metadata set` changes a spec attribute such as `units` on an array, the next slot ingest exits 1 with "Schema drift ... attrs['units']". An attribute that the plugin spec does not name, such as `calendar`, added the same way did not refuse. `docs/operations/zarr/change-metadata.md` mentions neither, and "Schema drift" is in `docs/concepts/zarr-products/zarr-metadata.md` only.
**Why.** An operator changes metadata and finds the effect on the next ingest.
**Done when.** The task page states which attribute changes drift and which do not, and links the concept page.

### The recovery row for an undone ad-hoc metadata revision says to run the command again, and the apply refuses
**What.** `docs/operations/zarr/apply-a-metadata-revision.md` says for a row marked `undone`: "Run the same command again". For an ad-hoc revision from `zarr metadata set`, `zarr metadata apply` exits 1 with "no installed Zarr metadata revision has the id".
**Why.** The advice does not work for the ad-hoc case.
**Done when.** The row says that an ad-hoc revision is set again with `zarr metadata set`, or the apply accepts the id. A test pins the chosen path.

### `ingest-from-python.md` does not say that a script needs a `__main__` guard for a plugin that starts processes
**What.** A script that calls `Product.ingest` of a plugin with a spawn-context process pool and no `if __name__ == "__main__":` guard fails with `BrokenProcessPool`, and a dry run fails the same way. With the guard the call succeeds. `docs/operations/ingest-from-python.md` shows no guard.
**Why.** The documented pattern fails as written for such a plugin.
**Done when.** The page shows the guard and states why a script needs it.

### Two Python blocks in the docs do not parse alone
**What.** Two blocks in the pages of the documentation are fragments with indented continuation lines that belong inside a function shown earlier. The other 72 blocks parse.
**Why.** A reader who copies the block gets a syntax error.
**Done when.** Every Python block parses, or a fragment is marked as one, and a test parses the blocks.

## Tests and tooling

### No test pins SpanListing
**What.** `SpanListing` is checked only by the list of exported names.
**Why.** A change of its fields or of its frozen state passes unseen.
**Done when.** A test asserts the type, its two tuple fields and that it is frozen.

### Two fixtures restore a plugin registry from before a reload
**What.** The fixtures in `tests/integration/test_preallocate_regular_axis_dense.py` and `tests/integration/test_irregular_axis_pipeline.py` clear `AVAILABLE_INGESTORS`, reload the plugin modules and restore the snapshot taken before the reload.
**Why.** The restored classes keep a config class that is no longer the module's, so a later test that resolves `regular_axis_calendar` or `irregular_axis_calendar` by name fails in `index_spec` with an empty message.
**Done when.** The fixtures register the reloaded classes.

### Comments and test helpers left stale by the 0.1.9 fixes
**What.** `batch_runner.py` says "every seeding error propagates" while `staged_metadata.py` still suppresses with `strict=False`. `restore_preflight.py` says a zip restore counts a root `zarr.json`. `AppendResumeService._resume_existing` now means resume or force. Two docstrings in `tests/integration/test_force_reingest_state.py` are wrong. `tests/unit/test_zarr_staged_metadata.py` imports `data_objects` from an integration test. `tests/integration/test_zarr_rechunk_command.py` parses the dry-run manifest with a regular expression that fixes the member order.
**Why.** A reader is told something the code does not do, and two tests depend on another test file and on JSON key order.
**Done when.** The comments state what the code does, the helper lives in `tests/helpers`, and the test parses the manifest as JSON.

### Deletion-plan tests miss the wrong-kind plan and accept any error
**What.** No test passes a plan of the wrong type to a deletion method. The forging test accepts any `TypeError` or `ValueError`, so one row reaches its intended refusal.
**Why.** A change of the refusal passes unseen.
**Done when.** A wrong-kind row exists and each forging row asserts its exact message.

### Tests import public names from firecube._api
**What.** `tests/cli/test_zarr_multires_contract.py` imports `MultiresPlan` from `firecube._api.zarr`. `tests/integration/test_cli_advise_compliance.py` and `tests/unit/test_advise_cli.py` import `GroupNotFoundError` from `firecube._api.advise`. Both names are public.
**Why.** The tests do not check the public path.
**Done when.** The tests import the names from `firecube`.

### Two library-call tests pin refusals that no public method accepts
**What.** `test_upgrade_library_call_refuses_a_write_mode_or_execution_params` in `tests/integration/test_zarr_metadata_command.py` and `test_library_call_refuses_write_mode_execution_and_scratch_in_target` in `tests/integration/test_zarr_rechunk_command.py` call the maintenance functions with `write_mode` or `execution`, which `p.zarr.upgrade` and `p.zarr.rechunk` do not take.
**Why.** The tests guard a call path no public door reaches, so they can break a refactor without protecting a user.
**Done when.** The decision is made: each of the two tests is deleted, or kept with its docstring naming the caller it protects.

### CI cost rows cannot see a cost that exists only on S3
**What.** The cost rows in `tests/architecture/test_command_cost_rows.py` run on local disk, where listings do not page and no parent fallback exists. Only a request-count campaign on moto sees such a cost.
**Why.** An S3-only cost regression passes CI.
**Done when.** A moto row exists for every hot path, including one above 1,000 prior runs.

### The remote mirror write route has no focused test
**What.** `_open_store_for_mirror` in `src/firecube/core/controlplane/manager.py` has no row of its own that opens a remote store. No test names it.
**Why.** A change to the remote mirror route passes the suite unnoticed.
**Done when.** A moto-backed test opens a remote store through `_open_store_for_mirror`.

### The cost gate has no check that its table only shrinks
**What.** The docstring of `tests/architecture/test_command_cost_rows.py` says the table only shrinks. The test finds a row that matches nothing, but an added row in `DEFERRED_V020` or the caller allowlist is unchecked.
**Why.** The table can grow without anyone deciding it.
**Done when.** A test fails when a row is added to the table beyond a recorded base.

### Two added test rows assert too little
**What.** `test_bypass_flag_clears_existing_span_block` in `tests/unit/test_resume_guard.py` asserts nothing beyond "no exception". `test_the_admission_refuses_on_every_marker_while_it_stays` in `tests/unit/test_controlplane_ledger.py` matches the refusal with `match="a"`.
**Why.** Neither test fails when the behaviour it names breaks.
**Done when.** Each asserts the state or the message it names, and fails when its fix is reverted.

### Two methods have no caller in `src/` and tests depend on them
**What.** `ChunkManager.time_coverage_summary` in `src/firecube/core/controlplane/manager.py` and `read_run_segment` in `src/firecube/core/controlplane/_wal_reader.py` have no caller in `src/`. `tests/unit/test_chunk_manager.py` and `tests/integration/test_force_reingest_state.py` call `time_coverage_summary`.
**Why.** Dead code keeps tests that pin it.
**Done when.** Both methods and their tests are removed.

### A docstring names a class that no longer exists
**What.** The docstring in `tests/architecture/test_cli_boundary.py` names `ClaimService._claim_path_for`. The class is `FilesystemClaimService` in `src/firecube/core/controlplane/claims.py`.
**Why.** The docstring points at nothing.
**Done when.** It says `FilesystemClaimService._claim_path_for`.

### Unused re-exports in the metadata journal module
**What.** `src/firecube/maintenance/zarr/metadata/journal.py` re-exports names from `src/firecube/maintenance/zarr/_journal.py` under `# noqa: F401`, and most have no importer through that module.
**Why.** Dead re-exports hide real import paths.
**Done when.** Each re-export has an importer through that module or is removed.

### Tests missing for snapshot inventories, the store container and release export
**What.** No test was found for: a check that `snapshot take --inventory` hands the flag to the inventory writer; mixed-root exclusion and foreign objects after the store-container copy; the container refusals for a protocol, S3 versions, a symlinked root and an alias; a real S3 or `obstore` run of `release export` (tests use moto only); a started ingest with a `zarr_region` claim refusing `snapshot restore`, two competing restores, and a restore over an inventoried snapshot.
**Why.** Each path ships untested.
**Done when.** Each of the listed cases has a test that asserts the state it names.

### No test pins `title` and `history` across a metadata revision or a release followed by an ingest
**What.** `tests/integration/test_e2e_zarr_ingest_preflight_wiring.py` covers attribute drift between two ingest batches only. No test ingests after a `zarr metadata` revision or a `release create` and checks that `title` and `history` survive.
**Why.** A regression in the merge of group attributes would pass the suite.
**Done when.** A test runs an ingest after each of the two operations and asserts both attributes.

### No test refuses a child directory that holds only `.zattrs` or `.zmetadata` beneath a v3 group
**What.** `tests/unit/test_zarr_metadata_documents.py` tests a root directory with only `.zattrs` or `.zmetadata`. No test covers such a directory below a v3 group, which the strict probe of `_enclosing_product` in `src/firecube/maintenance/zarr/rechunk/places.py` also reads.
**Why.** The format refusal could regress for nested directories unnoticed.
**Done when.** A test refuses a v3 group with a child directory that holds only one of the two documents.

### Test gaps of the rechunk and export paths
**What.** Three cases have no test. The `--product-name` override of `zarr rechunk` and the label it leaves on the target. `zarr compare --strict` exiting 2 on a dual-format store. A zarr-python 2.18 reader for the v2 export, because the v2 read test in `tests/integration/test_zarr_rechunk_command.py` runs with `zarr<3`, not 2.18.
**Why.** These behaviours can regress unnoticed.
**Done when.** Each case has a test, and the v2 read test pins `zarr==2.18`.

### Test gaps in `tests/unit/test_zarr_metadata_documents.py`
**What.** Four gaps remain. The patch test has no explicit null `attributes` row. The no-array-listing assertion in `test_walk_never_lists_array_directories` runs on format 2 only. The noise fixture holds no checkpoint file. No test covers a node-free directory that holds a nested node.
**Why.** Each can regress without a failing test.
**Done when.** Each gap has a test row, and the listing test is parametrised over both formats.

### Gregorian integer array in time-coordinate consolidation has no test
**What.** `_is_encoded_time_coord` in `src/firecube/core/zarr/coord_consolidation.py` treats an integer array as a calendar coordinate only when its `calendar` attr is not Gregorian-like. `tests/integration/test_consolidate_time_coord_command.py` has no case for a Gregorian integer array with `units` and `calendar`.
**Why.** A later change of the predicate is not guarded.
**Done when.** That test file holds a row that runs such an array and asserts the outcome.

### Plugin discovery in tests depends on import order
**What.** Fixture plugins are found through import side effects of `src/firecube/ingestor/registry/loader.py`, not only through entry points. `tests/integration/test_cli_input_data_presence.py::test_override_discovery_no_input_data_succeeds` fails in the full lane because a plugin-registry reload in `tests/integration/test_cli_zarr_preallocate_slot_index.py` leaves a stale class.
**Why.** The suite result depends on test order.
**Done when.** Running the two test files together, in either order, in one pytest process passes.

### No test for a staged slot-window run on an unmarked coordinate
**What.** Such a run is legitimate and writes the right values. The rule that publishes an unmarked coordinate's staged PUT depends on it. No test under `tests/` names the case.
**Why.** A mutant that skips every coordinate chunk fails four other staged tests but no test for this case.
**Done when.** A test runs a staged slot-window ingest on an unmarked coordinate and asserts the stored values.

### Three Tensogram restore refusals have no persistent test
**What.** `tests/integration/test_tensogram_archive.py` does not pin the remote root-group replacement (a remote target keeps mode `"w"`), the structural-check refusal, or the relative-target refusal of `tgm_to_zarr` in `src/firecube/core/archive/tensogram/restore.py`.
**Why.** A change can drop a refusal unnoticed.
**Done when.** One test per refusal asserts the refusal and that nothing is deleted.

### Two `ValueError`s of the archive library have no test
**What.** `create_archive` and `restore_archive` raise `ValueError` for an unknown `archive_format`, and `create_archive` for a zip archive given `group`, `start_date`, `end_date` or `variables`. No test under `tests/` matches the messages.
**Why.** The commands cannot reach the refusals, so only a library-level test pins them.
**Done when.** A test calls each library function with the bad argument and asserts the `ValueError`.

### The live-metadata scanner misses indirect open spellings
**What.** `test_zarr_metadata_opens_read_live_metadata` in `tests/unit/test_no_raw_fsspec_usage.py` does not flag `from zarr.api import synchronous as zs`, `getattr(zarr, "open_group")(p)` or an assigned callable `op = zarr.open_group`.
**Why.** An open that reads a stale snapshot can pass the gate.
**Done when.** The scanner flags each spelling, or rejects indirect open forms, with a case for each in the test.

### The restore snapshot test covers one group only
**What.** `test_remote_grouped_restore_refreshes_existing_root_snapshot` in `tests/integration/test_tensogram_archive.py` restores `--group g1` only.
**Why.** A snapshot refresh after several groups is untested.
**Done when.** The test restores several groups (for example `g1` to `g3`) and checks the refreshed snapshot.

### The CLI boundary gate misses module constants and `warn` arguments
**What.** `tests/architecture/test_cli_boundary.py` checks strings under `raise`, f-strings and logging calls only.
**Why.** A module constant or a `warn` argument that names a CLI command passes the gate.
**Done when.** The gate scans module-level string constants and `warn` arguments, and a test string with a flag fails it.

### Fixed sleep in the maintenance claims test
**What.** `tests/integration/test_maintenance_claims.py` calls `time.sleep(2.5)`.
**Why.** The test is slow and timing-dependent.
**Done when.** The test waits on a condition instead of a fixed sleep.

### `cli_test_plugin` cannot complete a run against a `file://` target
**What.** `_process_batch` of `cli_test_plugin` in `tests/fixtures/firecube_test_plugins/src/cli_test_plugin/__init__.py` returns `Path(ctx.target)`, which turns `file:///x` into `file:/x`.
**Why.** The run fails with `Malformed URI`, and `tests/integration/test_ingest_stac_options.py` patches around it.
**Done when.** The fixture returns a URI string and the `_keep_target_uri` workaround is removed.

### Repo-wide test against cross-package private imports
**What.** `tests/architecture/test_cli_no_private_cross_subsystem_imports.py` covers `cli/` only. `src/firecube/ingestor/runtime/telemetry.py` (`_to_number`) and `src/firecube/ingestor/runtime/tensogram/strategy.py` (`_find_time_dim`) import private names from `core`.
**Why.** No test stops a new cross-subsystem underscore import outside the CLI.
**Done when.** An architecture test scans `src/firecube/` for `ImportFrom` of an underscore name across first-level subpackages, with an allowlist that gives a reason per entry (pattern of `tests/unit/test_no_raw_fsspec_usage.py`), and each current import is promoted, accepted or listed.

### The `plugin` pytest marker is applied in one module
**What.** `pyproject.toml` registers the marker `plugin`, and only `tests/integration/test_slot_index_fixture_plugins.py` uses it.
**Why.** A registered marker that selects one module misleads anyone who runs `-m plugin`.
**Done when.** Decision: delete the registration, or apply the marker to the other plugin-specific suites.

