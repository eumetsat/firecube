# Design

This document records the architecture rules and the decisions behind them. It states what is true of the code now and must stay true. Dated decisions are logged in [DONE.md](DONE.md). `AGENTS.md` routes to this file and holds no copy of these rules. When a rule changes, update this file.

Firecube is a **batch ingestion worker** for EO datasets. It writes Zarr/Parquet and maintains a product-local `.firecube/` control-plane root used for idempotency, resume safety, cleanup, and write coordination. The design is shaped by two constraints: runs execute inside short-lived containers (Kubeflow/Argo model), and plugins must not reach into engine internals.

## Goal

Firecube keeps a live cube that takes new data, and it packages a finished state of that cube as a release.

- A plain reader may see a write in progress. This is the near-real-time case and it stays.
- Firecube does not offer ACID, branches or time travel. Those need an indirection layer that readers resolve through. Firecube does not compete there, and no page claims it.
- A plugin says what the cube is. The CLI says what to do to an existing cube. The store is the truth after creation, and changes go through recorded operations.

## Architectural Invariants

These rules are non-negotiable. Violating any of them requires a `plans/DONE.md` entry explaining the exception.

- **One container == one run** (Kubeflow/Argo/job-runner model). Do not add an internal scheduler/queue. A call of `p.ingest` from Python is one run, as one `firecube ingest` command is one run. Parallel throughput comes from the orchestrator scheduling disjoint time slices, not from shared writers inside a run.
- Runs must be idempotent over explicit slices, such as horizon, group, time window, or slot range. Concurrency must be planned over disjoint slices. Append-style writes are serialized; direct-Zarr writes may run concurrently only for pre-planned disjoint regions protected by control-plane claims.
- **No shared mutation in workers**: worker threads/processors must only receive immutable context/options.
- **Manifest/cleanup bookkeeping is engine-owned**: plugins and engine runtime code write lifecycle state through `SpanRecorder` and `ChunkManager`, never by writing `.firecube/` files directly.
- **No ad-hoc storage wiring**: do not call `fsspec.filesystem(...)` or parse URIs directly in new code; use `src/firecube/core/filesystem/` and `src/firecube/core/uris.py`. Use the `create_filesystem(binding)` factory, never instantiate filesystem objects directly. The one exception is the forwarding wrapper of DuckDB reads (Decided Questions, "How does Firecube use DuckDB?").
- **One driver everywhere**: `StorageConfig.storage_driver` selects fsspec (default) or obstore. If obstore, ALL write-domain I/O (zarr writes, control plane, uploads) uses obstore. No mixing.
- **GenericParquet target ownership**: until stable logical-slice replay is supported, the template requires a fresh target with no prior runs or payload. A product claim lasts through promotion and terminal recording; batches retain per-path claims and refuse existing part paths. Resume/force do not bypass this guard.
- **A command's storage requests do not grow with the number of prior runs.** The control plane answers every question about the history from the checkpoint and the ledger tail and does not read each run. `tests/architecture/test_command_cost_rows.py` holds one row per command of the Click tree and a caller allowlist for the collection methods and full-scan primitives of `ChunkManager`. A command with no row fails, a new caller fails, and the rows only shrink. Its module docstring defines the row classes.
  - A path with stored slots reads one checkpoint block for each 256 stored slots, so its request count depends on the stored slots and not on the runs.
  - A refused plain rerun of `ingest` is flat in the number of prior runs, except while the checkpoint count of failed attempts that may have left spans is above 0. The allowlist row of `ResumeGuard._failed_run_ids` carries this as a named exception.
  - The first write after the upgrade of an older layout is bounded by 5R + 512 requests, with R the runs of the old layout (`docs/reference/control-plane-spec.md`, Upgrade).
  - Known limit of the gate: the CI rows count driver calls on local disk, where a listing does not page. A cost that exists only on S3 is invisible to them.
- **Refusal text carries facts, the CLI renders commands**: a structured refusal's text is a `Message` of typed parts (`src/firecube/core/errors.py`). A new refusal that names a command or flag must be a `Message`. `src/firecube/cli/_recovery.py` renders the flags and commands from the Click definitions. A `Message` is joined only with `Message.join`.
- **One CLI URI rule**: `parse_and_validate_uri` in `src/firecube/cli/_uri_policy.py` admits every storage URI option and argument of the CLI and returns a `StorageUri`. It refuses `stac://`. The `--input-data` of `ingest`, `zarr preallocate` and `zarr slots` goes through `parse_and_validate_source_uri`, which also admits `stac://` and returns a `StacCollectionUri`. A `StorageUri` never holds `stac://`, and a command without a STAC branch refuses a `StacCollectionUri` before any I/O. `test_cli_parses_uris_only_in_uri_policy` in `tests/architecture/test_cli_boundary.py` fails when another `cli/` module parses a URI. The allowlists of that gate only shrink, and a new violation is not given a row.
- **Source-side fsspec is allowlisted, not a violation**: validation and the tensogram converter use `_open_fsspec_url()` for arbitrary external inputs, each call site listed in `_FSSPEC_PERMANENT_ALLOWLIST` of `tests/unit/test_no_raw_fsspec_usage.py`. Source discovery and workspace materialization read through `open_source_filesystem`, and an `http://` or `https://` source goes through `download_http_source`, both in `src/firecube/core/filesystem/ops.py`. The http download uses fsspec whatever driver the run selects. A `SourceItem` is read by its `href`, never by `SourceItem.scheme`. `tests/integration/test_one_driver_invariant.py` enforces the write domain.
- **Zarr metadata is read live**: every `zarr.open_group` and `zarr.open` in `src/firecube` passes `use_consolidated=False`, and every xarray Zarr open passes `consolidated=False`, at the call or through `ZarrIO.open_group` and `ZarrIO.open_dataset`. A group reached through another group keeps its own snapshot, so code reading below the root reads arrays by full path from a live group and opens each group with `use_consolidated=False` before it lists the children. zarr 3.2.1 ignores `use_consolidated_for_children` when the listed group itself carries consolidated metadata. `open_array` is exempt. The two archive validators and the snapshot refresh keep a default open. `ZarrIO.write_dataset` never creates a consolidated snapshot, and `ZarrIO.refresh_consolidated_metadata` rewrites the snapshot of each group that already has one and creates none. `test_zarr_metadata_opens_read_live_metadata` in `tests/unit/test_no_raw_fsspec_usage.py` pins the opens, and a new open is not given a row.
- **Staged metadata seeding is a runtime-level concern, not a template-level concern.** Templates MUST NOT call `seed_staged_metadata_for_batch` or `seed_staged_store_metadata` directly. The runtime invokes seeding before any Zarr append/cursor logic runs, via `_zarr_pre_batch_hook` in `src/firecube/ingestor/runtime/engine.py`.
- The packages of `src/firecube/maintenance/` form no import cycle, and `tests/architecture` fails on one.
- `StorageSession.delete` is recursive. To delete the one object at a URI, call `StorageSession.delete_literal`, which expands no glob character.
- The library operations behind the commands import no Click, and the Click commands are thin callers. A command opens a `Product` with `firecube.open_product` and calls a method of one of its families: `p.archive`, `p.release`, `p.snapshot`, `p.zarr` (with `p.zarr.metadata` and `p.zarr.index`), `p.chunks` (with `runs`, `claims` and `compact`), `p.advise`, `p.catalog`, `p.parquet`, `p.adopt()` and `p.ingest()`. A read command reads through `p.records`. The CLI resolves flag, config file and environment precedence in `src/firecube/cli/_resolve.py`, and methods do not. A command handles options and binding, makes one call and renders the result. Progress goes through the `report` and `warn` callables, never straight to stdout or stderr. Slot intervals are half-open `[start, end)`, and `SpanInfo.slot_ranges` reports them so. The stored `time_index_ranges` of a span record and `firecube.core.controlplane.ranges` are inclusive.
- `consolidate_time_coords` (`src/firecube/core/zarr/coord_consolidation.py`) writes outside `guarded_write` and `MetadataAuthority` and takes no claim. Do not copy that pattern.

## Control-Plane Model

The rules of the `.firecube/` control plane, and the standard that every change to it meets, are in [CONTROL_PLANE.md](CONTROL_PLANE.md).

## Plugin Contract

Plugins interact with the engine through a narrow public surface. Reaching past it is a boundary violation.

- The public surface is `firecube.plugin_sdk` and the optional `firecube.ingestor.extensions`. The modules `firecube.ingestor.api` and `firecube.core.api` are deprecated until v0.2.0 and warn once per process. Deep imports into `runtime/` or `core/` internals are not part of the contract and break on internal refactors.
- Every concrete `BaseIngestor` subclass must declare `PRODUCT_NAME: ClassVar[str]`, enforced at class-definition time via `__init_subclass__`. Abstract templates (e.g. `GenericZarrIngestor`) are exempt.
- `PipelineResult.metrics` is typed `ResultMetrics` and `PipelineResult.outputs` is `OutputPaths`, not plain dicts. A plugin returns `PipelineResult(outputs=OutputPaths(primary=...))`. The legacy `output_path=` kwarg of `PipelineResult` and `IngestResult` raises `TypeError`.
- Parallel DirectZarr plugins declare `index_spec(ctx) -> IndexSpec | None`. `None` means serial mode. A non-`None` spec enables engine-owned slot-index resolution and parallel ingestion.
- Plugins that return an `IndexSpec` must also implement `inspect_item(item, ctx) -> ItemInfo | None`. It maps each source item to a coordinate the engine can place in the resolved index.
- `resolved_index(ctx)` is engine-owned. Plugins use it for read-only lookup, not for deriving their own slot model.
- Extensions provide domain-agnostic processing utilities and explicitly supported lifecycle mixins. Plugins own product interpretation, filename conventions, grouping, coordinate meaning, quality rules, and published metadata. Pattern parsing requires a caller-supplied format and a complete match. It does not infer horizons, discover groups, select sources, or assign meaning to time fields. The Regex Guessing prohibition in STYLE.md still applies.
- A plugin that wants its cube at the store root declares it: a DirectZarr plugin declares `ZarrGroupSpec(group="/")` as its only group, and a GenericZarr plugin returns `["/"]` from `get_batch_groups`. Core has no switch, flag or option for it, and `""` and `"/"` both name the root.
- The time dimension name is declared by the plugin as `time_dim_name: ClassVar[str]` on the `BaseIngestor` subclass (default `"timestamp"`). It is not a config-tier field, because it is a property of the product and not a per-run knob. An existing cube with another name fails loudly.
- Time-coverage decoding is self-describing through `(dtype, attrs)` with `firecube.plugin_sdk.decode_time_array`. Firecube does not expose CF as a domain concept.
- The calendar is a property of the time axis. Gregorian is its default value, `proleptic_gregorian` is the canonical name, and `standard` and `gregorian` are aliases. `src/firecube/core/time/encoding.py` selects the storage encoding from the declared calendar. A Gregorian axis stores `datetime64`. Any other calendar stores a CF-encoded number with `units` and `calendar` attrs. The engine has no calendar arithmetic of its own.

## Zarr Runtime Surfaces

Zarr is treated as a runtime subsystem with multiple write strategies, not a single helper function. Simple plugins return `xr.Dataset`, and advanced plugins declare explicit schema and write intents.

- **Template layer** (`firecube.ingestor.templates`): `GenericZarrIngestor` for xarray-append plugins, `DirectZarrIngestor` for region-write plugins.
- **Strategy layer** (`firecube.ingestor.runtime.zarr.strategies`): `AppendStrategy` wraps the xarray-append path; `IndexedRegionStrategy` executes `WriteIntent` lists via `RegionZarrWriter`. Two `@runtime_checkable` Protocols in `runtime/zarr/contracts.py` are the stable seam: `AppendWriteStrategy` and `RegionWriteStrategy`.
- **Orchestrator layer** (`runtime/zarr/append.py`): `append_time_groups` coordinates per-group/per-batch iteration.
- **Services layer** (`runtime/zarr/append_services.py`): `AppendResumeService`, `AppendTimestampState`, `AppendWriteExecutor`, `AppendCoverageBuilder`. Each service owns one concern.
- Append hosts stop at the first failed batch (`stop_on_batch_failure`, a template capability: `True` on `GenericZarrIngestor`, `False` on `BaseIngestor`, Parquet and DirectZarr), so no batch appends past a gap. Appends commit in planner batch order through the ordered write gate, and `pipeline_workers>1` parallelises `prepare_batch_data` only. A failed batch's region slots are marked `failed_batch`, its tail truncated, and one span record per `(run, batch, group)` carries the ranges.

## Observability Rules

- CLI initializes observability via `src/firecube/core/observability/`.
- Plugins emit metrics and log-style events via `ctx.telemetry` (injected), not by importing Prometheus or OTel directly. The engine owns the `metrics["storage"]` injection.
- This is a batch worker: push end-of-run metrics (Pushgateway style) instead of serving a long-lived `/metrics` HTTP endpoint.
- Metric schema is owned by `src/firecube/core/observability/metrics.py`. Domain collectors (`core/filesystem/instrumentation.py`, `core/controlplane/metrics.py`) import key constants from there; never define string-literal summary keys inline.
- `duration_cpu_s` is process-wide CPU from `time.process_time()` over the processing window in `PipelineRunner.run_state`. Do not sum it from per-batch `time.thread_time()`. That value sees only the orchestrating thread and undercounts the CPU of dask, HDF5 and netCDF worker threads.
- Tracing helpers (`span`, `set_current_span_attribute`, `capture_context`, `attach_context`, `detach_context`, `propagated_context`) are the only sanctioned way to use OpenTelemetry in firecube outside `core/observability/`. Direct `opentelemetry` imports are forbidden outside that package and enforced by `tests/unit/test_observability_boundaries.py`.

## Decided Questions

- **Write mode: staged vs direct?** The explicit flag `--write-mode [staged|direct]` is required. Firecube infers it from neither the URI scheme nor the storage type. Only `ingest`, `zarr preallocate` and `zarr slots` take it. `zarr upgrade` and `zarr rechunk` take no `--write-mode` and build no `ExecutionParams`.
- **Storage driver selection?** The flag `--storage-driver [fsspec|obstore]` selects the driver. If the flag is omitted, `FIRECUBE_STORAGE_DRIVER` or `[storage].driver` selects it, and the default is `fsspec`. One driver per run, no mixing.
- **How does Firecube use DuckDB?** Decision of 2026-12-14. DuckDB is a processing engine for Parquet and reaches no storage on its own.
  - One function opens every connection: `open_locked_connection` in `src/firecube/core/duckdb/connection.py`. No other code calls `duckdb.connect`. The engine reaches DuckDB through `parquet consolidate` only.
  - The lock-down runs in a fixed order. The startup options go to `duckdb.connect`. Then come the directories, the resource limits, the fixed `SET` statements, the two allow-lists, `enable_external_access = false` and `lock_configuration = true`. `open_locked_connection` holds the full order. The filesystem is registered before the allow-lists, and external access closes before the lock, because a closed configuration accepts no later change.
  - The lock-down has four written exceptions, all in the module docstring. `disabled_filesystems` is not set, because its effect cannot be verified. `temp_file_encryption` is `false`, because `true` needs a module that only httpfs brings. The settings of httpfs are absent, because the lock-down forbids loading it. `max_execution_time` keeps its default, because it is not a security setting.
  - A value reaches DuckDB as a bound parameter. A fixed value of the lock-down is a literal that the module renders. An identifier goes through `quote_identifier`, which accepts a dotted name. Each part holds letters, digits and underscores and does not start with a digit.
  - DuckDB reads remote Parquet through the fsspec instance of the storage layer. `_ReadThroughFilesystem` in `src/firecube/core/duckdb/bridge.py` forwards every call to that instance, holds no configuration of its own and opens a read with `cache_type="none"`. Firecube loads no httpfs, passes no credential to DuckDB and installs nothing at run time.
  - The wrapper is the one case where a filesystem object is built outside `create_filesystem(binding)`. It builds no filesystem. It wraps the instance that `create_filesystem` returned.
  - The obstore driver is refused. Remote Parquet under `obstore` raises `ConfigurationError`. The reads of DuckDB are not in the storage metrics, because DuckDB calls the fsspec instance directly.
  - Why not httpfs: httpfs needs the credentials inside DuckDB and an extension installed at run time. The measured cost of this route is open work in `plans/TODO.md`.
- **Storage type: local vs S3?** Smart default on every command that takes a product URI, `ingest` included: `apply_smart_default` (`src/firecube/cli/_uri_policy.py`) fills `--storage-type` from the URI scheme (`file://`→`local`, `s3://`→`s3`) when omitted and rejects an explicit value that contradicts the scheme (`UsageError`). The scheme map is the only source. Nothing is sniffed from paths or the environment.
- **Product name source?** The store records the product label once, and every later command reads it back (next entry). The precedence below applies only to the run that records the label: CLI `--product-name` > config `default_product_name` > plugin `PRODUCT_NAME` > hard fail. The engine consumes `default_product_name` before plugin option validation. `--product-name` is optional on `ingest`, `zarr preallocate` and `zarr slots`, and `adopt` requires it. A `zarr rechunk` target inherits the label of its source, and `--product-name` sets another label.
- **Where does the product label live?** In `.firecube/product.json`, written by `stamp_product_label` in `src/firecube/core/controlplane/product_label.py` on the first control-plane write of a store. Nothing rewrites it. A store without the file takes the label that all its run records and held claims agree on. Run records and claims that name two labels raise `ProductLabelConflictError`. Only `adopt --product-name` with one of those labels settles such a store: it stamps that label and rewrites no run, and a run that has not ended or a held claim refuses it. A writer or claim read that names another label raises `ProductLabelMismatchError`. `open_product` in `src/firecube/core/product/open.py` is the one door that reads the label. It refuses a store that records another label than the name given. By default it refuses a store that records none, with exit 2 in the CLI and a message that names `adopt`. The pure-storage readers (`advise`, `catalog intake`, `parquet`, `zarr validate`) and `archive create` open the store without the requirement, and use the normalised URI as the session label for a store with none. `archive create` takes a claim and records a maintenance run only for a product that has a control plane. A first write records the label instead of reading it. `zarr slots` refuses a name that differs from the recorded label. The exclusive maintenance claim binds the recorded label, so a second spelling of the URI cannot bypass it.
- **Where does the cube layout live?** The store is the truth after creation. At creation, the array spec of the plugin sets the layout. Afterwards, the flags of `zarr rechunk` set it. The control plane keeps no copy of the layout.
  - After a rechunk, the plugin must declare the new layout. `verify_array_spec` in `src/firecube/core/zarr/region_writer.py` compares only what the spec declares. A declared `chunks` that differs from the stored chunks raises `SchemaDriftError`, and undeclared `chunks` skip the comparison. The codec comparison runs only if the spec declares `filters`, `serializer` or `compressors`. A spec with `shards` is compared with the codecs inside the shard, by the same rules as an unsharded array. A stored chain with codecs after `sharding_indexed` is not unwrapped. The comparison reads such a chain as stored, so a declared serializer does not match it.
  - A stored sharded array refuses a spec with `shards=None`. A spec that declares `shards` for an unsharded stored array passes the check (`plans/TODO.md`, "The array-spec check accepts declared shards for a stored unsharded array").
- **Which stores may Firecube write?** No store holds v2 and v3 metadata once a Firecube command completes.
  - The data writers `ingest`, `zarr preallocate`, `zarr slots`, `zarr multires` and `zarr consolidate-time-coord` refuse a v2 store. They also refuse a store that holds both formats, and a v3 root that has a child group with v2 documents only. The refusal comes before any write and exits 2. `ingest --dry-run` makes it too.
  - One shared guard, `refuse_v2_metadata` in `src/firecube/core/zarr/metadata_documents.py`, makes the refusal. `metadata_documents.py` parses JSON itself and never imports `zarr.core`.
  - `adopt`, `release create` and `snapshot` keep working on a v2 store. `release create` refuses a store that holds both formats and exits 1. A store that holds both formats exists only during `zarr upgrade`.
- **What are the exit codes?** One table, defined by `ExitCode` in `src/firecube/cli/_exit_codes.py`. The root error boundary in `src/firecube/cli/_errors.py` maps every exception through `classify`, and a command raises instead of calling `sys.exit`. The first matching rule of `classify` wins. The root option `--debug` prints the traceback.

  | Code | Name | Meaning |
  | --- | --- | --- |
  | 0 | `OK` | The command did what it was asked. |
  | 1 | `CHECK_FAILED` | A check found a problem, or the library refused the operation. |
  | 2 | `USAGE` | The invocation or the configuration is wrong. |
  | 3 | `STRICT_WARNINGS` | A `--strict` check found warnings and no errors. Only `advise compliance --strict` uses it. |
  | 4 | `RUNTIME_ERROR` | Storage, a path or an optional dependency failed the command. |
  | 70 | `INTERNAL` | An unexpected error ended the command. It is a bug. |
  | 130 | `INTERRUPTED` | The operator interrupted or declined the command. |
  | 143 | `TERMINATED` | A SIGTERM ended the command. |

  `zarr compare --strict` is a bit-exact comparison and does not use code 3. A difference exits 1.

- **How does a run receive its execution settings?** As `ExecutionParams` (`src/firecube/ingestor/types/context.py`, public in `firecube.plugin_sdk`) on `IngestContext.execution`. It holds `write_mode`, the slot window, `slot_group`, the static-array owner fields and `dry_run`. Options and plugin configuration never carry these fields, and `configure.py` refuses them with `ConfigurationError`. `write_mode` is a required keyword of `p.ingest`, `p.zarr.preallocate` and `p.zarr.slots`, and no default applies. `EngineConfig(<field>=...)` with a moved field raises `ConfigurationError`. A read of a moved field on the `EngineConfig` of a run forwards to `ctx.execution` and emits a `DeprecationWarning`, and Firecube removes the forward in v0.2.0. The output format belongs to the plugin class.

## Risks To Avoid

These are the anti-patterns most likely to cause silent data corruption, resume failures, or hard-to-debug production incidents.

- **Inferring config from context**: the old ingest heuristics (write mode from target locality, product name from URI basename) caused silent misconfiguration. Keep `--write-mode` explicit. Record the product label once and read it back, never infer it from the URI path (`tests/architecture/test_no_cli_inference.py`). The one sanctioned default is `--storage-type` from the product URI scheme via `apply_smart_default`. Do not add a second inference path beside it.
- **Hardcoded time-dim string lookups in control-plane**: never fall back to index 0 or to the string `"timestamp"` when the time dim is unknown. Use the typed `time_dim_name` parameter threaded through from the ingestor and raise loudly when absent. A silent fallback deletes along the wrong axis.
- **Bare `except Exception: pass` in coverage builders**: silent except-swallowing hid a 1970-epoch telemetry bug. Do not swallow exceptions in `AppendCoverageBuilder.record_batch`.
- **Iterator-lazy `build_write_intents`**: do not change the hook to return an iterator or generator as a memory fix. DirectZarr requires the full intent metadata set before write for slot-range validation, `expected_time_count` auto-sizing, `allow_grow`, group presence validation, per-slot claim grouping, and `len(intents)` metrics. The correct direction for large per-slot payload is metadata-eager and payload-lazy at the intent level.
- **Sub-batching a single slot across multiple `PipelineBatch`es**: do not emit multiple batches carrying WriteIntents with a shared `ts_index`. The per-slot claim (`WriteDomain(category="zarr_region", name=f"{group}:slot={ts_index}")`) makes the second concurrent acquirer raise `ClaimConflictError` at once. `CoverageTracker` also records writes at `(group, ts_index)` granularity only, so a crash after some of the sub-batches leaves fill-value regions that look like a legitimate write.

## Accepted Deviations

These entries record audit findings that were reviewed and accepted rather than fixed.

- **Click option-group monkey-patch**: `install_option_groups_patch()` in `src/firecube/cli/_formatter.py` globally replaces `click.Command.format_options` and sets `click.Context.formatter_class`. Click has no native option-grouping hook, and a custom `Command` subclass cannot reach plugin-registered CLI groups, which are plain `click.Group` instances under `firecube.plugin_cli`. Revisit if Click gains a native option-group API.

## The public `Product` is a class of its own

- `firecube.Product` in `src/firecube/_api/product.py` is a class by composition. It holds the core handle of `firecube.open_product` in a private slot. Its only base is `object`. The public class has no `session` and no `manager`. `identity` and `label` are read-only properties.
- After the block of `firecube.open_product` ends, every family, `records`, `ingest` and `adopt` raise one `RuntimeError`. A family that the caller kept refuses on use. `identity` and `label` stay readable. The core handle makes `session` a property that raises the error of `manager` after close.
- No `cli/` module reaches `manager` or `session`, and a command that needs a manager call calls a method of a family.
- Names mirror the CLI tree. `--all-products` is the top-level function `firecube.list_products`, because a scan root names no product. `firecube.restore_archive` restores an archive and opens its own target.
- A result type is a frozen dataclass that `firecube` exports. An internal mutable type stays internal behind a public type with a new name.
- The confirmation prompts stay in the CLI. A method takes an explicit argument instead.
- A deletion method never plans twice. `delete_plan` returns a plan, and `delete(plan)` deletes exactly the records of that plan. The same holds for `delete_span_plan` and `delete_span`. A plan carries the identity and the storage endpoint of the product that made it, and another product raises `ConfigurationError`.
- A plan binds the generation of each planned record: its write timestamp, its status and its extent (`record_generation` in `src/firecube/core/controlplane/_wal_writer.py`). The deletion compares the generation of each planned active record before it writes, before it deletes storage objects and at the commit of the record removal. A difference before storage deletion raises `StalePlanError`. A difference found after storage deletion began raises `StalePlanAfterDeletionError` and lists the keys whose payload the deletion attempted to delete.
- The refusal does not cover a writer that publishes between the last check and the mutation, because the delete claims `delete_chunks` and `delete_spans` do not exclude writers. The generation is a proxy: it compares the write timestamp, the status and the extent of a record, not the identity of the write. A successor record that another writer wrote with the same three values between `delete_plan` and `delete` passes the check without a message. Binding the identity needs the writing event id of each key in the checkpoint and the projection, which changes the checkpoint format and bumps the layout version. This is a stated limit, not planned work.
- `ChunkDeletionPlan` and `SpanDeletionPlan` have no public constructor and compare by identity. A plan takes a private snapshot of what the deletion acts on at planning time, and `delete` and `delete_span` read only that snapshot. `plan.chunks` and `plan.spans` are a listing for the reader. The module keeps a weak set of the plans that the two methods returned, and a plan outside it, a copy for example, is refused with `ConfigurationError`. A plan does not survive another process or pickling.

## The export set and `firecube.errors`

- A type that a public signature names directly is exported. A type that is only a field of a result is not exported, because a user reaches it through the result. A signature that names a literal alias writes the literal out. A constructor of a family or of `ProductRecords` is not public.
- `StorageConfig` stays internal. `StorageDriverConfig.from_storage_config` and `StorageDriverConfig.from_storage_config_or_default` name it for boundary code only.
- The module `src/firecube/errors.py` is the one place from which a caller imports the Firecube-specific errors of the public surface. A name in it is the class that its defining module defines, so an `except` clause matches across modules, and every class derives from `FirecubeError`. A public call also raises documented built-ins, which the module does not hold.
- The names load on first access, as in `firecube.plugin_sdk`. Importing `firecube.errors` does not import `firecube.maintenance` or `firecube.ingestor`. `tests/sdk/test_facade_exports.py` walks the `Raises` sections of the public surface, and a name that the walk finds and `firecube.errors` lacks fails the test.

## Time-coordinate arrays: single-writer invariant

Arrays declared `engine_owned=True` are single-writer surfaces: ingest pods never write them. A time-coordinate array is one once `firecube zarr preallocate` has marked it (`firecube_preallocated` or `firecube_coord_managed`); pods then only verify it. A coordinate that carries neither marker (no preallocate ran, or a store from before the markers) is written by pods per slot, and two slot-disjoint processes sharing one of its chunks can lose a timestamp (`plans/TODO.md`, "A slot-window ingest is accepted on an unmarked time coordinate").

The engine materializes coordinate values during `firecube zarr preallocate`, in `src/firecube/core/zarr/coord_materialization.py`. Every writing path is in that module. Pods that run later verify the stored value against the incoming coordinate and raise `SchemaDriftError` on mismatch. They never overwrite.

The same invariant covers any rank-1 time-indexed plugin array declared `ZarrArraySpec(engine_owned=True)`. Preallocate inspects every source item (any axis kind, `--input-data` required), collects `ItemInfo.values[name]`, refuses missing, unknown and conflicting values, writes the array whole under a whole-extent materialization claim, and stamps `firecube_engine_owned`. Pods drop intents aimed at it and verify the stored value against the final target. Ingest into a target where it is not materialized is refused, and a pod-written array later declared engine-owned is refused.

Each time-axis declaration falls into one of three regimes.

| Regime | Stored values | Single writer | Marker stamped |
|---|---|---|---|
| Regular exact (`mode="exact"`) | Nominal grid: `epoch + slot * cadence` | `preallocate` | `firecube_preallocated` |
| Regular floor (`mode="floor"`) | Per-item observed timestamps from `inspect_item(item).coordinate` | `preallocate` (per window, via `--input-data` discovery) | `firecube_coord_managed` |
| Irregular explicit or discovered (`IrregularTimeAxis`, `values=AUTO`) | Declared or discovered coordinates | `preallocate` | `firecube_preallocated` |

The `floor` regime is an unsealed managed surface: preallocate fills only the slots it discovers in the current window. NaT holes remain for windows not yet processed, and pods verify-or-error; they never fill holes. Materialization is idempotent and window-extensible: a re-run reconciles per slot under the held global materialization claim and refuses on divergent values.

Each coordinate array carries at most one of the two mutually exclusive markers `firecube_preallocated` and `firecube_coord_managed`. Both present is a terminal error: detection raises `SchemaDriftError` before any slot read or write, and the store requires manual inspection. An array with neither marker is a pre-marker legacy cube. An interrupted preallocate can leave a created coordinate without its marker. `firecube_consolidated_at` is a separate timestamp attr stamped by `firecube zarr consolidate-time-coord`. The `ConsolidatedTimeCoord` event that accompanies it is what `ResumeGuard` reads to block further ingest on the sealed cube.

### Chunk-ownership rule for pod-written arrays

No two concurrent writers may read-modify-write one stored unit. A stored unit is the shard if the array is sharded, else the chunk. A chunk is a read-modify-write unit, so a shared unit silently loses the slot of one writer. A slot window is the range of time slots that one pod writes.

The rule is enforced on the stored layout. It is never inferred from declarations. Four components uphold it.

- Layout at creation (`src/firecube/core/zarr/guard/_layout.py`) decides the layout of every array that the spec loop, pod startup and the serial path create. It never applies a default to an existing array. An undeclared pod-written time-indexed array gets time chunk 1 and no shards, and one warning is logged when that changes the chunks of zarr. Declared layouts are used as declared. A rank-1 time-indexed array that declares shards and no chunks gets as its chunk the largest divisor of its shard that is at most `min(256, slots)`.
- Coordinate materialization creates its own coordinates with `resolve_coord_chunks`, unsharded, and does not use declared shards.
- Slot-window check: a window that covers a stored unit only partly is refused with `ConfigurationError`. A unit wholly inside the window is legal at any size. The check covers the arrays that pods write. It runs at pod startup before any write outside `.firecube/`, and per batch before the writes of that batch. It also refuses an existing store with an unsafe layout and does not change the store.
- Staged promotion check: promotion replaces whole objects, so every promoted unit must hold a value for every cell. A slot-window run that fills a stored unit only in part is refused before its batches. A run that is not a slot window merges first: `merge_stored_cells` in `src/firecube/ingestor/runtime/zarr/staged_metadata.py` runs in `ZarrWriteSession.verify_promotion`.
  - For each partly written unit, the merge reads the target object once with `read_snapshot`, decodes exactly those bytes, and writes the decoded cells into the workspace cells that the run did not write. The merged unit is promoted with a conditional put on the validator of that read, `compare_replace` if the target object existed and `create_if_absent` if it did not. A target object that changed after the read refuses the promotion.
  - The ledger, the spans and the coverage record only the slots that the run wrote. A merged cell never reaches them.
  - The refusal `written only in part` stays, with the target untouched, for a strided write into the unit, a target driver without `ConditionalWrite`, a unit above `MAX_MERGED_UNIT_BYTES` (1 GiB of decoded unit; the refusal names `--write-mode direct`), a target array that encodes its units otherwise than the workspace array, a clipped unit that the target array outgrew, and a target object that has no array document.
  - A merged unit whose result is entirely fill is stored as an object, even when the array does not keep empty chunks. The merge never deletes a unit, because a deleted workspace object would leave an older target object in place. A later direct write of fill to that unit removes the object unless `zarr_write_empty_chunks` is on. `firecube zarr rechunk` omits the object from its output, and keeps it when the unit holds a NaN with other bits than a NaN fill. `release create`, `archive create` and `archive restore` carry the object.
  - A serial run that no merge covers is refused just before promotion, after the workspace writes, with the target untouched.

Threads inside one process (`pipeline_workers`) are serialised by a per-process lock table over the read-modify-write of one (store, array, unit). The batches of a run share its schema claim. Safety across processes comes from the ownership rule, not from locks.

### Guarded writes in DirectZarr flows

- Payload writes: every DirectZarr payload write passes one chokepoint in `src/firecube/core/zarr/guard/guarded_write.py`, with two entry points: `guarded_write` for data and `guarded_publish` for an encoded whole unit.
  - Both take the unit locks, or reuse a whole-array lock that this thread already holds. `guarded_write` applies `write_empty_chunks` to the array it writes and never changes `zarr.config`.
  - Each writes, then reports the result to the write session of the run before it releases the locks.
  - `guarded_publish` replaces the object of one unit with encoded bytes, or removes it. Its footprint must be exactly the unit clipped to the array read under the lock, else it writes nothing and raises `ValueError`.
- Unit write buffer: `UnitWriteBuffer` (`src/firecube/core/zarr/guard/unit_buffer.py`) lets a writer publish a complete unit once. It is opt-in and off by default, and the stores are byte-identical with it on or off. It handles lossless codecs only (`bytes`, `zstd`, `crc32c` and `sharding_indexed` with `bytes` and `crc32c` index codecs). Completeness is the supplied volume, never an inspection of scratch content. The buffer is not thread-safe: the caller owns every cell of a published unit and guarantees that no other buffer assembles it. A publish that `guarded_publish` refuses fails the batch, with no fallback.
- Metadata: in DirectZarr flows, `zarr.json` changes only under a metadata authority (`src/firecube/core/zarr/guard/metadata_authority.py`). An authority is either a held claim (`CLAIM`, cross-process exclusion) or `PROCESS_LOCAL`, which excludes the threads of this process only. The editing operations re-read the node and write under one per-node lock. `publish_document` replaces the whole document without re-reading it, so it can erase a marker that the payload lacks. `publish_raw` and `delete_raw` replace or remove one v3 or v2 document only while the stored bytes have the expected digest, and they are the two operations that admit the v2 names. Node locks are leaves. A stored-unit lock may be held while a node lock is taken, never the reverse.
- `PROCESS_LOCAL` covers the cases where no cross-process claim stands behind the write: an unmarked time coordinate, a static marker stamp or group schema creation when no claim is held, the loser recovery mirrors of the control plane, staged workspace seeding, the metadata publication of promotion, and root and ancestor group creation in ingest (`ensure_group_ancestors`). `firecube zarr preallocate` adopts its materialization claim for root and ancestor creation when it holds one.
- Layout executors: the `zarr rechunk` and `zarr upgrade` executors write payload only through `guarded_write` or `guarded_publish`, and write and delete metadata documents only through a `MetadataAuthority`. Both run under the exclusive maintenance claim of the source, and their control-plane records go through `ChunkManager`. `rechunk_product` refuses a target or scratch location that lies inside the source, that holds the source, or that lies inside any existing product.
- Run write session: every DirectZarr run kind (serial, window, staged) builds one write session at pod startup. The session is required and fails closed: a batch or promotion step without a session raises `ConfigurationError`. `close` stops new admissions and drains in-flight writes within `drain_timeout`, then revokes both authorities (seeding, publishing). If the drain times out, `close` raises `WriteSessionStateError`, and every later `close` raises it while work is in flight. A payload committed by a batch that outlives a timed-out `close` fails at recording, and promotion is refused. The next run on the same host closes the previous session first. The standard engine joins its workers before it closes.
- Staged promotion of a DirectZarr run publishes a delta, not the workspace tree (`StorageSession.plan_promotion` and `publish_plan` in `src/firecube/core/storage/session.py`, planned by `guard/promotion_plan.py`).
  - It PUTs every changed object. Merged units go first, as conditional PUTs, one at a time in key order. A conditional put that the target refuses stops the publication, and no `zarr.json` is published. A driver without `ConditionalWrite` refuses a plan with a conditional put before any operation. It publishes the other data objects, then the `zarr.json` documents last, and only when every data operation succeeded.
  - It DELETEs the target object of a unit that the run wrote entirely as fill, only when the array handle does not keep empty chunks and the ledger proves the unit written. It never deletes a time-coordinate, static or engine-owned unit, and it never plans a merged unit as a DELETE or as UNCHANGED. A delete removes one literal object key.
  - It publishes no data object of a managed time coordinate and compares none: seeding copies the coordinate's chunks into the workspace as a snapshot, and `zarr preallocate` may have filled the target since. The plan lists each such object UNCHANGED with reason `engine-managed`. The rule covers only the configured time coordinate (`time_dim_name`), and only when its marker says preallocated or coordinate-managed. An unmarked (legacy) time coordinate is written per slot in the workspace, and its staged PUT is how the run's timestamps reach the target. An invalid marker state refuses the promotion with the target untouched.
  - `_promote` in `src/firecube/core/storage/completion.py` refuses an unclaimed PUT that is a data object of an array in the ledger (`unclaimed_data_objects`), with `ConfigurationError` and the target untouched.
  - A target array never shrinks. A unit that the workspace array ends inside is proved written only up to that extent, and if the target is longer on an axis where that unit is clipped, the promotion is refused with the target untouched, because the put would erase target cells that the run never wrote.
  - Attributes that the target array already has win over the workspace copy.
- GenericZarr is outside the guarded write layer. Its payload writes go through the `to_zarr` of xarray, its `zarr.json` writes are outside the metadata authority, it seeds staged metadata itself, it promotes a staged run with `upload_tree`, and it keeps its ordered write gate.

Not guaranteed:

- Write-once of a static array across processes.
- A target that grows into a clipped unit after the promotion check and before the put is not detected. Closing that window needs a cross-process claim.
- On a local target, the guard of a conditional put excludes only writers that take it. A plain write that lands after the compare and before the replace (`compare_replace` in `src/firecube/core/filesystem/conditional.py`) is lost.
- A conflict on a later merged unit leaves the earlier merged units published. The run is recorded failed and covers none of its slots. A staged resume then completes the run.
- Group `zarr.json` documents are published from the workspace as they are. A root attribute written to the final target after the last seed is overwritten by promotion.
- Staged metadata seeding writes the workspace through a local path. A non-local workspace is unsupported.
- A plugin that sends both static and region intents to one array breaks the plugin contract. Nothing enforces it.
- Root creation on the `PROCESS_LOCAL` creation paths is safe only when one process initialises the target. On backends whose conditional create is exists-then-put (fsspec), two processes that create the root at once can lose attributes.

## Related Files

- [CONTROL_PLANE.md](CONTROL_PLANE.md) — the rules of the `.firecube/` control plane and its standard
- [DONE.md](DONE.md) — append-only decision log; read this when you need the rationale behind an existing rule
- [TODO.md](TODO.md) — open work items
- [IDEAS.md](IDEAS.md) — speculative work not yet committed
- [TEST.md](TEST.md) — test discipline, skip policy, CI invocation
- [TESTING_STANDARDS.md](TESTING_STANDARDS.md) — behavior-first testing standards
- [STYLE.md](STYLE.md) — Python style guide and GoF pattern guidance
- [RELEASE.md](RELEASE.md) — package versioning and release rules
- `AGENTS.md` — quick-start commands, the required CLI flags and the repository-wide traps
