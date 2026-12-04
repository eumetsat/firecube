# Firecube Contributors

Audience: Firecube contributors and maintainers.

This page is for changes to Firecube internals: the engine, core libraries, CLI,
storage drivers, ChunkManager, observability, tests, or documentation.

Plugin authors do not need this page for normal plugin work. Start with
[Plugin Development](../guides/plugins/index.md) instead.

## Keep The Layers Intact

Firecube depends on a strict import boundary:

- `firecube.core` owns domain objects, storage, filesystem access,
  configuration, ChunkManager, and observability primitives.
- `firecube.ingestor` owns the ingestion SDK, plugin base classes, runtime
  engine, batching, registry, and template implementations.
- plugins import public SDK symbols from `firecube.plugin_sdk`.

Core must not import ingestor code. Ingestor code must not import installed
plugin packages except through dynamic plugin discovery. External plugins must
not deep-import runtime internals.

## Preserve Public Surfaces

Public plugin code relies on the SDK module `firecube.plugin_sdk`. The
deprecated modules are listed in [Plugin SDK](../reference/plugin-sdk.md#deprecated-modules).

If a change moves or renames a public symbol, update the API reference and keep a
compatibility path for the documented deprecation window.

Do not document private module paths in user or plugin-author pages. Contributor
notes may reference internals when the reference is needed to make or verify a
code change.

## Runtime Areas

When changing the engine, identify the runtime area first:

- runtime orchestration: `BaseIngestor`, run setup, teardown, and result
  registration;
- batching and pipeline execution: source batches, workers, result aggregation,
  and finalization;
- write strategies: append Zarr, direct Zarr, and Parquet;
- archive formats: Zip and Tensogram, which are archive formats only;
- storage and filesystem drivers: local/S3 behavior, fsspec, obstore, and URI
  handling;
- ChunkManager: run records, the ledger and its checkpoint, spans, claims, recovery, and cleanup
- observability: structured logs, OpenTelemetry traces, Pushgateway metrics, and
  plugin telemetry boundaries;
- CLI: command groups, required flags, safety gates, and output formatting.

Keep changes scoped to the layer and runtime area that owns the behavior.

## Thread Safety And Parallel Work

Parallel work must not share mutable state unless the owner makes that state
explicitly safe.

Check these boundaries when changing worker code:

- plugin contexts are read-only from plugin hooks;
- batch workers must not mutate shared plugin state without synchronization;
- append-Zarr writes to one group remain serialized;
- direct-Zarr slot workers require disjoint, chunk-aligned ranges;
- Parquet workers must write distinct output file paths;
- ChunkManager claims must be cleared only through supported operations.

For user-facing parallel models, see [How Parallel Writes Stay Safe](../concepts/parallel-writes/index.md).

## Observability Boundary

Firecube centralizes logging, tracing, and metrics. Engine code may use the
observability helpers. Plugin code gets telemetry through `ctx.telemetry`.

Do not add raw OpenTelemetry or Prometheus usage to plugin-facing code paths.
When adding new engine metrics, update the canonical metric schema and generated
reference output together.

## Control-Plane Changes

The ledger in `.firecube/ledger/` decides the state of every run. The checkpoint in `.firecube/checkpoint/` is derived from the ledger. The code is in `src/firecube/core/controlplane/`. `_ledger.py` holds the ledger and the attempt markers. `_checkpoint.py` holds the checkpoint. `_upgrade.py` holds the upgrade of an older layout. The layout of the files is in the [Control-Plane Specification](../reference/control-plane-spec.md).

`ChunkManager` is the internal facade of that package. Code outside the package reads records through `product.records` of the `firecube.Product` that `firecube.open_product` yields. Do not export `ChunkManager` from `firecube`.

The storage requests of a command must not grow with the number of prior runs. The gate `tests/architecture/test_command_cost_rows.py` enforces this rule. It has one row for each CLI command. The row names one of five classes:

- `COST_TESTED`: a named test shows that the cost does not change with the history size.
- `PERMANENT`: the command reads the whole history or the whole payload by its job.
- `DEFERRED_V020`: the command reads the whole history through a full scan until v0.2.0.
- `NO_HISTORY_READ`: a call graph shows no path from the command to a whole-history read.
- `NO_HISTORY_OBSERVED`: a run on a small cube calls no whole-history read. The run observes this and does not prove it.

A new command with no row fails the gate. The gate also lists the callers of the whole-history reads. A new caller fails the gate. Choose the class of a new command from what the command reads.

## Run The Checks

Install the test and documentation dependencies, and the fixture plugins that pytest needs at startup:

```bash
uv sync --extra test --group docs
uv pip install -e tests/fixtures/firecube_test_plugins
```

The flag `--strict-deps` fails the collection when an optional test package is missing.
Do not hide a missing optional Python package behind a skip. Install the test extras.

During development, run the fast lane first:

```bash
uv run pytest --strict-deps -m "not slow and not s3 and not docs_static and not snapshot and not race" -q --tb=short
```

Before you mark an internal change done, run the checks that match the change:

```bash
uv run ruff check .
uv run --group docs mkdocs build --strict
uv run pytest --strict-deps -q --tb=short
```

Use a pytest skip only for a real limit of the environment, such as the platform, the hardware or an unavailable external service. Give every skip a reason.

If a change adds or renames a public symbol, run the two tests that guard the API reference:

```bash
uv run pytest tests/sdk/test_api_docs_coverage.py tests/sdk/test_reference_pages_stay_generated.py -q
```

`tests/sdk/test_api_docs_coverage.py` requires that the API reference renders every export of a public facade, or that an allowlist entry gives a reason for the gap. `tests/sdk/test_reference_pages_stay_generated.py` rejects Python code fences on the pages under `docs/reference/`.

For CLI changes, run `uv run pytest tests/cli/test_help_conformance.py`. For storage, observability, ChunkManager or parallel execution changes, run the matching unit and integration tests.

## Next Steps

- **[Plugin Templates](../reference/templates.md)** — standard plugin authoring surface
- **[Hooks & Lifecycle](../reference/hooks.md)** — custom pipeline types
- **[ChunkManager Records](../concepts/control-plane.md)** — product state, runs, spans, claims, and the checkpoint
- **[Plugin Development](../guides/plugins/index.md)** — external plugin guides
