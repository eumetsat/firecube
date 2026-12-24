# Firecube (AGENTS.md)

Firecube is a plugin-driven batch ingestion engine for building and maintaining operational analysis-ready data cubes. Plugins own product interpretation. The engine owns writing (Zarr, Parquet) and the product-local `.firecube/` control plane (claims, runs, spans, index, snapshots, releases). The engine also owns the maintenance commands (archive, snapshot, release) that work on a finished cube.

## Quick start

- Install: `uv sync --extra test` (add `--group docs` to build the docs)
- Run CLI: `uv run firecube --help`
- Tests: `uv run pytest`
- Lint: `uv run ruff check .`
- Format check: `uv run ruff format --check .`
- Type check: `uv run pyright`

Before running the test suite, install the CLI integration test fixture plugin:

```bash
uv pip install -e tests/fixtures/firecube_test_plugins
```

This is required for `tests/integration/test_ingest_command_typed.py` and related CLI tests.

## Maintaining this file

This file is onboarding and a task-to-document router. It holds the commands that test work, the non-obvious repository-wide invariants and traps, and "when working on X, read Y" lines.

- Budget: 200 lines and 12 KiB. No bullet exceeds 60 words. No line references of the form `path:NNN`. Name paths and symbols only. `tests/architecture/test_agents_md_budget.py` enforces the budget.
- Do not append a per-feature design note, a limitation list, an incident or a test-gate description here after you finish work.
- A feature changes its canonical docs, its docstrings, `plans/DONE.md`, `plans/TODO.md` and its tests.
- Add at most one routing line, and only when an agent could not find the destination by reading the repository.
- A change to this file is a reviewed policy change. The pull request must answer three questions.
  1. Which repeated failure or durable repository-wide rule does the change prevent?
  2. Why is a test, a linter or a canonical document not the right place?
  3. What does the change add, and what does it remove?
- The maintainer approves each such change.

## Test Discipline

Test skip policy, CI invocation, and pytest markers. → See [plans/TEST.md](plans/TEST.md)
Behavior-first testing standards and static-test limits. → See [plans/TESTING_STANDARDS.md](plans/TESTING_STANDARDS.md)

## Documentation prompts

Before editing documentation, read [.prompts/docs-policy.md](.prompts/docs-policy.md).

Choose one page prompt before you write a page: `write-user-doc`, `write-plugin-doc`, `write-operator-doc` or `write-internal-doc`. The gate `tests/sdk/test_reference_pages_stay_generated.py` keeps reference pages generated.

Other repeated workflows have a prompt file in `.prompts/`. Prefer it over a new checklist.

## CLI requirements (explicit, no inference)

- `-t/--target <uri>` is the product URI of every command that takes a product. `zarr compare` takes two positional store URIs instead.
- `--write-mode [staged|direct]` is required on `ingest`, `zarr preallocate` and `zarr slots`, and no other command takes it. It is never inferred from local or remote storage.
- The product label, the exit codes, the storage defaults and `ExecutionParams`: `plans/DESIGN.md`, Decided Questions.

## Architectural invariants

Core design rules and the observability rules → [plans/DESIGN.md](plans/DESIGN.md). Control-plane rules and the standard for a change to them → [plans/CONTROL_PLANE.md](plans/CONTROL_PLANE.md)

## Where things live

- Public surface for plugins: `firecube.plugin_sdk` (`src/firecube/plugin_sdk.py`). Do not use deep imports. `firecube.ingestor.api` and `firecube.core.api` are deprecated until v0.2.0 and warn.
- One driver everywhere: all I/O goes through `create_filesystem(binding)`. Do not call `fsspec.filesystem(...)` in write-domain code. Rules: `plans/DESIGN.md`.
- Fill helpers: `src/firecube/core/zarr/_fill.py`. Compare an array with its fill value only through these helpers. `tests/architecture/test_no_naked_fill_value_comparison.py` enforces it.
- Guarded layer: DirectZarr payload writes go through `guarded_write` or `guarded_publish`. `zarr.json` changes only under a `MetadataAuthority`. Rules: `plans/DESIGN.md`, Guarded writes in DirectZarr flows.
- Control plane: `ChunkManager` is internal. The public door is `Product.records` of `firecube.Product`.
- Python door: a CLI command calls a method of `firecube.Product` (`src/firecube/_api/`). Gate: `tests/architecture/test_cli_boundary.py`. A new violation is not given a row. Flag, config-file and environment precedence is in `src/firecube/cli/_resolve.py`.
- Claims: mixed writer versions are not compatible, and `.firecube-claims.lock` is never removed. Rules: `plans/CONTROL_PLANE.md`, Claims.

## Gotchas / debugging

- If ingestion "hangs" at 0% with parallel execution, set `--option pipeline_workers=1` to isolate locking/IO contention (DuckDB, HDF5).

## Style guide

Pythonic principles, GoF patterns, and named anti-patterns. → See [plans/STYLE.md](plans/STYLE.md)

## Where to read more

- [plans/TODO.md](plans/TODO.md) — active open work
- [plans/IDEAS.md](plans/IDEAS.md) — speculative ideas with status tags
- [plans/DONE.md](plans/DONE.md) — completed decisions with dates and evidence
- [plans/RELEASE.md](plans/RELEASE.md) — package versioning and release rules
