# Testing Standards

Contributor guidance for writing, reviewing, pruning, and running
Firecube tests. This document defines what good tests are. `plans/TEST.md`
defines command policy, skip policy, markers, lanes, and CI invocation.

## Audience

This is an internal contributor standard for humans and agentic workloads that
change Firecube source, tests, plans, or docs. It is not a user guide.

## Core Rule

Tests must prove behavior that matters to Firecube's contracts. A test is worth
keeping only if it would fail when a real regression breaks one of these things:

- data correctness or persisted output layout
- resume, idempotency, deletion, or cleanup safety
- storage-driver routing and write-domain boundaries
- public CLI, SDK, config, or persisted-format contract
- operator visibility through metrics, logs, traces, or control-plane records

Tests that mainly pin formatting, implementation shape, or old incident history
must be rare, clearly marked, and kept out of the default bug-catching loop
unless they protect a current public contract.

## Required Test Shape

Every new or changed non-trivial behavior needs tests in the smallest useful
combination of these categories.

| Category | Required When | What It Must Prove |
|---|---|---|
| Contract | Public CLI, SDK, config, persisted schema, or plugin contract changes | Accepted inputs, rejected inputs, stable output shape, clear error behavior |
| Boundary | Code handles ranges, URI schemes, dimensions, chunks, empty data, optional fields, or time spans | Zero/empty, one, max, just past max, invalid, and mixed valid/invalid cases |
| Failure mode | Any dependency, filesystem, storage, parser, validator, or writer can fail | The failure is loud, typed when possible, and does not commit partial state |
| State transition | WAL, claims, resume, deletion, staging, or lifecycle state changes | Each transition is explicit; invalid transitions are refused |
| Integration | Behavior crosses engine, storage, CLI, plugin fixture, or Zarr/Tensogram boundaries | At least one realistic end-to-end path with real filesystem/Zarr objects |
| Concurrency | Claims, WAL, workspace materialization, tracing context, or parallel slots are involved | Race-prone paths preserve isolation and deterministic ownership |

Do not use line coverage as proof. Coverage is only a discovery tool for finding
untested behavior.

## Forbidden Test Patterns

Reject these patterns in review:

- **Mirror tests**: recomputing expected values with the same logic as the code
  under test.
- **Happy-path-only tests**: testing a successful run without the adjacent
  invalid, empty, conflicting, or partial state.
- **Mock-first tests**: mocking internal collaborators so heavily that the test
  verifies the mock choreography instead of Firecube behavior.
- **Assertion-light tests**: only checking `exit_code == 0`, `is not None`,
  "does not raise", or "method was called" when a meaningful output, file,
  WAL record, metric, or error can be asserted.
- **Snapshot sprawl**: adding full-output snapshots for broad surfaces like
  help text or docs when a semantic assertion would catch the real contract.
- **Static archaeology**: scanning for historical strings, phase names, or old
  private paths unless the test protects an active architecture invariant.
- **Dead fixture tests**: tests tied to removed plugins, product names, or sample
  paths that no longer represent a current contract. Generic tests use neutral
  sample product and plugin names, unless the test is about an external plugin.
- **Bare assertion loops**: a `for` loop of asserts inside one test without
  `subtests` (or equivalent per-row reporting) stops at the first failure and
  hides which row failed.
- **Permanent xfail drift**: adding `xfail` for a known bug without an accepted
  TODO item, owner, and removal condition.

## Static And Architecture Tests

Static tests are allowed only for repository invariants where runtime coverage
is weak or too expensive:

- forbidden write-domain `fsspec` bypasses
- direct OpenTelemetry, Prometheus, or logging-handler imports outside approved
  boundaries
- plugin deep imports into runtime internals
- removed CLI/config aliases reappearing
- public API exports disappearing or coming back unintentionally
- unsafe code patterns that previously caused silent corruption

Static tests must name the invariant they protect and prefer AST or structured
inspection over fragile substring matching. They must not multiply across every
file or command when one focused invariant test is enough.

## CLI, Docs, And Snapshot Tests

CLI and docs tests are contract tests only when they protect behavior a user,
operator, or plugin author depends on.

Prefer:

- command exits and error classes for required/invalid arguments
- JSON or machine-readable output shape checks
- semantic help assertions for required flags and safety warnings
- a small command-contract matrix driven by one source of truth
  (`tests/cli/_command_contracts.py`)
- docs example checks for removed commands and missing required flags

Avoid:

- full golden snapshots for every command in the default test lane
- checking the same help text through multiple test files
- asserting internal words are absent from every command when only user-facing
  commands need that rule
- treating prose wrapping changes as product regressions

Golden snapshots may exist, but they belong in a docs/CLI contract lane and must
be regenerated deliberately. A one-line prose diff should not block unrelated
runtime bugfixes in the default loop.

## Mocks, Fakes, And Fixtures

Use real objects wherever practical:

- real local temporary directories for storage behavior
- real Zarr stores for writer, resume, deletion, and metadata behavior
- fixture plugins for public plugin contract and CLI routing
- moto or an explicit S3 test environment for S3 behavior

Mocks are acceptable at external boundaries or to force rare failures:

- subprocesses and external CLIs
- network services
- clock/time when deterministic timestamps matter
- low-level filesystem failures that are hard to trigger otherwise

When using a fake, assert on Firecube-visible effects, not only fake method calls.
Examples: output arrays, WAL events, claim files, deletion result fields, metrics,
or user-facing errors.

A behavior that is not tested yet goes into `plans/TEST_GAPS.md`. A stale test
or a placeholder does not stand in for it.

## Dependency And Skip Rules

The skip policy in `plans/TEST.md` is binding. In short:

- missing Python packages from the test extra must fail under `--strict-deps`
- external binaries may skip with a precise reason
- platform, hardware, and unavailable external services may skip
- parametrized tests may prune non-applicable matrix cells, but those skips must
  not hide missing coverage

If a package is listed in `[project.optional-dependencies].test`, add it to the
strict dependency guard or import it normally. Do not use `pytest.importorskip`
for test-extra packages.

## Test Markers And Lanes

Markers are for selecting lanes, not for hiding tests. The registered markers
are in `pyproject.toml`; new markers must be added there before use. The lanes
and their commands are in `plans/TEST.md` ("Lanes"); `README.md`,
`CONTRIBUTING.md`, the PR template, `.prompts/`, `plans/RELEASE.md` and the CI
workflows repeat those commands and follow `plans/TEST.md` when one changes.

Do not add a new lane marker unless the marker is registered, documented, and
assigned a clear command in `plans/TEST.md`.

## Before You Add Or Edit A Test

1. Read `AGENTS.md`, `plans/TEST.md`, and this file.
2. Name the behavior and risk category the test protects.
3. Prefer a behavior test over a static scan or snapshot.
4. Check whether an existing test already protects the behavior.
5. Add or update markers so the test lands in the intended lane.
6. Run the smallest relevant test first, then the lane command required by the
   touched surface.

Do not add broad snapshot, static grep, or xfail tests to make progress look
measurable. Test count is not a quality metric.

## Table-Driven Merges

Fold tests into one `subtests` table only when they share one body and differ
only in data, and only when the table plus body is smaller than the tests it
replaces. Row id is the exact old test function name, and each row builds fresh
state (no fixture, tmp path, or mutable object shared between rows). Delete a
mirror or duplicate only when a surviving test guards the same failure mode,
proved with a mutant. Tests with distinct bodies stay separate tests, and
parametrizations that are already compact stay as they are. Case count is an
outcome, not a target. Record each merge (old test name to row id) in the
change that makes it, so a reviewer can find where a deleted test went.

## Review Checklist

Before accepting new or changed tests:

- [ ] The test name describes the behavior and expected outcome.
- [ ] Expected values are independent and concrete.
- [ ] The test would fail for a realistic regression.
- [ ] Failure modes and boundaries are covered when the behavior is risky.
- [ ] Mocks are limited to external boundaries or forced rare failures.
- [ ] The test asserts Firecube-visible effects.
- [ ] Static checks are justified by a current invariant.
- [ ] Snapshot coverage is narrow and assigned to the correct lane.
- [ ] Skips comply with `plans/TEST.md`. Each xfail names an accepted TODO item and a removal condition.
- [ ] The test does not depend on stale plugin names, sample paths, or removed
  command surfaces.
