# Release

This file is the canonical rulebook for Firecube package versioning and release
checks. Release preparation lives in `.prompts/make-release.md`; local tagging
is guarded by `make release VERSION=<version>`.

## Version Scheme

Firecube package versions use PEP 440-compatible SemVer. Valid examples include
`0.1.1`, `1.0.0`, and `1.2.0rc1`.

`pyproject.toml` `[project].version` is the package-version source of truth.
Runtime code, docs examples, package metadata, and release artifacts must derive
from or agree with that value. `tests/unit/test_version_consistency.py` checks
that `firecube.__version__`, `firecube.ingestor.__version__`, the installed
package metadata and the CLI version output agree with it.

## Contract Versions

Contract/schema versions are separate namespaces from the Firecube package
version. They only change when that specific persisted format or machine-readable
output contract changes.

The versions of the persisted control-plane formats are in
`docs/reference/control-plane-spec.md`, which
`tests/sdk/test_control_plane_spec_consistency.py` checks against the code. The
other versioned outputs keep their number in the code: `PLAN_SCHEMA_VERSION`
in `src/firecube/cli/zarr/_slots.py` for the slot-plan output and
`ARCHIVE_VERSION` in `src/firecube/core/archive/tensogram/schema.py` for the
Tensogram archive layout, `IngestManifest.schema_version` in
`src/firecube/ingestor/types/manifest.py` for the ingest result manifest, and
`serialize_controlplane` in
`src/firecube/core/archive/tensogram/controlplane_codec.py` for the Tensogram
control-plane payload. This file states no contract version number.

## Git Tags

Release tags use a leading `v`, for example `v0.1.1`.

Package metadata never includes the `v` prefix. The publish workflow
(`.github/workflows/publish.yml`) fails unless the release tag equals `v` plus
the package version.

The GitHub project should protect `v*` tags so only maintainers can create
release tags.

Release tags should be created from a clean, up-to-date `main` checkout after
the release commit has been reviewed and merged:

```bash
git switch main
git pull --ff-only origin main
make release VERSION=0.1.1
```

The Makefile checks that `VERSION` matches `pyproject.toml`, the working tree is
clean, the current branch is `main`, local `main` matches `origin/main`, and the
release tag exists neither locally nor on the remote. `make release` then
creates the annotated tag and pushes it.

## Pre-1.0 SemVer

While Firecube is in `0.y.z`, the SemVer pre-1.0 rule applies:

- MINOR bumps (`0.y`) may include breaking public-surface changes.
- PATCH bumps (`0.y.z`) must remain backward compatible.

Even before `1.0.0`, release notes should make user, plugin-author, and
operator consequences explicit.

## Public Surface

The SemVer compatibility surface includes:

- CLI commands, flags, exit behavior, and machine-readable output shapes.
- Plugin contract types and attributes, including `BaseIngestor`,
  `PipelineResult`, `OutputPaths`, `ResultMetrics`, `PRODUCT_NAME`, and
  `firecube_core_min_version`.
- Public Python imports from `firecube`, `firecube.plugin_sdk` and
  `firecube.errors`, and from the optional `firecube.ingestor.extensions`. The
  modules `firecube.ingestor.api` and `firecube.core.api` are deprecated, warn,
  and are removed in v0.2.0 (`plans/TODO.md`, "Remove firecube.ingestor.api and firecube.core.api").
- `firecube.__version__` and `firecube.ingestor.__version__`.
- Config keys consumed by the CLI, runtime, and plugins.
- Manifest and control-plane schemas, which also carry their own schema versions.
- Documented telemetry fields.

Internal modules remain internal unless exported through those public surfaces.

## Tool Versions

Tool versions are not Firecube product versions.

- Python compatibility is controlled by `requires-python` in `pyproject.toml`
  and the Python version of the CI workflows.
- uv, Ruff, pytest, MkDocs, and related tools are controlled by dependency
  constraints and `uv.lock`.

## Release Checks

At minimum, a release must verify:

- `uv sync --locked --extra test --group docs`
- `uv run ruff check .`
- `uv run ruff format --check .`
- `uv run pyright`
- `uv run pytest --strict-deps -q --tb=short -W error::DeprecationWarning`
- `uv run pytest --strict-deps -m "not slow and not s3 and not race" --cov=firecube --cov-report=term-missing --cov-report=xml -q`
- `uv run pytest tests/unit/test_version_consistency.py -q`
- `uv run mkdocs build --strict --site-dir /tmp/firecube-mkdocs-check`
- `uv build`
- `uv run --with twine twine check dist/*`

The lane commands are stated in `plans/TEST.md`. The coverage command uses the
`-m` filter of the quality gate in `.github/workflows/publish.yml`; unlike the CI
`test` job, that filter also selects the `docs_static` and `snapshot` tests.

Before tagging, scan for stale hardcoded package-version references and audit
schema/contract version constants. Contract versions must change only when their
own persisted format or machine-readable output contract changes.

## Changelog

Maintain `CHANGELOG.md` in the Keep a Changelog format that
`.prompts/docs-policy.md`, section 8, states: its headings, their order, and
what an entry may not hold.

Each release entry is placed below `[Unreleased]` with a dated header, for
example `## [0.1.1] - 2026-06-10`. Draft it from
`git log <previous-tag>..HEAD --oneline`.

The check results (pytest test counts, coverage percentage, docs build result,
and package build result when available) belong in the release report and the
release notes, not in `CHANGELOG.md`. Do not invent missing results.

## Publishing

No workflow creates the GitHub Release. Create it from the matching
`CHANGELOG.md` entry after the tag is pushed. Publishing the release starts
`.github/workflows/publish.yml`, which runs the quality gate, checks the tag
against the package version, builds the distributions, runs `twine check` and
publishes to PyPI. It also starts `.github/workflows/docs-deploy.yml`.

## Tag Signing

Signed release tags are encouraged. `make tag` creates an annotated tag that is
not signed, and CI does not require signed tags.
