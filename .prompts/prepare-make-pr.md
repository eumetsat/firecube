---
description: Run Firecube preflight checks and prepare a pull request
---

# Prepare And Create Review Request

Final preparation workflow before opening a pull request.

## Arguments

`$ARGUMENTS` — optional branch name, title, or related issue.

## Preflight Checks

Run the relevant checks. If any required step fails, stop and report the failure.

### 1. Worktree Review

```bash
git status --short
git diff --stat
git diff --check
```

Confirm unrelated user changes are not staged or modified by this work.

### 2. Dependencies And Fixtures

Run `uv sync` before `uv pip install`. `uv sync` removes every package that it
was not asked for, including the fixture plugin and the test extra.

```bash
uv sync --extra test --group docs
uv pip install -e tests/fixtures/firecube_test_plugins
```

### 3. Lint

```bash
uv run ruff check .
uv run ruff format --check .
```

### 4. Type Check

```bash
uv run pyright
```

### 5. Tests

Run focused tests for the change first:

```bash
uv run pytest <focused tests>
```

For broad runtime, storage, or plugin-contract changes:

```bash
uv run pytest --strict-deps -q --tb=short
uv run pytest --strict-deps -q --tb=short -W error::DeprecationWarning
```

### 6. Documentation

If docs changed:

```bash
uv run mkdocs build --strict --site-dir /tmp/firecube-mkdocs-check
```

Apply `.prompts/docs-policy.md` to public docs before opening review.

## Review Request Preparation

If all required checks pass:

1. Review files to include.
2. Do not stage build artifacts, `.venv/`, `site/`, local data outputs, credentials, logs, local workspace directories, or generated products.
3. Stage only source, tests, docs, config, and prompt files related to the change.
4. Use a clear conventional-commit-style message if committing, and sign off the commit with `git commit -s`.
5. Do not push or open a remote review request without explicit user approval.

## Review Body

Use the structure of `.github/PULL_REQUEST_TEMPLATE.md`: What changed, Why,
Affected behavior, Type of change, Checks run, Follow-up work and Contributor
certification. Under Checks run, list what was run:

```markdown
## Checks run
- `uv run ruff check .`
- `uv run ruff format --check .`
- `uv run pyright`
- `uv run pytest ...`
- `uv run pytest --strict-deps -q --tb=short -W error::DeprecationWarning`
- `uv run mkdocs build --strict --site-dir /tmp/firecube-mkdocs-check`
```

Report the final branch state and verification results.
