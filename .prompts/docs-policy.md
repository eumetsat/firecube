---
description: Apply Firecube's documentation audience and public/private boundary rules
agent: build
---

# Documentation Policy

Use this prompt before creating, reviewing, or substantially rewriting Firecube
documentation.

## Goal

Keep published Firecube documentation useful for users and keep implementation
history out of the default reading path.

## Arguments

`$ARGUMENTS` — optional doc paths to review or rewrite. If omitted, apply this
policy to the current documentation task.

## 1. Identify The Audience

Choose one primary audience for each content page before writing:

- **User**: installs Firecube, installs plugins, runs ingestion, checks outputs.
- **Plugin author**: implements a plugin against the public SDK.
- **Operator**: runs Firecube in production, CI, Argo, KFP, cron, or S3-backed environments.
- **Contributor**: changes Firecube internals, tests, migrations, or architecture.

If a content page serves more than one audience, split it or move the
lower-level detail behind a short "Learn more" link. A landing page may route
multiple audiences when it separates their destinations clearly.

## 2. Public Docs Standard

Match the content to the reader's need:

- Tutorials provide a controlled learning experience with concrete actions and
  expected results.
- How-to guides help a competent reader accomplish one real-world goal or solve
  one problem.
- Reference provides neutral, precise, complete lookup facts for a declared
  public surface.
- Explanation develops understanding through context, connections, reasons,
  implications, and tradeoffs.

Commands, expected output, verification, and recovery belong primarily in
tutorials and how-to guides. Do not add them to reference or explanation merely
to make a page seem practical.

## 3. Internal Detail Boundary

Do not put these in public task pages unless they are required for a user action:

- phase history, audit findings, reviewer names, commit labels, or evidence logs
- line numbers, private module paths, or source-file archaeology
- internal service names such as `SpanRecorder`, `PipelineExecutor`, `ManifestRepository`, or private facades (`RuntimeIngestContext` is exported from `firecube.ingestor.api` and documented in the API reference, so it is not on this list)
- internal design invariants, implementation rationale, decision history,
  tradeoff matrices, or implementation debates
- `plans/` or other project-management references

Use these homes instead:

- `docs/quickstart/`: first-run user path
- `docs/tutorials/`: guided examples with concrete inputs and outputs
- `docs/guides/`: task-oriented plugin-author and operator guides
- `docs/reference/`: complete factual surfaces such as CLI, config, and API
- `docs/concepts/`: user-facing context, reasons, implications, tradeoffs, and
  mental models
- `plans/`: implementation history, audits, internal design rationale, and evidence

## 4. Page Types

For a content page, classify the dominant need with two questions: does it
inform action or cognition, and does it serve skill acquisition/study or skill
application/work?

- **Tutorial**: action plus acquisition; a controlled lesson through doing.
- **How-to**: action plus application; a practical goal or problem.
- **Reference**: cognition plus application; authoritative lookup facts.
- **Explanation**: cognition plus acquisition; bounded understanding and
  reflection.
- **Internal note**: records architecture, design rationale, or maintenance policy.

Landing/overview pages introduce and route to content; compatibility pages route
old URLs. They are page roles, not additional documentation types.

Do not infer type from a directory or title. Secondary material may support a
content page's dominant need, but it must not interrupt or change that need.
Move interrupting sections to their canonical owner and link them.

## 5. Writing Rules

- Start with the reader's question and dominant need.
- Open every content page with its reader and the task it serves, in one sentence,
  before any other material. Landing, compatibility and generated reference pages
  are exempt.
- Write "metadata revision" or "Zarr metadata revision" for a recorded change to
  the metadata documents of a cube. Never write the bare word "revision" for that
  meaning. A code name, such as the `revision` field of a claim record, keeps its
  spelling.
- Explain the user consequence before the architecture.
- Use public CLI flags and public SDK imports only. Public SDK imports come from
  `firecube.plugin_sdk` and top-level `firecube`. `firecube.ingestor.api` and
  `firecube.core.api` are deprecated until v0.2.0. An explicitly internal page is
  the exception.
- Default terminal examples to an activated virtual environment: show
  `source .venv/bin/activate` in setup, then use `firecube` and `python` directly.
  Installation may mention `uv run firecube` as an alternative to activation.
  Jupyter cells use the running kernel's environment.
- Link to internals only after the user-facing path is complete.
- Keep section names consistent across related public pages. When a recurring
  section has an established heading, reuse it instead of inventing synonyms.
- For tutorials, use one concrete path, show results early and often, and omit
  alternatives and extended explanation.
- For how-to guides, name the user outcome, assume competence, keep the flow
  action-oriented, and include only reference or explanation needed for the
  task.
- For reference, describe neutrally and mirror the public machinery.
- For explanation, connect and contextualize ideas without adding a procedure
  or exhaustive contract table.

## 6. API Reference And Docstrings

The API reference under `docs/reference/` renders public docstrings through
mkdocstrings. The docstring is the reference text, so reference quality is a
source-code concern. Docstring conventions live in `plans/STYLE.md`.

- **Enrich the docstring; do not relocate the entry.** When a rendered entry
  reads as empty, the fix is the docstring, not a different page. Moving a
  thin entry hides it from the surface it belongs to and leaves the gap.
- **One canonical `:::` directive per symbol.** Two directives for the same
  symbol fail `mkdocs build --strict` with an ambiguous-anchor error. A second
  page covers the symbol with prose and a link, never a second render.
- **Directives target public facades only** (`firecube.plugin_sdk`,
  `firecube.ingestor.extensions`, `firecube`). The modules
  `firecube.ingestor.api` and `firecube.core.api` are deprecated until v0.2.0.
  Internal module paths must not appear in the reference.
- **Every facade export is documented or allowlisted.** Exports with no
  directive need an entry in the docs-coverage test allowlist stating why.
  Both rules are enforced by `tests/sdk/test_api_docs_coverage.py`.
- **Example placement follows the page type.** A short snippet showing what a
  hook receives or must return is a lookup fact: put it in the docstring as an
  `Examples:` section, where it also reaches editors and `help()`. A
  multi-step workflow with commands, expected output, or verification is a
  how-to: put it in a guide and link to it.
- **No static API prose on reference pages.** A reference page is `:::`
  directives, short connective glue, and links. Hand-written sections that
  restate a public symbol's behavior, constraints, or examples duplicate the
  docstring and drift from the code silently; write them into the docstring
  and let the directive render them. Python code fences under
  `docs/reference/` are rejected by
  `tests/sdk/test_reference_pages_stay_generated.py`; a page that genuinely
  needs one must be allowlisted there with a reason.
- **Link to auto-generated anchors, not hand-made headings.** When another
  page points at reference material for one symbol, target the mkdocstrings
  anchor (`#firecube.ingestor.api.TimeAxis.discovered`), which exists for as
  long as the symbol does, rather than a static section heading that can be
  deleted with its section.
- Keep reference pages complete for their declared surface. A hook that every
  ingestor inherits belongs on the hook reference even when a guide covers the
  same ground in more depth.

## 7. Template Selection

Use the prompt templates under `.prompts/` when creating or rewriting pages:

- `/write-user-doc` for user tasks.
- `/write-plugin-doc` for SDK/plugin pages.
- `/write-operator-doc` for production operations.
- `/write-internal-doc` for architecture and design rationale.

Templates are scaffolds. Remove empty sections before publishing.

## 8. CHANGELOG.md

`CHANGELOG.md` follows Keep a Changelog 1.1.0 strictly.

- Put `## [Unreleased]` first, then `## [x.y.z] - YYYY-MM-DD`, newest first.
- Use only these `###` headings, in this order: `Added`, `Changed`, `Deprecated`, `Removed`, `Fixed`, `Security`. Use each at most once per version. Omit it when empty.
- Give each version one comparison link at the foot of the file. A version with no tag has no link.
- Write one entry per user-visible consequence. State the consequence first and the mechanism in one clause.
- Write a migration step as a sentence inside the `Changed` or `Removed` entry that requires it.
- Do not add statistics, test counts, internal refactors with no user-visible effect, commit hashes, an issue number as the subject, or extra headings.
- Do not name any agent, role, operator or model.
