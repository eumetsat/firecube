---
description: Apply Firecube's documentation audience and public/private boundary rules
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
- internal service names such as `SpanRecorder`, `PipelineExecutor`, `ManifestRepository`, or private facades (`RuntimeIngestContext` is exported from `firecube.plugin_sdk` and documented in the API reference, so it is not on this list)
- internal design invariants, implementation rationale, decision history,
  tradeoff matrices, or implementation debates
- `plans/` or other project-management references

Use these homes instead:

- `docs/getting-started/`: first-run material. It routes a reader to the
  learning path or to production, and it holds the install and first-ingest
  pages.
- `docs/operations/`: tasks. One goal per page, in the task shape of §5. This
  includes the guided tutorials of the Operations tutorials group.
- `docs/guides/`: task-oriented plugin-author guides
- `docs/reference/`: complete factual surfaces such as CLI, config, API, the
  glossary and the benchmarks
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

The gate `tests/sdk/test_docs_page_shape.py` enforces the concept rules below
(a figure, 800 prose words, no numbered procedure, one command and output pair),
the task rules (the headings, a command block in every step, the Python tab) and,
on every page of Getting Started, Concepts and Operations, the list rule, the
Python tab rule and the cross-reference rule for public names.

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
- Write every public API name in prose as an autorefs cross-reference. A public
  name is a class, function, method or attribute that `firecube`,
  `firecube.plugin_sdk` or `firecube.errors` exports. Write
  ``[`open_product`][firecube.open_product]``. Never write a bare `inline code`
  name. A hover on the link shows a preview of the reference entry. CLI commands, options,
  file names and record fields stay plain inline code.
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
- Write a blank line before every list, including a list after a line that ends
  with a colon. Indent a nested item four spaces. A list that follows a text
  line without a blank line renders as one paragraph.

### Concept Pages

A concept page is an explanation under `docs/concepts/`. A landing page, which
is the Concepts index or the overview page of a group, is exempt from the
template and from the example rule. So is a compatibility page that only points
to its new page. The opening-sentence rule
above and the no-procedure rule above apply to a concept page, and the template
adds to them:

1. Title: a noun phrase that names the subject. Never start it with "What".
2. Lead: one sentence that names the reader and what they understand after the
   page.
3. Context: one short paragraph, then body sections with noun-phrase headings.
4. Figure: at least one figure that carries the idea. See "Figures" below.
5. Example: one illustration, after the first rule it shows. The illustration is
   a snippet, a record excerpt or a figure. Show a command with its output only
   when the concept is the result of that command. Introduce the example with
   one sentence. Put the command in one code block and its real output in a
   second code block. Label a snippet that was not run as a sketch in the
   introducing sentence.
6. Limits: state them in a `!!! note "Limits"` admonition, only when the page
   has limits.
7. What's Next: at most five links, each labelled `Task`, `Next concept` or
   `Reference`. Write each item as `- **Role:** [Title](path)` followed by one
   clause.

A concept page has at most 800 prose words. Code blocks do not count. Exactly
800 passes. A concept page has no numbered procedure and no more than one
command and output pair. Link the task instead of writing a procedure.

Rules for the Concepts section:

- Group pages by what the user works with. The nav of `mkdocs.yml` holds the
  groups. A page goes to the group that names the thing the reader works with.
  If no group names it, add the group to the Concepts nav and to the Concepts
  overview page.
- A concept page explains one subject. The overview page of a group may compare the subjects of the group and route to their pages.
- Order the pages of a group from basic to advanced.
- Split a group of more than about ten pages into sub-groups.
- Write section headings as noun phrases. Never start one with "What", except
  the closing heading "What's Next".
- Write headings in Title Case, as the site does.
- Keep an instructing sentence to 25 words at most and a describing sentence to
  20 words at most. Keep paragraphs short.
- Write in the present tense and the active voice. Do not write "simply",
  "easily", "currently" or "please".
- Write placeholders in angle brackets. Write files and fields in code style.

### Task Pages

A task page is a how-to under `docs/operations/`. The Concepts rules on sentence
length, tense, voice, forbidden words and placeholders apply to it. The template
adds to them:

1. Title: an imperative that names the task, such as "Take A Snapshot". Never
   start it with "What".
2. Lead: one sentence that names the reader and what they can do after the page.
3. `## Before You Begin`: what must hold before step one. Say that the examples
   run in the directory of the learning path, `/tmp/firecube-docs` or any
   directory built the same way. A reader on S3 substitutes their target URI.
4. `## Step N: <Imperative>`: one heading for each numbered step, such as
   `## Step 1: Preview The Release`. Show each command in one code block and its
   real output in a second code block. Never put output lines in the command
   block. Do not change a character of either. Every step has a command block.
5. `## Failure Recovery`: a table with the columns Symptom, Meaning and
   Recovery, and at least one row. Scope it to the page.
6. `## What's Next`: at most five links. Write each item as
   `- **Role:** [Title](path)` followed by one clause, with Role one of `Task`,
   `Next task`, `Concept` or `Reference`.
7. `## Clean Up`: write it only when the task can be undone, and only then.
   State the command that undoes it.

Rules for the Operations section:

- A task page does not explain. Link the Concepts page that explains.
- Never start a heading with "What", except "What's Next". A heading outside
  the numbered steps and the fixed headings above is a noun phrase.
- Group pages by what the reader runs. The nav of `mkdocs.yml` holds the groups.
  A task goes to the group that names what the reader runs. If no group names it,
  add the group to the Operations nav and to the Operations index.
- Split a group of more than about ten pages into sub-groups.
- The Operations index gives each group one sentence on when the reader needs it,
  then a list of its groups. Each item is a link whose text equals the H1 of the
  page, then a task description of 18 words at most. The index never lists every
  page.
- A planned page stays out of the nav until a writer creates it. Track it in
  `plans/TODO.md`.
- A tutorial page and a landing page are exempt from the numbered-step template
  but follow the list rules above.

#### Python Next To The CLI

- Show a step as content tabs, `CLI` first and `Python` second, when its
  command has a Python counterpart. A counterpart is a `firecube.Product`
  method, a `product.records` read method, or a public top-level `firecube`
  function with a docstring example, such as `firecube.restore_archive`.
  The section "Commands Without A Counterpart" of `docs/reference/python-api.md`
  lists the commands with none of these.
- Write the Python tab only through the macro `python_example`. It takes
  `<Class>.<method>` or the path of a top-level function. For example,
  `{{ python_example("ProductRelease.create", "preview-copied-release") }}`. The macro renders
  the named example of the method's docstring and its output block. Never
  write the Python by hand on a page.
- An unknown method path or example name fails `mkdocs build --strict`.

#### Output Convention

- Write commands with `${PWD}` paths, such as `--target "file://${PWD}/out/cube.zarr"`.
- Run every documented command in the learning-path workspace,
  `/tmp/firecube-docs`, built from the example plugin, with the repository
  version of Firecube. Paste the output exactly as the run prints it. Never
  swap a path prefix by hand.
- A page that shows a long output may show its head. Label the head in the
  introducing sentence, such as "The summary starts with these lines".

### Figures

- Use SVG by default.
- Use a GIF only when the meaning is an order of events. Use at most one GIF on
  a page, keep it near 300 KB, and give it a PNG poster.
- Put no caption text inside an image. Write the caption under it.
- Place each figure in a `<figure markdown="span">` element with a
  `<figcaption markdown="span">`, as the existing figures do.
- Give every asset an `.ABOUT` file beside it, in the format of the existing
  ones.
- A figure of a light and dark pair uses the `#only-light` and `#only-dark`
  suffixes.
- Tensogram is an archive format. Never show it as an ingest output, in a
  figure or in text.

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
  `firecube.ingestor.extensions`, `firecube.errors`, `firecube`). The modules
  `firecube.ingestor.api` and `firecube.core.api` are deprecated until v0.2.0.
  Internal module paths must not appear in the reference.
- **Every facade export is documented or allowlisted.** Exports with no
  directive need an entry in the docs-coverage test allowlist stating why.
  Both rules are enforced by `tests/sdk/test_api_docs_coverage.py`.
- **Example placement follows the page type.** A short snippet showing what a
  hook receives or must return is a lookup fact: put it in the docstring as an
  `Examples:` section, where it also reaches editors and `help()`. A
  multi-step workflow with commands, expected output, or verification is a
  how-to: put it in a task page and link to it.
- **Named task examples are the one boundary case.** The `Examples:` section of
  a counterpart may hold named examples. A task step shows them as its Python
  tab. The first
  line of each fenced block is `# Example: <name>`. Build paths from
  `pathlib.Path.cwd()`, to mirror `${PWD}` in the CLI tab. Put a
  ```` ```text ```` output block, copied from a real run in the learning-path
  workspace, directly below every example that a page uses. A task page
  renders the example through `python_example`. The workflow around the
  example stays on the task page.
- **One unnamed generic example per public method is allowed.** It has no
  `# Example: <name>` line and no page renders it. It uses the placeholder
  product path `file:///data/products/MY_PRODUCT.zarr` (`MY_PRODUCT.parquet`
  for a Parquet dataset), and any other path it needs sits under
  `file:///data/` too. Every further example of the method is named and builds
  its paths from `pathlib.Path.cwd()`. A remote example (`s3://`, `stac://`)
  is exempt from the path rule.
- **No static API prose on reference pages.** A reference page is `:::`
  directives, short connective glue, and links. Hand-written sections that
  restate a public symbol's behavior, constraints, or examples duplicate the
  docstring and drift from the code silently; write them into the docstring
  and let the directive render them. Python code fences under
  `docs/reference/` are rejected by
  `tests/sdk/test_reference_pages_stay_generated.py`; a page that genuinely
  needs one must be allowlisted there with a reason.
- **Cross-reference every public name in prose.** The §5 rule applies. The
  anchor comes from the `:::` directive.
- **Link to auto-generated anchors, not hand-made headings.** When another
  page points at reference material for one symbol, target the mkdocstrings
  anchor (`#firecube.plugin_sdk.TimeAxis.discovered`), which exists for as
  long as the symbol does, rather than a static section heading that can be
  deleted with its section.
- Keep reference pages complete for their declared surface. A hook that every
  ingestor inherits belongs on the hook reference even when a guide covers the
  same ground in more depth.

## 7. Template Selection

Use the prompt templates under `.prompts/` when creating or rewriting pages:

- `.prompts/write-user-doc.md` for user tasks.
- `.prompts/write-plugin-doc.md` for SDK/plugin pages.
- `.prompts/write-operator-doc.md` for production operations.
- `.prompts/write-internal-doc.md` for architecture and design rationale.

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
