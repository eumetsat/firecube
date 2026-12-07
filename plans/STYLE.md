# Style

Engineering and layer principles. The doctrine (architectural invariants, including the plugin import surface, the one-driver rule and engine-owned bookkeeping) lives in DESIGN.md; this file enumerates the rules and the concrete forbidden patterns.

Anti-patterns are named so reviewers can cite them by name in PR comments without re-explaining the rationale each time.

## Named Anti-Patterns (Forbidden)

These patterns have caused real bugs or maintenance pain. If a change introduces any of them, it must be rejected at review:

- **BASENAME heuristics**: CLI guesses the product label from the target path basename. Forbidden because implicit naming breaks idempotency and makes runs non-reproducible. The store records the label once in `.firecube/product.json`, and every command reads it back. The label never comes from the URI path. DESIGN.md owns where the first write takes it from.

- **Magic Output Detection**: the CLI inspects plugin result dicts for specific keys to resolve local paths. Forbidden because it couples the engine to plugin internals. Plugin results must use `PipelineResult(outputs=OutputPaths(primary=...))`. No key sniffing.

- **Free-form option overload**: Passing common engine or template keys through `--option` instead of typed flags. The `--option` escape hatch exists for experimental or plugin-specific knobs only. Promote any key used in more than one plugin to a typed config field. A key that a typed flag owns is refused at parse time (`_TYPED_FLAG_OWNED_KEYS` in `src/firecube/cli/_typed_options.py`).

- **Automatic Env Resolution**: Resolving `${VAR}` placeholders in all config strings unconditionally. Forbidden because it prevents literal `${...}` values and makes config behavior environment-dependent. Env expansion must be opt-in and scoped.

- **Database Leakage**: A plugin pulling global `[database.duckdb]` settings implicitly from the top-level config. Forbidden because it creates invisible coupling between unrelated config sections. Plugin config must be self-contained under its own namespace.

- **Option Aliases**: Dual-naming the same Zarr config key (e.g. `zarr_chunk` vs `zarr_chunk_shape`). Forbidden because it creates confusion about which name is canonical and which is deprecated. Pick one name, document it, reject the other at parse time. The deprecation shims of `firecube.ingestor.api` and `firecube.core.api` are the one recorded exception, and v0.2.0 removes them (`plans/TODO.md`, "Remove firecube.ingestor.api and firecube.core.api").

  **Note**: internal or verified-zero-caller dual hook names for the same concern are this same anti-pattern at the API surface. When unification is required, the canonical name MUST be declared and the duplicate MUST be DELETED in the same change — no `DeprecationWarning`, no back-compat shim, no transitional period. Carrying two names "for safety" is the anti-pattern this rule exists to prevent.

  **Note**: a removed CLI flag keeps a rename hint that names the new spelling (`src/firecube/cli/_rename_hints.py`). A hint is a tombstone. It never accepts the old spelling. Delete every rename hint at 1.0.

- **Regex Guessing**: Extracting horizons from filenames via regex or discovering groups by listing `F*` folders. Forbidden because it ties the plugin to a specific naming convention that can silently break. Require explicit configuration for horizon and group discovery. Parsing a complete string against a caller-supplied format is permitted: the caller declares the syntax, parse errors propagate, and core assigns no field meaning. This does not permit inferring horizons, groups, or time-selection policy from filenames.

- **Hardcoded Defaults**: Magic numbers for regrid spacing, lat/lon soft limits, or similar domain constants embedded in source code. Forbidden because they're invisible to operators and impossible to override without a code change. Expose them as named config fields with documented defaults.

- **Typed-vs-free-form drift**: Mixing declared typed config keys with unnamespaced free-form `--option` keys in the same plugin. Forbidden because it makes the effective config surface unpredictable. Reserve the `x_*` namespace for experimental options and enforce strict unknown-key rejection on all declared typed configs.

## Locked Engineering Principles

These apply to all new code in `src/` and to plugin implementations.

- **Pythonic first**: Follow PEP 8. Keep imports tidy. Prefer simple, explicit, readable Python over clever abstractions.
- **Explicit over implicit**: every flag, config key, and behavior is declared, not inferred from context. If a reader has to trace code to understand what a run will do, the interface is wrong.
- **Dataclasses + type hints for contracts**: Use dataclasses and type annotations for SDK contracts and config objects. They fail fast and self-document. Plain dicts are not contracts.
- **Small, purpose-driven modules**: Keep modules focused on one concern. Avoid "god files" that accumulate unrelated logic. If a module is growing, split it before adding more.
- **Clear names, straightforward control flow**: Prefer descriptive names and linear logic over metaprogramming or implicit dispatch. A reader should understand what a function does without tracing its ancestors.
- **No side effects at import time**: Especially in `firecube.ingestor`. Keep optional deps lazy. Don't trigger I/O, registration, or network calls on import.
- **Fail fast on bad config**: Validate config at construction time, not at first use. A `ValueError` at startup is better than a silent wrong result halfway through a multi-hour ingest.
- **Google-style docstrings**: `mkdocs.yml` pins `docstring_style: google`. Numpy-style sections (`Parameters` / `Returns` underlined with `---`) are not parsed and render as flat text. Use `Args:`, `Returns:`, `Raises:`, `Examples:`.
- **Exact Google section names only**: use `Args:`, `Returns:`, `Yields:`, `Raises:`, `Attributes:` and `Examples:` as sections, and `Note:` and `Warning:` as admonitions. Singular or invented variants (`Arg:`, `Return:`, `Raise:`, `Error:`, `Errors:`, `Attribute:`, `Example:`) parse in griffe as admonitions, not as sections, and render as prose.
- **Dataclasses document fields under `Attributes:`, never `Args:`**: a dataclass docstring describes the record's fields, so the section is `Attributes:`. Reserve `Args:` for functions, methods, and a non-dataclass class docstring that documents its `__init__` parameters.
- **No mixin creep, no god base classes**: if `BaseIngestor` or a template grows too large, split it into composed services. The base class hook surface stays small and documented.

## Docstrings On Public Surfaces

Anything exported from a module in `PUBLIC_MODULES` of `tests/sdk/test_api_docs_coverage.py` (top-level `firecube`, `firecube.plugin_sdk`, `firecube.errors`, `firecube.ingestor.extensions` and the deprecated `firecube.ingestor.api` and `firecube.core.api`) is rendered verbatim into the public API reference. The docstring is the reference text, so it carries the same bar as a docs page.

- **Write the docstring with the code**: every public function, class, method, dataclass, and exported type alias ships with a docstring in the same change that introduces it. Adding a name to a facade `__all__` without one is an incomplete change — `tests/sdk/test_api_docs_coverage.py` fails until the symbol has both a reference entry and docstring text. Type aliases need an attribute docstring (a string literal on the line below); a `#` comment is invisible to the reference.
- **Non-public code**: write a docstring whenever intent is not obvious from the name and signature — anything with non-trivial control flow, a side effect, a failure mode, or a non-obvious return. Do not pad trivial helpers with restatements of their own signature.
- **Document the contract, not a summary**: state what the symbol does, what each argument means, what is returned, and what is raised and when. A one-line docstring on a hook a plugin author must implement is an incomplete public surface.
- **Section body is Markdown, not RST**: the reference renders docstring sections as Markdown. An RST literal-block marker (`::`) leaks into the page as visible text. Use a plain colon and an indented code block.
- **`Examples:` must be plural**: griffe parses `Examples:` as an examples section rendered as highlighted code. The singular `Example:` parses as an admonition and renders collapsed.
- **Examples show shape, not workflow**: a short docstring snippet demonstrates what a hook receives and must return. Command sequences and verification steps belong on a task page under `docs/operations/` or a plugin guide under `docs/guides/plugins/`. The split, and the named task examples (`# Example: <name>`) that a task page renders through `python_example`, are in `.prompts/docs-policy.md`, section 6.
- **Public docstrings follow the public-docs boundary**: no internal service names, private module paths, `plans/` references, or design history. They are published documentation.

## Design Patterns (GoF-inspired, Python-friendly)

Prefer these patterns when structuring new subsystems or refactoring existing ones.

- **Composition over inheritance**: Assemble behavior from small, focused services (workspace, registrar, writers) rather than deep class hierarchies. If you're reaching for a third level of inheritance, stop and compose instead.
- **Facade**: Provide stable, narrow entry points over complex subsystems. `ChunkManager` is the internal example: it fronts the manifest repository, the deletion engine, the ledger and the checkpoint behind one door.
- **Strategy**: Drive selectable policies (write modes, batching policies, storage backends) from config rather than `if` ladders. New strategies are added by implementing the protocol, not by editing existing branches.
- **Template Method (sparingly)**: Use for plugin templates where the required hook surface is small and well-documented. If the base class grows beyond a handful of hooks, split into composed services instead.
- **Adapter**: Normalize external APIs (S3/local via fsspec, URI parsing, filesystem ops) behind shared helpers. New code must go through `src/firecube/core/filesystem/` and `src/firecube/core/uris.py`, not raw `fsspec.filesystem(...)` calls.
- **Factory/Registry**: Use for plugin discovery (entry points + registration). Avoid hardcoded imports of plugin classes in engine code.
- **Protocols as interfaces**: Define "ports" as `Protocol` classes. Keep concrete implementations in runtime/core ("adapters"). Plugins depend only on the public surface (`firecube.plugin_sdk`), never on deep internal imports.
