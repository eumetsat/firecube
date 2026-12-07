# Contributing

Use this section when changing Firecube itself: the engine, core libraries,
CLI, tests, or documentation. Plugin development is documented separately
because external plugins use the public SDK and do not need engine internals.

## Common Paths

- **[Firecube Contributors](firecube-contributors.md)** — understand layering,
  public/private boundaries, runtime areas, and contributor checks.
- **[Plugin Development](../guides/plugins/index.md)** — build an external plugin
  against the public SDK.

## Boundaries

Import public symbols from `firecube.plugin_sdk` in plugin code.

Firecube contributor work may touch internals, but it must preserve the public
SDK boundary, CLI contract, storage-driver boundary, ChunkManager behavior, and
observability boundary.
