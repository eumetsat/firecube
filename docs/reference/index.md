# API Reference

Firecube has two public Python modules.

- `firecube.plugin_sdk` is for plugin authors. Import from it to build a plugin. It provides templates, hooks, context and result types, array specs, errors, and storage and time helpers.
- `firecube` is for scripts and tools. Open a product with `firecube.open_product`. The methods of the `firecube.Product` it yields do what the `firecube` commands do.

Plugins can also import the optional module `firecube.ingestor.extensions`. It holds regridding and DuckDB helpers.

Import only from these modules. Other Firecube modules can change without notice.

!!! warning "Deprecated modules"

    Firecube removes `firecube.ingestor.api` and `firecube.core.api` in v0.2.0. See [Plugin SDK](plugin-sdk.md#deprecated-modules).

The Plugin SDK pages document `firecube.plugin_sdk` and `firecube.ingestor.extensions`. The Python API page documents the top-level `firecube` module.

<div class="grid cards" markdown>

-   :material-package-variant-closed:{ .lg .middle } **Plugin SDK**

    ---

    The import rule for `firecube.plugin_sdk`, the deprecated `api` modules, and a
    map of the Plugin SDK pages.

    [:octicons-arrow-right-24: Plugin SDK](plugin-sdk.md)

-   :material-puzzle:{ .lg .middle } **Templates**

    ---

    The template classes plugin authors subclass, and the hooks each
    template requires.

    [:octicons-arrow-right-24: Templates](templates.md)

-   :material-hook:{ .lg .middle } **Hooks & Lifecycle**

    ---

    The full `BaseIngestor` hook surface: batch shaping, lifecycle,
    validation, and metrics hooks.

    [:octicons-arrow-right-24: Hooks & Lifecycle](hooks.md)

-   :material-package-variant:{ .lg .middle } **Context & Results**

    ---

    `PluginContext`, storage sessions, batch inputs, and the result and
    metrics types hooks receive and return.

    [:octicons-arrow-right-24: Context & Results](context.md)

-   :material-alert-circle:{ .lg .middle } **Exceptions**

    ---

    The error types that a plugin can raise or catch.

    [:octicons-arrow-right-24: Exceptions](exceptions.md)

-   :material-arrow-split-vertical:{ .lg .middle } **Index Specification**

    ---

    The types that declare and resolve the index of a `DirectZarrIngestor`
    plugin: `TimeAxis`, `IndexSpec` and `ItemInfo`.

    [:octicons-arrow-right-24: Index Specification](index-specification.md)

-   :material-toy-brick:{ .lg .middle } **Extensions**

    ---

    Optional HEALPix and lat/lon regridding helpers and DuckDB batch
    support.

    [:octicons-arrow-right-24: Extensions](extensions.md)

-   :material-database-edit:{ .lg .middle } **Zarr Metadata Revision**

    ---

    The types a plugin uses to declare a metadata-only Zarr metadata revision.

    [:octicons-arrow-right-24: Zarr Metadata Revision](zarr-metadata-revision.md)

-   :material-cog-play:{ .lg .middle } **Product**

    ---

    The Python door to a product: open it, ingest into it, archive,
    snapshot and release it, maintain its Zarr arrays, and read its records.

    [:octicons-arrow-right-24: Python API](python-api.md)

-   :material-alert-octagon:{ .lg .middle } **Errors**

    ---

    The errors that a call of `firecube.Product` raises, from
    `firecube.errors`.

    [:octicons-arrow-right-24: Errors](errors.md)

-   :material-tools:{ .lg .middle } **Core Utilities**

    ---

    URI parsing, filesystem access, time conversion, and netCDF/HDF5
    preparation helpers from `firecube.plugin_sdk`.

    [:octicons-arrow-right-24: Core Utilities](core-utilities.md)

-   :material-cog:{ .lg .middle } **Configuration**

    ---

    Config dataclasses: storage, engine, template, and plugin option
    schemas.

    [:octicons-arrow-right-24: Configuration](config.md)

-   :material-console:{ .lg .middle } **CLI**

    ---

    The complete `firecube` command tree, generated from the live CLI.

    [:octicons-arrow-right-24: CLI Reference](cli.md)

-   :material-console-line:{ .lg .middle } **CLI Conventions**

    ---

    The rules that every `firecube` command follows: flags, URIs and exit
    codes.

    [:octicons-arrow-right-24: CLI Conventions](cli-conventions.md)

-   :material-chart-line:{ .lg .middle } **Observability**

    ---

    Metrics, environment variables, and telemetry surfaces.

    [:octicons-arrow-right-24: Observability](observability.md)

-   :material-database:{ .lg .middle } **Storage Drivers**

    ---

    Driver capabilities and selection rules.

    [:octicons-arrow-right-24: Storage Drivers](storage-drivers.md)

-   :material-file-tree:{ .lg .middle } **Control-Plane Spec**

    ---

    What ChunkManager writes into `.firecube/` to make resume, recovery,
    and parallel writes safe.

    [:octicons-arrow-right-24: Control-Plane Spec](control-plane-spec.md)

</div>
