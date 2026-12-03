# Configuration Model

Users and operators who start Firecube commands read this page to place a value in the right source. The sources are the command line, an environment variable, `config.toml` and a plugin default. After it, you can say which source wins when two sources set the same value.

Firecube configuration controls three things:

- Which run you are starting.
- How Firecube connects to storage and runs the engine.
- Which product-specific options a plugin receives.

## Where Each Input Belongs

| Input | Use it for |
|---|---|
| CLI flags | Run identity and storage choices for one command, such as `--target`, `--product-name`, `--storage-type`, `--storage-driver`, and `--write-mode`. |
| Environment variables | CLI storage settings that change by deployment, such as S3 credentials, endpoint, and region. |
| `config.toml` | Reusable settings you want to keep between runs, such as storage defaults, metrics settings, and plugin defaults. |
| `--option key=value` | Engine, template, or plugin options for one run. |
| Plugin defaults | Product defaults declared by the installed plugin. |

## Precedence

The CLI resolves a storage setting from the first source that sets it. The order runs from the CLI flag, to the environment variable, to `config.toml`, to the built-in default. A flag is the most specific input. A default is the least specific.

The [Configuration Reference](../reference/config.md#precedence) holds the storage precedence and the storage variables. A store records its product label once. See [Product Label](product-label.md), and [CLI Conventions](../reference/cli-conventions.md#target-and-label) for the options that name it.

### Example: One Option From Three Sources

This example sets the storage driver in the file `config.toml` and in the environment. It also sets the driver with a flag. The run is a dry run. The CLI logs the line `Using obstore storage driver` only when the driver is `obstore`. The file is the one in [Config File](#example-a-config-file).

```console
firecube --config-file config.toml ingest e2e_zarr --input-data file:///data/products/in0 \
    --target file:///data/products/q.zarr --write-mode direct --dry-run 2>&1 \
    | grep -o "Using obstore storage driver"
```

```text
Using obstore storage driver
```

The file sets `driver = "obstore"`, so the file decides when nothing else sets the driver. The next run adds `FIRECUBE_STORAGE_DRIVER=fsspec`. The line does not appear, so the environment variable wins over the file. The command prints nothing:

```console
FIRECUBE_STORAGE_DRIVER=fsspec firecube --config-file config.toml ingest e2e_zarr \
    --input-data file:///data/products/in0 --target file:///data/products/q.zarr \
    --write-mode direct --dry-run 2>&1 | grep -o "Using obstore storage driver"
```

The last run adds `--storage-driver obstore` to the second command. The line appears again, so the flag wins over the environment variable:

```console
FIRECUBE_STORAGE_DRIVER=fsspec firecube --config-file config.toml ingest e2e_zarr \
    --input-data file:///data/products/in0 --target file:///data/products/q.zarr \
    --write-mode direct --dry-run --storage-driver obstore 2>&1 \
    | grep -o "Using obstore storage driver"
```

```text
Using obstore storage driver
```

The product label has its own order. The CLI takes the first of three sources. The first is `--product-name`. The second is the `default_product_name` key in the `[plugins.<name>]` section. The third is the `PRODUCT_NAME` of the plugin. Every concrete plugin declares `PRODUCT_NAME`, so `ingest` needs no `--product-name`. The commands `adopt` and `zarr index rebuild` require the option.

## Explicit Flags In The Examples

The documentation examples pass `--target`, `--storage-type`, `--storage-driver` and `--write-mode`. The flags `--storage-type` and `--storage-driver` are optional. They keep the chosen backend visible in the command.

`firecube ingest` requires `--target`, `--write-mode` and a source. `zarr preallocate` and `zarr slots` also require `--write-mode`. No other command takes `--write-mode`.

If you omit `--storage-type`, the CLI infers it from the URI scheme. A `--storage-type` that disagrees with the scheme is refused. If you omit `--storage-driver`, the driver is `fsspec` unless the environment or `config.toml` selects another. The plugin class owns the output format, so no flag selects it.

For runnable examples, see [Run Ingestion](../quickstart/ingestion.md). For the complete command surface, see the [CLI Reference](../reference/cli.md).

## Environment Variables

Use environment variables for values that change by shell, container or deployment. The CLI reads the `FIRECUBE_*` variables. They override `config.toml`, and an explicit CLI flag overrides them.

The [Configuration Reference](../reference/config.md#storage-environment-variables) lists the variables. [Configure S3 Access](../operations/s3-access.md) shows how to set the S3 credentials. If the CLI ignores S3 credentials, read the end of that page, [Verify The Product](../operations/s3-access.md#verify-the-product).

## The Python Door Reads No Environment

The Python door `firecube.open_product` reads no `FIRECUBE_*` variable and no `config.toml`. A library call then gives the same result in every shell. The settings of the call are the only source.

Pass every storage setting in `driver=`. Build the value with [`StorageDriverConfig.from_options`](../reference/python-api.md#firecube.StorageDriverConfig.from_options). A setting that you give in `driver=` is never overridden by the environment.

With the `fsspec` driver, a setting that you leave out of `driver=` can come from the `AWS_*` environment. The S3 library reads that environment. Neither the CLI nor the Python door sets an `AWS_*` variable.

The steps are in [Configure S3 Access](../operations/s3-access.md#from-python).

## Config File

Use `config.toml` for settings that you keep between runs. By default, the CLI reads `~/.config/firecube/config.toml`. The root option `--config-file` selects another file.

The file accepts five top-level sections: `storage`, `database`, `plugins`, `archive` and `metrics`. A `[plugins.<name>]` section applies only when the CLI environment has that plugin. The name must match the plugin name. The CLI rejects a file that you name with `--config-file` when it holds any other section. The CLI accepts other sections in the default file.

### Example: A Config File

This file has two sections. The `[storage]` section sets the driver. The `[plugins.e2e_zarr]` section sets the option `pipeline_workers` for the plugin `e2e_zarr`:

```toml
[storage]
driver = "obstore"

[plugins.e2e_zarr]
pipeline_workers = 2
```

The CLI reads the file when you pass it with `--config-file`:

```bash
firecube --config-file config.toml ingest e2e_zarr --show-options
```

A key that no option tier declares stops the run. A dry run with the same file and the key `pipeline_wrkers` exits 70 and gives this message:

```text
Error: ValueError: Unknown configuration options for e2e_zarr: pipeline_wrkers. Use --show-options to see valid keys. Experimental options must use the x_ prefix (e.g. x_foo=...).
```

The keys, the full example file and the commands that inspect a plugin are in the [Configuration Reference](../reference/config.md#configuration-file). Metric settings are in the [Observability Reference](../reference/observability.md#config-file). To keep S3 credentials in the file, see [Configure S3 Access](../operations/s3-access.md#store-persistent-settings).

## Option Tiers

The CLI matches the keys of `--option key=value` and `[plugins.<name>]` against the active option tiers. Unknown keys fail immediately, so typos do not pass silently.

| Tier | Examples | Applies to |
|---|---|---|
| Engine options | `pipeline_workers`, `pipeline_batch_size`, `extract_workers`, `resume_existing` | Runtime behavior shared by plugins. |
| Template options | `zarr_chunk_shape`, `zarr_compression` | Behavior of the template class, such as the Zarr template. |
| Plugin options | `region`, thresholds, filters, product-specific switches | Options declared by the installed plugin. |

Two engine settings have their own flags: `--input-filters` and `--stac-search`. The CLI refuses them as `--option` keys. They are valid keys in a `[plugins.<name>]` section.

Options with the `x_` prefix, such as `--option x_foo=1`, are in the experimental namespace. They bypass tier validation. The CLI passes the value to the plugin as an untyped string. Use them only for plugin features that no declared option covers yet.

The active tiers depend on the plugin and its template. Inspect them before you write a config file:

```bash
firecube plugins describe <plugin_name>
firecube ingest <plugin_name> --show-options
firecube plugins explain <plugin_name>.engine.pipeline_workers
```

## Next Steps

- **Task:** [Configure S3 Access](../operations/s3-access.md) sets credentials and connection settings.
- **Task:** [Run Ingestion](../quickstart/ingestion.md) runs one local ingestion.
- **Next concept:** [Product Storage](storage.md) explains the target, the driver and the write mode.
- **Reference:** [Configuration Reference](../reference/config.md) gives the complete generated schema.
