# Configuration Model

Firecube configuration controls three things:

- which run you are starting;
- how Firecube connects to storage and runs the engine;
- which product-specific options a plugin receives.

Use this page to decide whether a value belongs on the command line, in an
environment variable, in `config.toml`, or in a plugin default.

## What Belongs Where

| Input | Use it for |
|---|---|
| CLI flags | Run identity and storage choices for one command, such as `--target`, `--product-name`, `--storage-type`, `--storage-driver`, and `--write-mode`. |
| Environment variables | CLI storage settings that change by deployment, such as S3 credentials, endpoint, and region. |
| `config.toml` | Reusable settings you want to keep between runs, such as storage defaults, metrics settings, and plugin defaults. |
| `--option key=value` | Engine, output-format, or plugin options for one run. |
| Plugin defaults | Product defaults declared by the installed plugin. |

## Precedence

The CLI resolves a storage setting from the first source that sets it. The order runs from the CLI flag, to the environment variable, to `config.toml`, to the built-in default. A flag is the most specific input. A default is the least specific.

A store records its product label once, in `.firecube/product.json`. The first write command that creates the store resolves the label. Every later command reads the label back from the store. The [Configuration Reference](../reference/config.md#precedence) holds the storage precedence, the storage variables and the label rules.

## Runtime Flags Stay Explicit

The documentation examples keep each ingest decision visible by passing:

- `--target`
- `--storage-type`
- `--storage-driver`
- `--write-mode`

Passing the storage type and driver explicitly keeps the selected backend
unambiguous. The plugin class owns the output format, so no flag selects it.
The [Configuration Reference](../reference/config.md#target-and-label) names the
flag that sets the product location and the flag that records the label.

For runnable examples, see [Run Ingestion](../quickstart/ingestion.md). For the
complete command surface, see the [CLI Reference](../reference/cli.md).

## Environment Variables

Use environment variables for values that change by shell, container, or
deployment. The CLI reads the `FIRECUBE_*` variables. `firecube.open_product`
does not. The CLI variables override `config.toml`, but explicit CLI overrides
still win.

The Python door reads no `FIRECUBE_*` variable and no `config.toml`. With the
`fsspec` driver, the dependency can still take a setting that you leave out of
`driver=` from the `AWS_*` environment. Give every setting in `driver=`.

The [Configuration Reference](../reference/config.md#storage-environment-variables)
lists the variables. [Configure S3 Access](../operations/s3-access.md) shows how
to set the S3 credentials.

## Config File

By default, Firecube looks for:

```text
~/.config/firecube/config.toml
```

Use the root `--config-file` option to point at another file:

```bash
firecube --config-file /path/to/config.toml ingest <plugin_name> --show-options
```

Use `config.toml` for settings you want to keep between runs:

```toml
[storage]
endpoint_url = "https://your-s3-endpoint.example.com"
driver = "fsspec"

[metrics]
pushgateway_url = "http://localhost:9091"

[plugins.my_plugin]
pipeline_workers = 4
pipeline_batch_size = 40
custom_option = "value"
```

To keep S3 credentials in this file, see [Configure S3 Access](../operations/s3-access.md).

`[plugins.<name>]` applies only when that plugin is installed in the same Python
environment where the Firecube CLI runs. Use `firecube plugins describe` to
confirm the plugin name:

```bash
firecube plugins describe <plugin_name>
```

## Option Tiers

Values passed through `--option key=value` and `[plugins.<name>]` are validated
against active option tiers. Unknown keys fail immediately, so typos are not
silently ignored.

| Tier | Examples | Applies to |
|---|---|---|
| Engine options | `pipeline_workers`, `pipeline_batch_size`, `extract_workers`, `input_filters`, `resume_existing` | Runtime behavior shared by plugins. |
| Output options | `zarr_chunk_shape`, `zarr_compression`, `zarr_consolidate` | Zarr template behavior. |
| Plugin options | `region`, thresholds, filters, product-specific switches | Options declared by the installed plugin. |

Options with the `x_` prefix (e.g. `--option x_foo=1`) are in the experimental
namespace. They bypass tier validation and are passed through to plugins untyped.
Use them only for in-development plugin features that are not yet promoted to a
declared option tier.

The active tiers depend on the plugin and output format. Inspect them before
writing a config file:

```bash
firecube plugins describe <plugin_name>
firecube ingest <plugin_name> --show-options
firecube plugins explain <plugin_name>.engine.pipeline_workers
```

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `Unknown option` | The key is not accepted by any active option tier. | Run `firecube ingest <plugin_name> --show-options` and use one of the listed keys. |
| Missing required flag | The target or write mode was omitted, or no product name fallback exists. | Add `--target` and `--write-mode`. Add `--product-name` when the plugin has no `PRODUCT_NAME` and the store has no label yet. |
| Storage mismatch error | The target URI and `--storage-type` do not agree. | Use `file://` with `--storage-type local` or `s3://` with `--storage-type s3`. |
| Plugin defaults do not apply | The `[plugins.<name>]` section name does not match the installed plugin. | Run `firecube plugins describe <plugin_name>` and use that plugin name in `config.toml`. |
| S3 credentials are ignored | The CLI does not see the variables or config keys, or a CLI override wins. The Python door `firecube.open_product` reads no `FIRECUBE_*` variable and no `config.toml`. The `fsspec` driver can take a setting left out of `driver=` from the `AWS_*` environment. | Export the `FIRECUBE_*` variables in the shell that runs Firecube. Look for explicit CLI overrides. In Python, give every setting in `driver=`. |

## Next Steps

- **[Configure S3 Access](../operations/s3-access.md)**: set credentials and connection settings.
- **[Configuration Reference](../reference/config.md)**: inspect the complete generated schema.
- **[Run Ingestion](../quickstart/ingestion.md)**: run one local ingestion.
