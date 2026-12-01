# Configuration Reference

Firecube has two configuration surfaces:

- **Command flags** such as `--target`, `--storage-type`, `--storage-driver`,
  `--product-name`, `--write-mode`, and `--input-data`. These are documented
  from the live Click command tree in [CLI Reference](cli.md).
- **Config dataclasses** used for storage settings and `--option key=value`
  ingestion settings. The schemas below are generated from the actual Python
  dataclasses.

Pass `--target` and `--write-mode` explicitly for each ingest run. If you omit
`--storage-type`, `firecube ingest` infers it from the URI scheme. If you omit
`--storage-driver`, it uses `fsspec` unless `FIRECUBE_STORAGE_DRIVER` or
`[storage].driver` selects another driver.

## Configuration File

By default, Firecube looks for `~/.config/firecube/config.toml`. Use the root
`--config-file` option to select another file:

```bash
firecube --config-file /path/to/config.toml ingest <plugin> --show-options
```

Example:

```toml
[storage]
endpoint_url = "https://your-s3-endpoint"
path_style = true
# driver = "fsspec"  # or "obstore" (requires firecube[obstore])

[metrics]
pushgateway_url = "http://localhost:9091"
label_allowlist = ["frp_variant"]

[plugins.my_plugin]
zarr_chunk_shape = '{"timestamp":1,"ny":550,"nx":475}'
zarr_compression = false
zarr_consolidate = false
pipeline_workers = 2
pipeline_batch_size = 40
resume_existing = true
```

`[storage].type` and `FIRECUBE_STORAGE_TYPE` apply only to commands that do not
take a product URI, for example `chunks list --all-products`. For a command that takes a URI,
the storage type comes from the URI scheme. The command refuses an explicit
`--storage-type` that disagrees with the scheme.

`[plugins.<name>]` only applies when that plugin is installed in the current
environment. Use these commands to inspect the effective keys for a plugin:

```bash
firecube ingest <plugin_name> --show-options
firecube plugins describe <plugin_name>
```

Observability environment variables and `[metrics]` keys are listed in
[Observability Reference](observability.md).

## Precedence

The CLI resolves each storage setting from the first source in this list that sets it:

1. CLI overrides
2. Environment variables
3. `config.toml`
4. Built-in defaults

The Python door `firecube.open_product` reads no `FIRECUBE_*` variable and no `config.toml`. With the `fsspec` driver, a setting left out of `driver=` can still come from the `AWS_*` environment. Give every setting in `driver=`.

### Storage Environment Variables

The CLI reads these variables for the storage settings. Each has a key under `[storage]` in `config.toml`.

| Variable | `[storage]` key |
|---|---|
| `FIRECUBE_STORAGE_TYPE` | `type` |
| `FIRECUBE_STORAGE_DRIVER` | `driver` |
| `FIRECUBE_ENDPOINT_URL` | `endpoint_url` |
| `FIRECUBE_REGION` | `region` |
| `FIRECUBE_ACCESS_KEY` | `access_key` |
| `FIRECUBE_SECRET_KEY` | `secret_key` |
| `FIRECUBE_PATH_STYLE` | `path_style` |
| `FIRECUBE_S3_ANONYMOUS` | `anonymous` |

When the CLI resolves the storage settings, it writes the resolved values back to these `FIRECUBE_*` variables. It writes no `AWS_*` variable. For S3 credentials, see [Configure S3 Access](../operations/s3-access.md).

## Command-Line Conventions

These rules apply to every command. The [CLI Reference](cli.md) lists the flags of each command.

### Target And Label

Every command that takes one product URI uses `-t` or `--target`. `firecube zarr compare` is the exception. It takes two stores as positional arguments.

The store records its product label once, in `.firecube/product.json`. The CLI never infers the label from the URI path.

The first write command that creates the store resolves the label from the first of these sources that names one:

1. `--product-name`
2. `default_product_name` in `[plugins.<name>]` of `config.toml`
3. the `PRODUCT_NAME` of the plugin
4. none: the command fails

Every later command reads the label back from `product.json`. If you pass a different `--product-name`, the store refuses it. Pass the recorded label instead.

A command that needs the recorded label refuses a store without one and exits with code 2. The message names `firecube adopt`. Pure storage readers and first writes do not refuse such a store. Examples are `zarr validate`, `parquet validate`, `catalog intake`, `advise` and `archive create`.

`--product-name` is optional on write commands. `firecube adopt` and `firecube zarr index rebuild` require it. `firecube archive restore` needs it only when the archive records no label.

### Output Format

A command with an output format takes `-f` or `--format`. The values are `table`, `json` and `csv`. A command lists only the values it supports. For example, `firecube plugins list` supports all three, and `firecube zarr index show` supports `table` and `json`. The default is `table`, except for `firecube zarr slots`, which defaults to `json`.

### Dry Run And Confirmation

A command that takes `--dry-run` shows what it would do and changes nothing. The [CLI Reference](cli.md) lists which commands take the flag.

These commands ask for confirmation before they change the store:

- `adopt`
- `release create`
- `snapshot restore`
- `zarr metadata apply`
- `zarr metadata set`
- `zarr upgrade`

On a terminal, each asks the question. Off a terminal, each exits with code 2 unless you pass `--yes-i-really-mean-it`. `--dry-run` skips the question. The `--help` text of any other command that takes `--yes-i-really-mean-it` states its own rule.

### Root Options

| Option | Effect |
|---|---|
| `--config-file PATH` | Reads the configuration from the file at `PATH`. |
| `--debug` | Prints the traceback of an error. It sets `FIRECUBE_DEBUG=1`. |
| `--version` | Prints the version and exits. |

### Exit Codes

| Code | Meaning |
|---|---|
| 0 | The command did what it was asked. |
| 1 | A check found a problem, or the library refused the operation. |
| 2 | The invocation or the configuration is wrong. |
| 3 | A `--strict` check found warnings and no errors. |
| 4 | Storage, a path or an optional dependency failed the command. |
| 70 | An unexpected error ended the command. It is a bug. |
| 130 | The operator interrupted or declined the command. |

An unexpected error exits with code 70. The command prints one error line and one hint line. The hint names `--debug` and `FIRECUBE_DEBUG=1`. With `--debug`, the command prints the full traceback.

## Generated Schemas

### StorageConfig

`StorageConfig` is not in `firecube.plugin_sdk`. Its import path
`from firecube.core.api import StorageConfig` is deprecated until v0.2.0.

::: firecube.core.api.StorageConfig
    options:
        show_root_heading: false
        show_source: false
        docstring_section_style: table
        members: []

### EngineConfig

Public import: `from firecube.plugin_sdk import EngineConfig`

For input filters, see [Discover Source Data](../guides/plugins/source-discovery.md).

::: firecube.plugin_sdk.EngineConfig
    options:
        show_root_heading: false
        show_source: false
        docstring_section_style: table
        members: []

### TemplateConfig

Public import: `from firecube.plugin_sdk import TemplateConfig`

Base class of the template config tier. Each template declares its config
dataclass through `template_config_class`; the dataclass fields become
validated `--option key=value` settings.

::: firecube.plugin_sdk.TemplateConfig
    options:
        show_root_heading: false
        docstring_section_style: table
        members: []

### ZarrTemplateConfig

Public import: `from firecube.plugin_sdk import ZarrTemplateConfig`

::: firecube.plugin_sdk.ZarrTemplateConfig
    options:
        show_root_heading: false
        show_source: false
        docstring_section_style: table
        members: []

### ParquetTemplateConfig

Public import: `from firecube.plugin_sdk import ParquetTemplateConfig`

The current default Parquet writer does not apply `parquet_partition_by` or
`parquet_row_group_size`. Do not configure these fields until the corresponding
writer support is implemented.

::: firecube.plugin_sdk.ParquetTemplateConfig
    options:
        show_root_heading: false
        show_source: false
        docstring_section_style: table
        members: []

### TensogramTemplateConfig

Public import: `from firecube.plugin_sdk import TensogramTemplateConfig`

::: firecube.plugin_sdk.TensogramTemplateConfig
    options:
        show_root_heading: false
        show_source: false
        docstring_section_style: table
        members: []

### PluginConfig

Public import: `from firecube.plugin_sdk import PluginConfig`

Plugin authors subclass this dataclass to declare product-specific options.

::: firecube.plugin_sdk.PluginConfig
    options:
        show_root_heading: false
        show_source: false
        docstring_section_style: table
        members: []

## Next Steps

- **[CLI Reference](cli.md)** — complete command flags
- **[Configuration Model](../concepts/configuration.md)** — which input belongs where
- **[Configure S3 Access](../operations/s3-access.md)** — S3 credentials and connection settings
- **[Observability Reference](observability.md)** — metrics and environment variables
