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

[plugins.my_plugin]
zarr_chunk_shape = '{"timestamp":1,"ny":550,"nx":475}'
zarr_compression = false
pipeline_workers = 2
pipeline_batch_size = 40
resume_existing = true
```

For a command that takes a product URI, the storage type comes from the URI
scheme. The command refuses an explicit `--storage-type` that disagrees with the
scheme.

A `chunks` command with `--target` reads the storage settings only when
`config.toml` has a `[storage]` section or `FIRECUBE_STORAGE_TYPE` is set. Without
either, the command ignores the endpoint, the keys and the region. A command that
takes no product URI, for example `chunks list --all-products`, always needs the
storage type.

`[plugins.<name>]` only applies when that plugin is installed in the current
environment. Use these commands to inspect the effective keys for a plugin:

```bash
firecube ingest <plugin_name> --show-options
firecube plugins describe <plugin_name>
```

Observability environment variables and `[metrics]` keys are listed in
[Observability Reference](observability.md#config-file).
The recipe for the Pushgateway is in
[Enable Observability](../operations/enable-observability.md).

## Precedence

The CLI resolves each storage setting from the first source in this list that sets it:

1. CLI overrides
2. Environment variables
3. `config.toml`
4. Built-in defaults

The Python door `firecube.open_product` reads none of these sources. See [The Python Door Reads No Environment](../concepts/configuration.md#the-python-door-reads-no-environment).

### Storage Environment Variables

The CLI reads these variables for the storage settings. Each has a key under `[storage]` in `config.toml`.

| Variable | `[storage]` key | Meaning |
|---|---|---|
| `FIRECUBE_STORAGE_TYPE` | `type` | `local` or `s3`. |
| `FIRECUBE_STORAGE_DRIVER` | `driver` | `fsspec` or `obstore`. |
| `FIRECUBE_ENDPOINT_URL` | `endpoint_url` | The S3 endpoint, a URL with a scheme. |
| `FIRECUBE_REGION` | `region` | The S3 region. |
| `FIRECUBE_ACCESS_KEY` | `access_key` | The S3 access key. |
| `FIRECUBE_SECRET_KEY` | `secret_key` | The S3 secret key. |
| `FIRECUBE_PATH_STYLE` | `path_style` | Path-style addressing. The default is `true`. |
| `FIRECUBE_S3_ANONYMOUS` | `anonymous` | Anonymous access to a public bucket. The default is `false`. |
| `FIRECUBE_TARGET_PATH` | `target_path` | The base directory of a local storage type. |
| `FIRECUBE_BUCKET` | `bucket` | The base bucket of an S3 storage type. |

`FIRECUBE_TARGET_PATH` and `FIRECUBE_BUCKET` name the base location that `--all-products` scans. A `chunks` command with `--target` ignores them.

The flag `--storage-anonymous` sets the anonymous access for one command. It overrides any credentials in the environment or the config file.

`FIRECUBE_CONFIG` names the config file that the CLI reads when you pass no `--config-file`.

When the CLI resolves the storage settings, it writes the resolved values back to the `FIRECUBE_*` variables of the table. When a base location is set, it also writes `FIRECUBE_TARGET_URI`. It writes no `AWS_*` variable. For S3 credentials, see [Configure S3 Access](../operations/s3-access.md).

## Command-Line Conventions

The rules that every command shares are in [CLI Conventions](cli-conventions.md). They cover the target, the label, the output format and the dry run. They also cover the confirmation, the root options and the exit codes.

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
- **[CLI Conventions](cli-conventions.md)** — target, label, dry run and exit codes
- **[Configuration Model](../concepts/configuration.md)** — which input belongs where
- **[Configure S3 Access](../operations/s3-access.md)** — S3 credentials and connection settings
- **[Observability Reference](observability.md)** — metrics and environment variables
