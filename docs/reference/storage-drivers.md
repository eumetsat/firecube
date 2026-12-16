# Storage Drivers

A storage driver selects the filesystem implementation Firecube uses for
product data and the product-local `.firecube/` control plane. It does not
select the product location; the product URI supplies that location.

For the storage model and driver-selection guidance, see
[Product Storage](../concepts/storage.md).

## Driver Values

| Value | Availability | Storage types | Default |
|---|---|---|---|
| `fsspec` | Included with Firecube | `local`, `s3` | Yes |
| `obstore` | Requires the `obstore` extra | `local`, `s3` | No |

Install the optional driver with:

```bash
uv pip install 'firecube[obstore]'
```

Selecting `obstore` without the extra installed fails with an error containing
the same installation command.

## Configuration

Choose the driver with one of these surfaces:

| Surface | Example |
|---|---|
| CLI flag | `--storage-driver obstore` |
| CLI environment | `FIRECUBE_STORAGE_DRIVER=obstore` |
| CLI `config.toml` | `driver = "obstore"` under `[storage]` |
| Python | [`StorageDriverConfig.from_options(driver="obstore")`](python-api.md#firecube.StorageDriverConfig.from_options) |

The three CLI surfaces follow the precedence in the
[Configuration Reference](config.md#precedence). The Python surface reads no CLI surface. The complete generated command
surface is in the [CLI Reference](cli.md), and the generated `StorageConfig`
schema is in the [Configuration Reference](config.md#storageconfig). For S3
credentials, see [Configure S3 Access](../operations/s3-access.md).

`--storage-type` and the product URI describe the storage location. They are
separate from `--storage-driver`, which selects the implementation used to
access that location.

## Runtime Contract

A run uses one driver for product writes, control-plane records, and staged
uploads. Firecube does not switch between `fsspec` and `obstore` within one
write domain.

Both drivers implement the common filesystem operations used by Firecube,
including reads, writes, listing, deletion, and atomic claim creation. Optional
capabilities advertised by the current backend implementations are generated
below.

{{ render_storage_driver_capabilities() }}

These are filesystem capabilities, not output-format restrictions. Zarr,
Parquet, archive, and maintenance commands may impose additional requirements;
use each command's generated CLI reference for its accepted options.

## Driver Limits

The `obstore` driver has these limits:

- DuckDB reads no remote Parquet under `obstore`. A command that needs it fails with a configuration error and names `fsspec`.
- `obstore` cannot read an object by version. A command that reads a pinned release needs `fsspec`.

## Next Steps

- **[Product Storage](../concepts/storage.md)** — choose a storage type, driver, and write mode
- **[Configuration Reference](config.md)** — inspect storage fields and precedence
- **[Configure S3 Access](../operations/s3-access.md)** — set the S3 credentials
- **[CLI Reference](cli.md)** — inspect command-specific storage options
