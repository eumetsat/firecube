# Configure S3 Access

Configure credentials and run an installed plugin against an S3 or
S3-compatible product target.

## Prerequisites

- Firecube and a compatible plugin installed in the same environment.
- The Firecube environment activated.
- Source data accepted by the plugin.
- An S3 bucket and credentials supplied by the storage provider.

## Configure The Current Shell

Replace the values below. Omit the endpoint when the provider uses its standard
S3 endpoint. Set the region only when the provider requires one.

```bash
export FIRECUBE_ENDPOINT_URL="https://your-s3-endpoint.example.com"
export FIRECUBE_REGION="your-region"
export FIRECUBE_ACCESS_KEY="your-access-key"
export FIRECUBE_SECRET_KEY="your-secret-key"
```

The CLI gives these variables higher precedence than `config.toml`. Explicit CLI
values still win over them. The full order is in the
[Configuration Reference](../reference/config.md#precedence).

## Store Persistent Settings

Firecube reads `~/.config/firecube/config.toml` by default. Keep the file
private when it contains credentials.

```toml
[storage]
endpoint_url = "https://your-s3-endpoint.example.com"
region = "your-region"
access_key = "your-access-key"
secret_key = "your-secret-key"
```

## Do Not Rely On AWS Variables

The CLI sets no `AWS_*` variable. Set every S3 setting that you need through the `FIRECUBE_*` variables or `config.toml`.

If you leave out a setting, the `fsspec` driver can still take it from an `AWS_*` variable in your environment. If such a variable points at another server, unset it.

A Python script does not read the `FIRECUBE_*` variables or `config.toml`. Pass every setting in the `driver=` argument of `firecube.open_product`. See [Ingest A Product From Python](ingest-from-python.md).

## Run An S3 Ingestion

Replace `PLUGIN_NAME`, the source path, bucket, and product name with values
supported by the installed plugin:

```bash
firecube ingest PLUGIN_NAME \
  --input-data file:///absolute/path/to/source-data \
  --target s3://your-bucket/products/my_product.zarr \
  --product-name my_product \
  --storage-type s3 \
  --storage-driver fsspec \
  --write-mode staged
```

The command prints a JSON summary. For an engine-managed run, the summary has
a `stored_at` value of `s3://your-bucket/products/my_product.zarr`. If the
plugin returns a result without a manifest, the summary has `output_path` and
`output_format` and no `stored_at`.

## Verify The Product

Inspect the product's control-plane records:

```bash
firecube chunks list \
  --target s3://your-bucket/products/my_product.zarr
```

See the [Configuration Reference](../reference/config.md#storageconfig) for all
storage fields, the variables and the precedence rules. See the
[Configuration Model](../concepts/configuration.md) for where each input belongs.

## Next Steps

- **[Create an Intake Catalog](intake-catalog.md)**: publish catalog entries for
  an existing Zarr or Parquet product.
- **[Storage Drivers](../reference/storage-drivers.md)**: compare supported S3
  driver behavior.
- **[Recover Runs And Claims](chunk-manager/recover.md)**: recover after a
  failed process once no writer is still active.
