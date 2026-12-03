# Configure S3 Access

This page is for operators whose product lives on S3. After it, you can configure credentials and run an installed plugin against an S3 or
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

## Use Anonymous Access For A Public Bucket

If the bucket is public and you hold no keys, turn on anonymous access. Anonymous access is off by default. Firecube never infers it from missing keys.

Choose one of these inputs:

- Pass `--storage-anonymous` to a command that takes the flag, for example `firecube ingest`.
- Export `FIRECUBE_S3_ANONYMOUS=true`.
- Set `anonymous = true` in the `[storage]` section of `config.toml`.

The flag overrides any credentials in the environment or the config file. Firecube then drops the credentials and logs a warning. A `chunks` command has no flag. Use the variable or the config key for it.

## Do Not Rely On AWS Variables

The CLI sets no `AWS_*` variable. Set every S3 setting that you need through the `FIRECUBE_*` variables or `config.toml`.

If you leave out a setting, the `fsspec` driver can still take it from an `AWS_*` variable in your environment. If such a variable points at another server, unset it.

A Python script does not read the `FIRECUBE_*` variables or `config.toml`. See [From Python](#from-python).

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

A `chunks` command reads the storage settings only when `FIRECUBE_STORAGE_TYPE` is set or `config.toml` has a `[storage]` section. Export the storage type, then inspect the control-plane records of the product:

```bash
export FIRECUBE_STORAGE_TYPE=s3
firecube chunks list \
  --target s3://your-bucket/products/my_product.zarr
```

If the command prints `Unable to locate credentials`, one cause is a missing storage type. Without it, the command ignores the endpoint and the keys. To tell, see whether `FIRECUBE_STORAGE_TYPE` is set or `config.toml` has a `[storage]` section. If one of them is set, the keys are missing or wrong.

See the [Configuration Reference](../reference/config.md#storageconfig) for all
storage fields, the variables and the precedence rules. See the
[Configuration Model](../concepts/configuration.md) for where each input belongs.

## From Python

Use this section when a script opens an S3 product with `firecube.open_product`. The Python door reads no `FIRECUBE_*` variable and no `config.toml`. See [The Python Door Reads No Environment](../concepts/configuration.md#the-python-door-reads-no-environment).

1. Build the storage settings with
    [`StorageDriverConfig.from_options`](../reference/python-api.md#firecube.StorageDriverConfig.from_options).
    Give the endpoint, the keys and the region of the store.

2. Pass the result as `driver=` to `open_product`.

    ```python
    import firecube
    from firecube import StorageDriverConfig

    driver = StorageDriverConfig.from_options(
        endpoint_url="https://s3.example.com",
        access_key="MY_ACCESS_KEY",
        secret_key="MY_SECRET_KEY",
        region="eu-west-1",
    )
    with firecube.open_product("s3://my-bucket/MY_PRODUCT.zarr", format="zarr", driver=driver) as p:
        ...
    ```

The function `from_options` selects the `fsspec` driver by default. Pass `driver="obstore"` to it to select the other driver. Pass `path_style=False` to turn path-style addressing off. Pass `anonymous=True` for a public bucket.

Give every setting in `driver=`. The reasons are in [The Python Door Reads No Environment](../concepts/configuration.md#the-python-door-reads-no-environment).

## Next Steps

- **Next task:** [Create An Intake Catalog](intake-catalog.md). Publish catalog entries for
  an existing Zarr or Parquet product.
- **Reference:** [Storage Drivers](../reference/storage-drivers.md). Compare supported S3
  driver behavior.
- **Task:** [Recover Runs And Claims](chunk-manager/recover.md). Recover after a
  failed process once no writer is still active.
