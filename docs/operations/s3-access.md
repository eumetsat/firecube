# Configure S3 Access

Operators whose product lives on S3 use this task to ingest into an S3 bucket and to read the records back.

## Before You Begin

- Install Firecube and the `quickstart_plugin` in one environment, and activate it. See [Install The Example Plugin](../getting-started/learn/install-the-example-plugin.md).
- Create the source files in `sample_data/`. See [Prepare Source Data](../getting-started/learn/prepare-source-data.md).
- Create an S3 bucket. Get its endpoint, region and keys from the storage provider.
- Choose a target that does not exist yet.

A script that calls [`open_product`][firecube.open_product] reads no `FIRECUBE_*` variable and no `config.toml`. See [Settings In Python](../concepts/configuration.md#settings-in-python).

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. They use the bucket `firecube-docs` on an S3-compatible server at `http://127.0.0.1:5971`. Substitute your endpoint, region, keys and bucket.

## Step 1: Set The Connection Settings

Export the endpoint, the region and the two keys. Omit the endpoint when the provider uses the standard AWS endpoint.

```bash
export FIRECUBE_ENDPOINT_URL="http://127.0.0.1:5971"
export FIRECUBE_REGION="us-east-1"
export FIRECUBE_ACCESS_KEY="test"
export FIRECUBE_SECRET_KEY="test"
```

Print the two variables that hold no secret:

```bash
printenv FIRECUBE_ENDPOINT_URL FIRECUBE_REGION
```

```text
http://127.0.0.1:5971
us-east-1
```

To keep the settings between shells, write them to a file. Keep the file private, because it holds the keys.

```bash
cat > "${PWD}/config.toml" <<'TOML'
[storage]
endpoint_url = "http://127.0.0.1:5971"
region = "us-east-1"
access_key = "test"
secret_key = "test"
TOML
```

Firecube reads `~/.config/firecube/config.toml` by default. Pass another file with the root option `--config-file`. A variable wins over the file. [Configuration Model](../concepts/configuration.md) states which source wins.

## Step 2: Ingest Into The Bucket

Pass the `s3://` URI of the product as the target. Use `--write-mode staged`, which writes a workspace copy and then uploads it.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --product-name quickstart_plugin \
      --write-mode staged
    ```

    The command prints a JSON summary. The summary begins with these lines:

    ```text
    {
      "plugin": "quickstart_plugin",
      "output_format": "zarr",
      "stored_at": "s3://firecube-docs/products/quickstart_plugin_out.zarr",
      "files": 14,
      "bytes": 4762,
      "duration_s": 0.07879853248596191,
      "schema_version": "v1",
    ```

=== "Python"

    {{ python_example("Product.ingest", "s3-ingest") }}

The value of `stored_at` is the S3 URI of the product.

## Step 3: Read The Records Back

A `chunks` command reads the storage settings only when you set `FIRECUBE_STORAGE_TYPE` or `config.toml` has a `[storage]` section. Export the storage type, then list the records.

=== "CLI"

    ```bash
    export FIRECUBE_STORAGE_TYPE=s3
    firecube chunks list --target s3://firecube-docs/products/quickstart_plugin_out.zarr
    ```

    ```text
    Product           Key                                                          Type   Size (MB)  Date                Meta                                    
    -------------------------------------------------------------------------------------------------------------------------------------------------------------
    quickstart_plugin span_quickstart_plugin-host-9850a82470b74e089e20f86bac924... span   0.0        2026-12-04 10:56:13 {"plugin":"quickstart_plugin","run_id...

    Summary: 1 chunks, 0.0 MB total
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "s3-list") }}

The list holds one `span` record for the run of step 2.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Unable to locate credentials` (exit 4) | The command read no keys. `FIRECUBE_STORAGE_TYPE` is unset, or a key variable is empty. | Export `FIRECUBE_STORAGE_TYPE=s3`. Check that both key variables hold a value. |
| `Could not connect to the endpoint URL` (exit 4) | The endpoint is wrong or unreachable. | Correct `FIRECUBE_ENDPOINT_URL`. Write the URL with its scheme. |
| `--storage-type 'local' is incompatible with URI scheme 's3'` (exit 2) | The flag contradicts the scheme of `--target`. | Remove `--storage-type`. Firecube infers the type from the URI. |
| A command reaches another server or account | With the `fsspec` driver, a setting that you leave out can come from an `AWS_*` variable. | Unset the variable, or set the value in a `FIRECUBE_*` variable. |

## What's Next

- **Next task:** [Access A Public Bucket Anonymously](access-a-public-bucket-anonymously.md) reads a public bucket without keys.
- **Next task:** [Create An Intake Catalog](intake-catalog.md) publishes the product to analysts.
- **Concept:** [Configuration Model](../concepts/configuration.md) explains the order of the sources.
- **Reference:** [Configuration Reference](../reference/config.md) lists every storage variable and key.
