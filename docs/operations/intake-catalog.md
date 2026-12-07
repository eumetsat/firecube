# Create An Intake Catalog

Operators who publish a product to analysts use this task to write an [Intake](https://intake.readthedocs.io/) catalog and to open one source from it.

## Before You Begin

- Finish an ingest of a Zarr or Parquet product. See [Run An Ingest And Open The Cube](../getting-started/learn/run-an-ingest.md).
- Get the name of the plugin that wrote the product.
- Get the product URI. It must end in `.zarr` or `.parquet`.
- Choose a file on the local disk for the catalog. The command replaces an existing file.
- Activate the environment of Firecube.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `out/quickstart_plugin_out.zarr`, and the catalog goes to `catalogs/`.

## Step 1: Install The Catalog Readers

Install the Intake reader and the xarray reader into the environment of Firecube.

```bash
uv pip install intake intake-xarray jinja2
```

```text
Resolved 33 packages in 150ms
Installed 3 packages in 4ms
 + intake==2.0.9
 + intake-xarray==2.0.0
 + msgpack==1.2.4
```

For a Parquet product, install the Parquet reader as well:

```bash
uv pip install intake-parquet
```

```text
Resolved 14 packages in 178ms
Installed 3 packages in 3ms
 + cramjam==2.14.0
 + fastparquet==2026.11.0
 + intake-parquet==0.3.0
```

## Step 2: Generate The Catalog

Name the plugin, the product and a collection id. The option `--no-storage-options` omits the `storage_options` of the catalog. Use it for a local product.

=== "CLI"

    ```bash
    mkdir -p catalogs

    firecube catalog intake quickstart_plugin \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --collection-id quickstart_plugin \
      --output "file://${PWD}/catalogs/quickstart_plugin.yaml" \
      --no-storage-options
    ```

    ```text
    Intake catalog written to: /tmp/firecube-docs/catalogs/quickstart_plugin.yaml
    ```

=== "Python"

    {{ python_example("ProductCatalog.intake", "write-catalog") }}

For an S3 product, pass its `s3://` URI and omit `--no-storage-options`. The catalog then holds `storage_options` with Intake templates. Intake resolves them from the environment when it opens the catalog.

```bash
firecube catalog intake quickstart_plugin \
  --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
  --collection-id quickstart_plugin_s3 \
  --output "file://${PWD}/catalogs/quickstart_plugin_s3.yaml"
```

```text
Intake catalog written to: /tmp/firecube-docs/catalogs/quickstart_plugin_s3.yaml
```

The `storage_options` of the catalog read as follows:

```bash
grep -A8 storage_options catalogs/quickstart_plugin_s3.yaml
```

```text
      storage_options:
        client_kwargs:
          endpoint_url: '{% raw %}{{ env("FIRECUBE_ENDPOINT_URL") }}{% endraw %}'
        anon: false
        key: '{% raw %}{{ env("FIRECUBE_ACCESS_KEY") }}{% endraw %}'
        secret: '{% raw %}{{ env("FIRECUBE_SECRET_KEY") }}{% endraw %}'
    metadata:
      plugin: quickstart_plugin
      product: s3://firecube-docs/products/quickstart_plugin_out.zarr
```

The template for the endpoint appears only when the storage configuration of the product names a custom endpoint.

## Step 3: Verify The Catalog

Open the catalog and read the name of its first source. The default name joins the plugin name and the group.

```bash
python - <<'PY'
import intake

catalog = intake.open_catalog("catalogs/quickstart_plugin.yaml")
source_names = list(catalog)
assert source_names, "catalog contains no sources"

print(source_names[0])
PY
```

```text
quickstart_plugin_default
```

Each discovered Zarr or Parquet group becomes one source.

## Step 4: Open An S3 Catalog

Export `FIRECUBE_ACCESS_KEY` and `FIRECUBE_SECRET_KEY` before you open the catalog. Export `FIRECUBE_ENDPOINT_URL` only for a custom endpoint. Then read one source.

```bash
export FIRECUBE_ENDPOINT_URL="http://127.0.0.1:5971"
export FIRECUBE_ACCESS_KEY="test"
export FIRECUBE_SECRET_KEY="test"
python - <<'PY'
import intake

catalog = intake.open_catalog("catalogs/quickstart_plugin_s3.yaml")
source = catalog[list(catalog)[0]]
print(sorted(source.to_dask().data_vars))
PY
```

```text
['firecube_timestamp_state', 'humidity_pct', 'temperature_c']
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Unsupported catalog product format. Expected a '.zarr' or '.parquet' product` (exit 70) | The target URI does not end in `.zarr` or `.parquet`. | Pass the URI of the product root. |
| `Remote artifact output not yet supported` (exit 1) | `--output` names an `s3://` URI. | Write the catalog to a local `file://` URI. |
| `Unknown plugin: no_such_plugin` (exit 1) | No installed plugin has that name. | Run `firecube plugins list`. Pass a name from the list. |
| `No catalogable dataset groups found for plugin` (exit 1) | The product holds no group that the plugin can catalog. | Pass the plugin that wrote the product. |

## What's Next

- **Next task:** [Configure S3 Access](s3-access.md) sets the credentials of an S3 product.
- **Next task:** [Access A Public Bucket Anonymously](access-a-public-bucket-anonymously.md) reads a public product without keys.
- **Reference:** [CLI Reference](../reference/cli.md) lists every option of `firecube catalog intake`.
- **Reference:** [`ProductCatalog.intake`][firecube.ProductCatalog.intake] builds the catalog from Python.
