# Product Storage

Read this page if you decide where Firecube writes a product, to learn which storage choices an ingest run makes. After it, you can choose the target, the driver and the write mode.

The output format is a separate choice. A Zarr or Parquet product can live on local disk or on S3-compatible object storage. The ingest flags select the place.

## Ingest Settings

Every ingest run sets the product target and the write mode explicitly:

- `-t/--target` is the full product URI, such as `file:///data/products/demo.zarr` or `s3://bucket/products/demo.zarr`.
- `--storage-type` optionally overrides the type that Firecube infers from the URI.
- `--storage-driver` optionally overrides the configuration, the environment or the `fsspec` default.
- `-w/--write-mode` selects the write strategy. It takes exactly `direct` or `staged`, and it is required.

Firecube rejects an explicit storage type that conflicts with the target URI. It never infers the write mode from the URI.

## Local And S3 Targets

A `file://` target names local disk, mounted storage or a shared filesystem. It is the simplest place to develop a plugin and to inspect a product with local Python tools. [Run Ingestion](../quickstart/ingestion.md) shows a local run.

This example ingests one directory of NetCDF files with the plugin `e2e_zarr` of the Firecube test fixtures. The command prints a JSON summary. The listing shows the first and last lines:

```console
firecube ingest e2e_zarr \
    --input-data file:///data/products/in0 \
    --target file:///data/products/s.zarr \
    --product-name demo \
    --storage-type local \
    --storage-driver fsspec \
    --write-mode direct
```

```json
{
  "plugin": "e2e_zarr",
  "output_format": "zarr",
  "stored_at": "/data/products/s.zarr",
  ...
  "run_id": "e2e_zarr-host-587aa2252fa94f248798b95b741bb1e1",
  "product": "demo"
}
```

An `s3://` target names S3 or S3-compatible object storage. The credentials, the endpoint and the region come from the environment or the configuration. [Configure S3 Access](../operations/s3-access.md) shows the procedure. The [Configuration Reference](../reference/config.md) lists the keys.

This command is a sketch with placeholders. It was not run against a bucket. It differs from the local one in the target, the storage type and the write mode. Replace `bucket` with your bucket and `<plugin>` with your plugin:

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target s3://bucket/products/demo.zarr \
  --product-name demo \
  --storage-type s3 \
  --storage-driver fsspec \
  --write-mode staged
```

## Driver Choice

Use `fsspec`, the default, when you need broad local and S3 support. It covers Parquet and DuckDB operations against remote storage.

Use `obstore` for supported Zarr workloads when you want the optional Rust-backed S3 path. Read [Driver Limits](../reference/storage-drivers.md#driver-limits) before you choose it for a production run.

The driver applies to the whole run. Product data and control-plane records use the same storage backend.

## Write Mode Choice

With `direct`, workers write to the final product target. This suits local output and workflows where the final storage is the right commit point.

With `staged`, Firecube writes to a local workspace first. It then copies or uploads the result to the final target. This suits runs where temporary local writes are faster or safer than writes to the final store.

A staged run uses a local workspace. The plugin options `--option workspace=/fast-ssd/firecube-work` and `--option cleanup_workspace=true` set its behaviour.

## Product State Placement

The product root holds the data store and the `.firecube/` directory. Firecube resumes, inspects and recovers a product only while both stay together. See [Control Plane (ChunkManager)](control-plane.md#why-the-control-plane-lives-beside-the-data) for the reasons.

## Next Steps

- **Task:** [Run Ingestion](../quickstart/ingestion.md) runs one local ingestion.
- **Task:** [Configure S3 Access](../operations/s3-access.md) sets credentials and runs against S3.
- **Next concept:** [Control Plane (ChunkManager)](control-plane.md) shows what `.firecube/` records.
- **Next concept:** [Configuration Model](configuration.md) explains which source wins when two sources set a value.
- **Reference:** [Storage Drivers](../reference/storage-drivers.md) lists the driver values and capabilities.
