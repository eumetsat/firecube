# Product Storage

Read this page if you decide where Firecube writes a product, to learn which storage choices an ingest run makes. After it, you can choose the target, the driver and the write mode.

The output format is a separate choice. A Zarr or Parquet product can live on local disk or on S3-compatible object storage. The ingest flags select the place.

## What You Set On Ingest

Every ingest run sets the product target and the write mode explicitly:

- `-t/--target` is the full product URI, such as `file:///data/products/demo.zarr` or `s3://bucket/products/demo.zarr`.
- `--storage-type` optionally overrides the type that Firecube infers from the URI.
- `--storage-driver` optionally overrides the configuration, the environment or the `fsspec` default.
- `-w/--write-mode` selects the write strategy. It takes exactly `direct` or `staged`, and it is required.

Firecube rejects an explicit storage type that conflicts with the target URI. It never infers the write mode from the URI.

## Local And S3 Targets

A `file://` target names local disk, mounted storage or a shared filesystem. It is the simplest place to develop a plugin and to inspect a product with local Python tools. [Run Ingestion](../quickstart/ingestion.md) shows a local run.

An `s3://` target names S3 or S3-compatible object storage. The credentials, the endpoint and the region come from the environment or the configuration. [Configure S3 Access](../operations/s3-access.md) shows the procedure. The [Configuration Reference](../reference/config.md) lists the keys.

## Choose A Driver

Use `fsspec`, the default, when you need broad local and S3 support. It covers Parquet and DuckDB operations against remote storage.

Use `obstore` for supported Zarr workloads when you want the optional Rust-backed S3 path. Read [Driver Limits](../reference/storage-drivers.md#driver-limits) before you choose it for a production run.

The driver applies to the whole run. Product data and control-plane records use the same storage backend.

## Choose A Write Mode

With `direct`, workers write to the final product target. This suits local output and workflows where the final storage is the right commit point.

With `staged`, Firecube writes to a local workspace first. It then copies or uploads the result to the final target. This suits runs where temporary local writes are faster or safer than writes to the final store.

A staged run uses a local workspace. The plugin options `--option workspace=/fast-ssd/firecube-work` and `--option cleanup_workspace=true` set its behaviour.

## Keep Product State Together

The product root holds the data store and the `.firecube/` directory. Firecube resumes, inspects and recovers a product only while both stay together. See [What A Product Holds](control-plane.md#why-the-control-plane-lives-beside-the-data) for the reasons.

## Next Steps

- **[Run Ingestion](../quickstart/ingestion.md)**: run one local ingestion.
- **[Configure S3 Access](../operations/s3-access.md)**: set credentials and run against S3.
- **[Storage Drivers](../reference/storage-drivers.md)**: inspect driver values and capabilities.
- **[What A Product Holds](control-plane.md)**: see what `.firecube/` records.
