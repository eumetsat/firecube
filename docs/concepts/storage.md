# Product Storage

Users and operators who choose where Firecube writes a product learn here what each storage choice decides. After this page, you can say what the target, the driver and the write mode do.

A product lives in one place, and its target is a `file://` or `s3://` URI that names that place. The scheme gives the storage type, `local` or `s3`, and the driver is `fsspec` unless you set another. The data store and the `.firecube/` directory sit together under that root. See [Control Plane (ChunkManager)](control-plane.md) for the reason. The output format is a separate choice. A Zarr product and a Parquet product can both live on local disk or on S3-compatible storage.

## The Target

A `file://` URI names local disk, mounted storage or a shared filesystem. An `s3://` URI names S3 or S3-compatible object storage. The S3 credentials, the endpoint and the region come from the environment or from the configuration.

This command writes to a local target:

```bash
firecube ingest quickstart_plugin \
    --input-data "file://${PWD}/sample_data" \
    --target "file://${PWD}/out/product.zarr" \
    --write-mode staged
```

## The Driver

The driver is the filesystem implementation that reads and writes the product. The default `fsspec` supports local disk, S3 and Parquet work against remote storage. The optional driver `obstore` is Rust-backed and serves supported Zarr workloads.

One run uses one driver for the product data and for the control-plane records. The flag `--storage-driver` is optional. [Configuration Model](configuration.md) gives the order of the sources that select the driver. The limits of `obstore` are in [Storage Drivers](../reference/storage-drivers.md#driver-limits).

## The Write Mode

The write mode decides where the workers of an ingest write first. The flag `--write-mode` takes `direct` or `staged`. The flag is required.

<figure markdown="span">
  ![Two rows. Direct: workers write to the final target. Staged: workers write to a local workspace, and an upload then copies the result to the final target.](../assets/images/firecube-write-mode-light.svg#only-light){ width="860" }
  ![Two rows. Direct: workers write to the final target. Staged: workers write to a local workspace, and an upload then copies the result to the final target.](../assets/images/firecube-write-mode-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">A direct run writes once, to the target. A staged run writes to a workspace first and uploads after the pipeline ends.</figcaption>
</figure>

With `direct`, the workers write to the final target. This suits local output and stores where the target is the right place to commit.

With `staged`, the workers write to a local workspace. Firecube uploads the result to the target after the pipeline ends. This suits an S3 target when the round trips of direct writes dominate the run. A staged run needs local scratch space. The options `workspace` and `cleanup_workspace` set that space.

## What's Next

- **Task:** [Configure S3 Access](../operations/s3-access.md) sets the credentials for an `s3://` target.
- **Task:** [Control Workspace Cleanup](../operations/control-workspace-cleanup.md) sets the workspace of a staged run.
- **Next concept:** [Control Plane (ChunkManager)](control-plane.md) shows what `.firecube/` records.
- **Next concept:** [Configuration Model](configuration.md) explains which source wins when two sources set a value.
- **Reference:** [Storage Drivers](../reference/storage-drivers.md) lists the driver values and capabilities.
