# Operations

Use these pages to run coordinated write workflows and to inspect, recover,
clean up, archive, or restore Firecube products.

Operations commands work against a product URI:

```bash
firecube chunks list --target "file:///data/products/MY_PRODUCT.zarr"
```

For S3 products, use the full S3 URI:

```bash
firecube chunks list --target "s3://bucket/products/MY_PRODUCT.zarr"
```

## Preflight

Check the CLI surface before running destructive commands:

```bash
firecube chunks list --help
firecube archive create --help
```

A command with `--target` needs no storage configuration. A command with
`--all-products` scans the base path of the storage configuration. Set that path
for local products:

```bash
export FIRECUBE_STORAGE_TYPE=local
export FIRECUBE_STORAGE_DRIVER=fsspec
export FIRECUBE_TARGET_PATH=/data/products
```

For S3 products, configure the S3 storage settings and credentials described in
[Configuration Reference](../reference/config.md).

## Common Tasks

| Task | Start here |
|---|---|
| Ingest a product from a Python script | [Ingest A Product From Python](ingest-from-python.md) |
| Configure an S3-backed ingestion | [Configure S3 Access](s3-access.md) |
| Create an Intake catalog for a product | [Create an Intake Catalog](intake-catalog.md) |
| Run several workers against one Zarr group | [Run Parallel Zarr Writes](parallel-zarr-writes.md) |
| Inspect or rebuild the resolved-index record | [Inspect And Manage The Resolved Index](firecube-index.md) |
| Inspect product state | [Inspect ChunkManager State](chunk-manager/inspect.md) |
| Recover from a crashed run | [Recover Runs And Claims](chunk-manager/recover.md) |
| Delete stale data or reingest a range | [Delete And Reingest](chunk-manager/delete.md) |
| Check or rebuild the checkpoint | [Checkpoint](chunk-manager/compact.md) |
| Upgrade a Zarr v2 store to v3 | [Upgrade A Zarr v2 Store To v3](zarr-upgrade.md) |
| Rechunk a Zarr product | [Rechunk A Zarr Product](zarr-rechunk.md) |
| Compare two Zarr stores | [Compare Zarr Stores](zarr-compare.md) |
| Refresh the consolidated metadata of a Zarr product | [Refresh The Consolidated Metadata](zarr-metadata-consolidate.md) |
| Ingest from a STAC API | [Ingest From A STAC API](ingest-from-a-stac-api.md) |
| Fix a chunk ownership refusal | [Fix A Chunk Ownership Refusal](fix-chunk-ownership-refusal.md) |
| Change the metadata of a finished product, snapshot or release it | [Maintenance Operations](maintenance/index.md) |
| Create a portable `.zip` archive | [Create Archives](archive/create.md) |
| Inspect or validate an archive | [Inspect And Validate Archives](archive/inspect.md) |
| Restore an archive to Zarr | [Restore Archives](archive/restore.md) |

## Safety Rules

- Run dry-run commands first when available.
- Use `--yes-i-really-mean-it` only after the dry-run output matches what you
  intend to change.
- Use `--force` only for the specific commands where it is documented. It is an
  operational bypass, not a confirmation flag.
- Keep `.firecube/` with the product unless you are intentionally discarding
  Firecube run history and cleanup state.

## Next Steps

- **[Configure S3 Access](s3-access.md)**: configure and verify an S3-backed
  ingestion.
- **[Create an Intake Catalog](intake-catalog.md)**: expose an existing product
  through Intake.
- **[Run Parallel Zarr Writes](parallel-zarr-writes.md)**: preallocate, plan, and run slot workers.
- **[ChunkManager Operations](chunk-manager/index.md)**: operate the product-local `.firecube/` control plane.
- **[Archive Operations](archive/index.md)**: create, inspect, validate, or restore `.zip` archives and existing `.tgm` archives.
- **[ChunkManager Records](../concepts/chunk-management.md)**: understand the model before running commands.
