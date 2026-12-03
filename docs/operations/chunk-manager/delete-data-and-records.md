# Delete Records And Data

Use this page to delete the tracked records of a product, and the storage objects that they name, with `firecube chunks delete`. It is for operators who clean up one product or all products under a storage base. To delete the data that a span wrote, see [Delete Spans And Reingest A Range](delete.md).

```bash
PRODUCT_NAME="MY_PRODUCT"
```

## Preflight

Check the scope, the storage setup and the writers before you delete.

### Choose The Scope

Pass exactly one of `--target` and `--all-products`. A run with neither flag exits 2. A run with both flags exits 2 too. Both runs print `Provide exactly one of --target or --all-products.`

### Storage Setup For `--target`

The full URI locates the product and its storage objects. If you pass it to `--target`, `chunks delete` needs no storage type, no storage driver and no `[storage]` section. This holds for a dry run and a real run. A `[storage]` target path does not change where such a run deletes.

The URI does not supply S3 access. For an `s3://` product, make working credentials available through the normal credential chain of the default driver. Anonymous access is off. If you use a custom endpoint, set it in the storage configuration.

### Storage Setup For `--all-products`

`--all-products` scans the base location of the `[storage]` configuration. The run needs a storage type and a base. It needs no storage driver.

For local storage, set both values in the `[storage]` section of the configuration file:

```toml
[storage]
type = "local"
target_path = "/data/products"
```

The environment variables are an alternative:

```bash
export FIRECUBE_STORAGE_TYPE=local
export FIRECUBE_TARGET_PATH=/data/products
```

For S3 storage, set `type = "s3"` and `bucket` in the `[storage]` section.

If no base is set, the run exits 2 before it deletes or previews any record:

```text
--all-products scans the base URI of the [storage] configuration, and none is set. Define [storage] in config.toml, or pass --target.
```

A base without a storage type exits 2 too. The same holds for a storage type without a base.

The run prints the base on stderr and skips each product that records no label. In a shell with no terminal, a real run needs `--yes-i-really-mean-it`. Without the flag it exits 2.

### Stop The Writers

`chunks delete` refuses while any attempt marker exists under `.firecube/attempts/`. This includes the marker of an abandoned run. The marker of an ended run stays until the stale sweep clears it. See [A Marker Blocks The Deletion](delete.md#a-marker-blocks-the-deletion).

Check that no writer uses the product. Then inspect the tracked records:

```bash
firecube chunks list --target "file:///data/products/MY_PRODUCT.zarr" --include-span
```

## Delete Tracked Records And Storage

Preview first:

```bash
firecube chunks delete \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --dry-run
```

Expected output:

```text
DRY RUN - Would delete:
  Chunks: 2
  Products: MY_PRODUCT
Records without storage objects: 2 (their data stays in storage; use firecube chunks delete-span to delete span data)
```

Span, run and schema records have no storage objects of their own. `chunks delete` deletes these records and leaves the data they describe in place. To delete span data, use [`delete-span`](delete.md#delete-storage-chunks-from-spans).

If the dry run matches your intent, delete:

```bash
firecube chunks delete \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --yes-i-really-mean-it
```

Expected output:

```text
Deleted 2 chunks
Records without storage objects: 2 (their data stays in storage; use firecube chunks delete-span to delete span data)
```

Check the result:

```bash
firecube chunks list --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output:

```text
No chunks found matching criteria.
```

## Delete Records Only

Use `--manifest-only` when the storage data must stay and Firecube must forget the tracked records:

```bash
firecube chunks delete \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --manifest-only \
  --yes-i-really-mean-it
```

Expected output:

```text
Deleted 2 chunks
```

## Delete By Date Range

Preview a date range:

```bash
firecube chunks delete \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --range 2024-03-01,2024-03-02 \
  --dry-run
```

Delete it:

```bash
firecube chunks delete \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --range 2024-03-01,2024-03-02 \
  --yes-i-really-mean-it
```

`--start-date`, `--end-date` and `--range` filter by the timestamp of the record. To check the coverage of a span first, run `chunks list --include-span`.

To filter by the data time that each span covers, use `--time-range`:

```bash
firecube chunks delete \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --time-range 2024-03-01:2024-03-02 \
  --dry-run
```

`--time-range` selects spans whose data-time window overlaps the range. Use it when you know the data timestamps but not the timestamps of the records.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `--all-products scans the base URI of the [storage] configuration, and none is set.` (exit 2) | The run has `--all-products` and the configuration names no base. | Set a storage type and a base. See [Storage Setup For `--all-products`](#storage-setup-for-all-products). Or pass `--target <product URI>`. |
| `Provide exactly one of --target or --all-products.` (exit 2) | The run has neither flag, or both. | Pass `--target <product URI>` or `--all-products`. |
| `Confirmation required: --all-products deletes across all products.` (exit 2) | The shell has no terminal and the run lacks `--yes-i-really-mean-it`. | Run a dry run first. Then add `--yes-i-really-mean-it`. |
| Access denied or no credentials for an `s3://` product | The URI does not supply S3 credentials. | Make credentials available to the default driver. Set the endpoint in the storage configuration if you use one. |
| `Cannot run ... for product ...` names a claim or a run | A writer owns a write domain, or an attempt marker exists. | Follow [A Marker Blocks The Deletion](delete.md#a-marker-blocks-the-deletion). Use [Recover Runs And Claims](recover.md) for a claim. |

## Next Steps

- **Task:** [Delete Spans And Reingest A Range](delete.md). Delete the data that a span wrote, or replace a range.
- **Task:** [Inspect ChunkManager State](inspect.md). Find records before deletion.
- **Next task:** [Checkpoint](compact.md). Write the checkpoint at once after cleanup.
