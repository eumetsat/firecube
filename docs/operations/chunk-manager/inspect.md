# Inspect ChunkManager State

Use inspection commands before recovery or cleanup. They do not change product
state.

## List Records

Pass the product URI through `--target` for every command on this page. This
binds the command directly to the product without a storage configuration.

List the records Firecube tracks for a product:

```bash
firecube chunks list --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output resembles:

```text
Product    Key                                                          Type   Size (MB)  Date                Meta
------------------------------------------------------------------------------------------------------------------------------------------------------
MY_PRODUCT span_direct_zarr_capable_test_plugin-host-01ad6e032387414... span   0.0        2026-11-06 20:45:40 {"plugin":"direct_zarr_capable_test_p...
MY_PRODUCT span_direct_zarr_capable_test_plugin-host-01ad6e032387414... span   0.0        2026-11-06 20:45:39 {"plugin":"direct_zarr_capable_test_p...

Summary: 2 chunks, 0.0 MB total
```

Include span coverage:

```bash
firecube chunks list --target "file:///data/products/MY_PRODUCT.zarr" --include-span
```

Expected output adds a `Span` column:

```text
Product    Key                                                          Type   Size (MB)  Date                Meta                                     Span
----------------------------------------------------------------------------------------------------------------------------------------------------------
MY_PRODUCT span_direct_zarr_capable_test_plugin-host-01ad6e032387414... span   0.0        2026-11-06 20:45:40 {"plugin":"direct_zarr_capable_test_p... 100
MY_PRODUCT span_direct_zarr_capable_test_plugin-host-01ad6e032387414... span   0.0        2026-11-06 20:45:39 {"plugin":"direct_zarr_capable_test_p... 100
```

Use JSON for scripts:

```bash
firecube chunks list \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --type span \
  --format json
```

Expected output includes the product, key, type, size, timestamp, manifest URI, and metadata:

```json
[
  {
    "product": "MY_PRODUCT",
    "key": "span_direct_zarr_capable_test_plugin-host-01ad6e032387414aba42a352d9672c30_direct_zarr_capable_test_plugin_batch_0001_data",
    "type": "span",
    "size": 0,
    "size_mb": 0.0,
    "timestamp": 1793994340.0668755,
    "datetime": "2026-11-06T20:45:40.066875",
    "manifest": "file:///data/products/MY_PRODUCT.zarr/.firecube",
    "meta": {
      "plugin": "direct_zarr_capable_test_plugin",
      "run_id": "direct_zarr_capable_test_plugin-host-01ad6e032387414aba42a352d9672c30",
      "group": "data",
      "batch_id": "direct_zarr_capable_test_plugin_batch_0001"
    }
  },
  {
    "product": "MY_PRODUCT",
    "key": "span_direct_zarr_capable_test_plugin-host-01ad6e032387414aba42a352d9672c30_direct_zarr_capable_test_plugin_batch_0000_data",
    "type": "span",
    "size": 0,
    "size_mb": 0.0,
    "timestamp": 1793994339.7711987,
    "datetime": "2026-11-06T20:45:39.771199",
    "manifest": "file:///data/products/MY_PRODUCT.zarr/.firecube",
    "meta": {
      "plugin": "direct_zarr_capable_test_plugin",
      "run_id": "direct_zarr_capable_test_plugin-host-01ad6e032387414aba42a352d9672c30",
      "group": "data",
      "batch_id": "direct_zarr_capable_test_plugin_batch_0000"
    }
  }
]
```

## Filter By Coverage

Use `--time-range` when span records include `time_min` and `time_max` metadata:

```bash
firecube chunks list \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --type span \
  --time-range 2024-03-15T00:00:00:2024-03-15T23:59:59
```

`--time-range` uses overlap semantics. A span is included when its time window
intersects the query window.

## List Runs

```bash
firecube chunks runs list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output resembles:

```text
Run ID                               Status     State    Parts Events
--------------------------------------------------------------------------------
direct_zarr_capable_test_plugin-host-01ad6e032387414aba42a352d9672c30 complete   active   2     5
```

Filter by status:

```bash
firecube chunks runs list \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --status complete \
  --format json
```

Expected output resembles:

```json
[
  {
    "product": "MY_PRODUCT",
    "run_id": "direct_zarr_capable_test_plugin-host-01ad6e032387414aba42a352d9672c30",
    "status": "complete",
    "started_at": 1793994339.4308076,
    "updated_at": 1793994340.0695274,
    "completed_at": 1793994340.0695274,
    "slot_range": null,
    "slot_group": null,
    "events": 5,
    "parts": 2,
    "stale": false,
    "error": null,
    "timestamps_skipped": 0
  }
]
```

## List Claims

```bash
firecube chunks claims list --target "file:///data/products/MY_PRODUCT.zarr"
```

If no writer currently owns a write domain, expected output is:

```text
No claims found.
```

When a claim exists, output resembles:

```text
Product                  State    Owner                    Domain
--------------------------------------------------------------------------------------------
MY_PRODUCT               active   run-123:F024             MY_PRODUCT:zarr_region:F024
```

## Check The Checkpoint Status

```bash
firecube chunks compact status --target "file:///data/products/MY_PRODUCT.zarr"
```

If no checkpoint exists:

```text
No checkpoint found for MY_PRODUCT
```

If a checkpoint exists, expected output resembles:

```text
Product:    MY_PRODUCT
Checkpoint: 1
Head:       1
Tail:       0
Age:        33s
Manifest:   file:///data/products/MY_PRODUCT.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000001.json
```

`Tail` is the number of ledger entries after the checkpoint.

Use JSON for automation:

```bash
firecube chunks compact status \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --format json
```

## Next Steps

- **[Recover Runs And Claims](recover.md)** — recover when a run or claim blocks ingestion
- **[Delete And Reingest](delete.md)** — remove data identified by inspection output
- **[Checkpoint](compact.md)** — write a missing or damaged checkpoint again
