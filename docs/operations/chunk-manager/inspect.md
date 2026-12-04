# Inspect ChunkManager State

This page is for operators who must see the state of a product before recovery or cleanup. After it, you can list records, runs, claims and the checkpoint. The commands do not change product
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

On a store with a non-Gregorian calendar, `--time-range` can exit with an error that names a span whose bounds are not Gregorian dates.

## Include Replaced Spans

By default, `chunks list` shows the current state from completed runs only. Add `--include-replaced` to list every recorded span. This includes replaced spans and the spans of failed runs:

```bash
firecube chunks list \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --include-replaced
```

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

The `Status` column shows one of five values: `started`, `complete`, `failed`, `abandoned` or `damaged`. The `State` column shows `stale` for an old `started` run and `-` for a damaged run. It shows `active` for every other run. See [Runs, Claims And Staleness](../../concepts/runs-and-claims.md) for the meaning.

A `damaged` run has a record that Firecube cannot read. The line below its row names the reason. See [Abandon A Damaged Run](../recover/abandon-a-damaged-run.md).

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

If no writer owns a write domain, expected output is:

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

Run `firecube chunks compact status --target <uri>` to read the checkpoint, the head of the ledger and the tail. See [Check The Checkpoint Status](compact.md#check-the-checkpoint-status) for the command, the output and the JSON keys.

## Next Steps

- **Next task:** [Recover Runs And Claims](recover.md). Recover when a run or claim blocks ingestion.
- **Next task:** [Abandon A Damaged Run](../recover/abandon-a-damaged-run.md). Abandon a run with the status `damaged`.
- **Next task:** [Delete Records And Data](delete-data-and-records.md). Delete records identified by inspection output.
- **Task:** [Delete Spans And Reingest A Range](delete.md). Delete the data of a span.
- **Task:** [Checkpoint](compact.md). Write a missing or damaged checkpoint again.
