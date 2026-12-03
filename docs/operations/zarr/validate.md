# Validate A Zarr Group

This page is for the operator of a finished or running Zarr product. After it, you can validate one group with `firecube zarr validate`, bound its cost, and read the report.

The command only reads. It validates dimension shapes, data types, chunk boundaries and the required metadata of the group. It prints a JSON report and exits 1 when the group is not valid.

## Validate One Group

Pass the product URI and the group path:

```bash
firecube zarr validate \
  --target file:///data/products/MY_PRODUCT.zarr \
  --group MY_GROUP
```

The command infers the storage type from the URI. Pass `--storage-type` and `--storage-driver` to override it. The command needs no product label.

## Bound The Cost

The command can be slow on a store with many chunks. Set a budget to limit the chunk scan of each array:

```bash
firecube zarr validate \
  --target file:///data/products/MY_PRODUCT.zarr \
  --group MY_GROUP \
  --max-chunks 10000 \
  --on-timeout warn
```

`--max-chunks` caps the chunks that the command counts in the scan of one array. `--timeout` caps the wall-clock seconds of the scan of one array. Both options have no default, so the scan has no budget until you pass one. The command starts the budget again for each array.

The budget does not limit the whole run. Before the scan, the command reads the whole time coordinate and the state array. It also lists the chunk keys of each array. A large budget does not shorten these steps.

`--on-timeout warn` is the default. It returns a partial report when a budget runs out. If the command gates a CI job or a post-ingest step, pass `--on-timeout fail`. The command then prints a `TimeoutError` and exits 70.

## Read The Report

The report is JSON on standard output. The log goes to standard error. Two fields need a decision from you.

`static_marker_failures` lists the static arrays that lack the `firecube_static_written` marker. An array is static when its first dimension is neither the time dimension nor `firecube_timestamp_state`. The command evaluates an array that you name with `--group`. It also evaluates each array that has the time dimension in another position than the first.

If the list is not empty after a parallel run, the worker of the static arrays did not finish. Run the slot range of that worker again. Then validate the group again.

`info_notes` holds messages that explain a skipped validation step. A note that names `--time-dim` means the command could not find the time dimension.

## Report Keys

The report has 15 keys. When the scan covers more than one array, the keys of `expected_chunks` and `max_indices` read `<array path>:<dimension>`. With one array, they are the dimension names.

| Key | Type | Value |
|---|---|---|
| `product` | string | The last part of the product URI. |
| `group` | string | The group path, without a leading or trailing slash. |
| `shape` | list of integers | The shape of the scanned array. The list is empty when the scan covers more than one array. |
| `chunk_shape` | list of integers | The chunk shape of the scanned array. The list is empty when the scan covers more than one array. |
| `expected_chunks` | object | The number of chunks that the shape implies, for each dimension. |
| `max_indices` | object | The highest chunk index found, for each dimension. The value is -1 when no chunk exists. |
| `extra_chunks` | list of strings | The chunk keys with an index outside the expected grid or with the wrong number of indices. |
| `budget_exceeded` | boolean | `true` when a budget ran out. The value is `false` when you pass no budget. |
| `chunks_processed` | integer | The chunks counted. The value is 0 when you pass no budget. |
| `arrays_checked` | list of strings | The paths of the arrays that have a time dimension and that the scan covers. |
| `absent_chunk_indices` | object | For each array in `arrays_checked`, the chunk indices along the time axis that have no chunk. |
| `info_notes` | list of strings | The notes about skipped steps. |
| `validity_issues` | list of strings | The problems of the time coordinate, the state array and the array lengths. Each one makes the report not valid. |
| `static_marker_failures` | list of objects | Each object has `array` and `reason`. The reason is `missing_or_false_static_marker`. |
| `is_valid` | boolean | `true` when the scan covered an array or the command evaluated a static array, and both problem lists are empty. |

The state array holds the states 1, 2 and 3. The state 0 is not valid.

## Exit Codes

| Exit | Meaning |
|---|---|
| 0 | The report is valid. |
| 1 | The report is not valid, the group does not exist, or `--time-dim` contradicts the stored state array. |
| 2 | An option is missing or wrong. |
| 70 | A budget ran out with `--on-timeout fail`. |

## Name The Time Dimension

The command finds the time dimension of a group in this order:

1. The `--time-dim` option, if you pass it.
2. The first dimension of the `firecube_timestamp_state` array.
3. The first dimension of a rank-1 array that carries the marker of a preallocated or coordinate-managed time coordinate.

If you pass `--time-dim` and the stored `firecube_timestamp_state` array names another dimension, the command refuses. An array whose first dimension is the time dimension, or `firecube_timestamp_state`, never needs the marker. A DirectZarr cube has no `firecube_timestamp_state` array, so the command uses the marker of its time coordinate.

A report that covers no array is not valid. The command exits 1 and the report carries a note that names `--time-dim`. Pass the time dimension of the plugin, for example `--time-dim time`.

## Next Steps

- **Next task:** [Compare Zarr Stores](compare.md) proves that two stores hold the same values.
- **Task:** [Inspect And Validate](inspect-and-validate.md) lists the read-only commands.
- **Task:** [Run Parallel Zarr Writes](../parallel-writes/run.md) plans and resumes slot-range ingestion.
- **Task:** [Tune Performance](../tune-performance.md) finds the slow phase of a run.
