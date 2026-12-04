# Validate A Zarr Group

Operators use this task to validate one group of a Zarr product. After it, you can read the report of `firecube zarr validate` and bound the cost of the scan.

The command reads only. It covers the shapes, the data types, the chunk grid and the required markers of the group.

## Before You Begin

- Pass the product URI with `--target` and the group path with `--group`.
- If the product is on S3, configure the credentials first. See [Configure S3 Access](../s3-access.md).
- The CLI command needs no product label. In Python, pass `require_label=False` to [`open_product`][firecube.open_product] for a product without a label.
- If the product has neither a `firecube_timestamp_state` array nor a marked time coordinate, pass `--time-dim`. See Failure Recovery.
- Install `jq` for step 2.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. They validate the group `default` of the cube `out/quickstart_plugin_out.zarr` from [Run Ingestion](../../getting-started/learn/run-an-ingest.md). On S3, substitute your target URI.

## Step 1: Validate The Group

The report is JSON on standard output. The command writes one INFO line to standard error. The group is valid when `is_valid` is `true`. The command then exits 0.

=== "CLI"

    ```bash
    firecube zarr validate \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --group default
    echo "exit code: $?"
    ```

    ```text
    {"asctime":"2026-12-04T11:04:08Z","hostname":"worker-1","process":3771914,"thread":264686557849376,"name":"firecube.core.zarr.validation","filename":"validation.py","lineno":984,"level":"INFO","trace_id":"","span_id":"","message":"No explicit time dimension name provided; auto-detecting from stored Zarr metadata"}
    {
      "product": "quickstart_plugin_out.zarr",
      "group": "default",
      "shape": [],
      "chunk_shape": [],
      "expected_chunks": {
        "default/firecube_timestamp_state:timestamp": 1,
        "default/humidity_pct:timestamp": 1,
        "default/humidity_pct:latitude": 1,
        "default/humidity_pct:longitude": 1,
        "default/temperature_c:timestamp": 1,
        "default/temperature_c:latitude": 1,
        "default/temperature_c:longitude": 1,
        "default/timestamp:timestamp": 1
      },
      "max_indices": {
        "default/firecube_timestamp_state:timestamp": 0,
        "default/humidity_pct:timestamp": 0,
        "default/humidity_pct:latitude": 0,
        "default/humidity_pct:longitude": 0,
        "default/temperature_c:timestamp": 0,
        "default/temperature_c:latitude": 0,
        "default/temperature_c:longitude": 0,
        "default/timestamp:timestamp": 0
      },
      "extra_chunks": [],
      "budget_exceeded": false,
      "chunks_processed": 0,
      "arrays_checked": [
        "default/firecube_timestamp_state",
        "default/humidity_pct",
        "default/temperature_c",
        "default/timestamp"
      ],
      "absent_chunk_indices": {
        "default/firecube_timestamp_state": [],
        "default/humidity_pct": [],
        "default/temperature_c": [],
        "default/timestamp": []
      },
      "info_notes": [],
      "validity_issues": [],
      "static_marker_failures": [],
      "is_valid": true
    }
    exit code: 0
    ```

=== "Python"

    {{ python_example("ProductZarr.validate", "validate") }}

Three fields need a decision from you. The field `validity_issues` lists the problems of the time coordinate, the state array and the array lengths. The field `static_marker_failures` lists the static arrays that lack the `firecube_static_written` marker. The field `info_notes` explains each skipped step.

## Step 2: Bound The Cost

A store with many chunks makes the scan slow. Set a budget for the chunk scan of each array. The option `--max-chunks` caps the chunks that the command counts in one array. The option `--timeout` caps the seconds of one array. Both options have no default.

=== "CLI"

    ```bash
    firecube zarr validate \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --group default \
      --max-chunks 1 \
      2>/dev/null | jq '{budget_exceeded, chunks_processed, is_valid}'
    ```

    ```text
    {
      "budget_exceeded": true,
      "chunks_processed": 4,
      "is_valid": true
    }
    ```

=== "Python"

    {{ python_example("ProductZarr.validate", "validate-bounded") }}

The field `budget_exceeded` is `true`, and the command returns a partial report. The budget does not limit the whole run. The command reads the whole time coordinate and the state array first. It lists the chunk keys of each array.

## Step 3: Fail On An Exceeded Budget

If the command gates a CI job, pass `--on-timeout fail`. The default is `warn`. A budget that runs out then ends the command with a `TimeoutError` and exit 70.

=== "CLI"

    ```bash
    firecube zarr validate \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --group default \
      --max-chunks 1 \
      --on-timeout fail
    echo "exit code: $?"
    ```

    ```text
    {"asctime":"2026-12-04T11:04:09Z","hostname":"worker-1","process":3772009,"thread":266680635729696,"name":"firecube.core.zarr.validation","filename":"validation.py","lineno":984,"level":"INFO","trace_id":"","span_id":"","message":"No explicit time dimension name provided; auto-detecting from stored Zarr metadata"}
    Error: TimeoutError: validate_group_with_fs budget exceeded: 1 chunks processed (max_chunks=1, timeout_s=None)
    Hint: rerun with --debug, or set FIRECUBE_DEBUG=1, to print the traceback.
    exit code: 70
    ```

=== "Python"

    {{ python_example("ProductZarr.validate", "validate-gate") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Group '<group>' not found in Zarr product.` (exit 1) | The group path does not exist in the product. | Pass a path that exists, such as `default`. |
| `Missing option '-g' / '--group'.` (exit 2) | The command has no group path. | Add `--group <path>`. |
| `Explicit time dimension name '<name>' contradicts stored state dimension '<stored>'.` (exit 1) | `--time-dim` names another dimension than the state array. | Omit `--time-dim`, or pass the stored name. |
| `no array of <group> was checked: no time dimension found` in `info_notes` (exit 1) | The product has no state array, and the command found no time dimension. | Add `--time-dim <name>`, for example `--time-dim time`. |
| `time coordinate <path>: missing` in `validity_issues` (exit 1) | The group has no time coordinate array. | Restore the product from an archive, or ingest it again. |
| `static_marker_failures` is not empty (exit 1) | A static array lacks the `firecube_static_written` marker. | After a parallel run, see [Write Static Arrays Once](../parallel-writes/write-static-arrays-once.md). |
| `TimeoutError: validate_group_with_fs budget exceeded` (exit 70) | A budget ran out with `--on-timeout fail`. | Raise the budget, or use `--on-timeout warn`. |

## What's Next

- **Next task:** [Compare Zarr Stores](compare.md) shows that two stores hold equivalent data.
- **Task:** [Run Parallel Zarr Writes](../parallel-writes/run.md) runs several workers against one product.
- **Concept:** [Slots](../../concepts/parallel-writes/slots.md) explains the static arrays of a parallel product.
- **Reference:** [`ZarrValidation`][firecube.ZarrValidation] lists every field of the report.
