# Preallocate A Product

Operators use this task to create the shared schema of a Zarr product before any worker starts. After it, the product holds every declared array and a recorded resolved index.

## Before You Begin

- Use a plugin that subclasses [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor]. Its time axis must have a fixed number of slots. See [Declare The Schema And Index](../../guides/plugins/direct-zarr.md#implement-the-plugin).
- Choose the chunk or shard shape of every array first. A written array keeps its layout. See [Configure Zarr Chunking](../../guides/plugins/configure-zarr-chunking.md).
- Stop every maintenance command of the product. The command refuses to run while one holds the exclusive claim.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. Use your own plugin instead of `my_plugin`, one that declares `index_spec()` with a time axis. The output comes from an example run. On S3, substitute your target URI.

## Step 1: Preview The Preallocation

!!! warning "A dry run ignores the maintenance claim"
    Stop every maintenance command of the product before step 2.

Add `--dry-run` to preview the arrays. The first line is the resolved index. Each group line names its window and its coordinate policy. The preview leaves the store unchanged.

=== "CLI"

    ```bash
    firecube zarr preallocate my_plugin \
      --target "file://${PWD}/out/cube.zarr" \
      --product-name my_product \
      --write-mode direct \
      --dry-run
    ```

    ```text
    {"identity_hash":"7a98a1f62a8088fd97b034e737020fc53963107d1ad40c2f1a4c5ddd13dee485","index":{"groups":{"data":{"kind":"regular_time","params":{"cadence_s":1,"epoch":"2024-01-01T00:00:00Z","mode":"exact"},"size":1000}},"name":"my_plugin_index_v1","schema_version":"v1"},"recorded_at":"dry-run","recorded_by_run_id":"dry-run","schema_version":"v1"}
    group data: window [0, 1000); policy=grid; items_in_window=1000; first=2024-01-01T00:00:00; last=2024-01-01T00:16:39; would write nominal grid values and stamp firecube_preallocated
    ```

=== "Python"

    {{ python_example("ProductZarr.preallocate", "preview") }}

## Step 2: Preallocate The Product

Run the command without `--dry-run`. The command records the product label from `--product-name`. It is idempotent when the existing arrays match the declared schema.

If the plugin declares engine-owned arrays or an observed time axis, add `--input-data <source URI>`. See [Declare Engine-Owned Arrays](../../guides/plugins/declare-engine-owned-arrays.md) and [`TimeAxis.observed`][firecube.plugin_sdk.TimeAxis.observed]. A plugin with an observed time axis also takes the window of slots with `--slot-start` and `--slot-end`.

=== "CLI"

    ```bash
    firecube zarr preallocate my_plugin \
      --target "file://${PWD}/out/cube.zarr" \
      --product-name my_product \
      --write-mode direct
    ```

    ```text
    resolved index: created
    array data/data: created
    array data/lat: created
    array data/timestamp: created (regular coord materialization)
    {
      "status": "ok",
      "plugin": "my_plugin",
      "product": "my_product",
      "target": "file:///tmp/firecube-docs/out/cube.zarr",
      "groups": {
        "data": 1000
      }
    }
    ```

=== "Python"

    {{ python_example("ProductZarr.preallocate", "run") }}

## Step 3: Verify The Run

List the runs of the product. The run `preallocate:<id>` must have the status `complete`.

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Scope
    --------------------------------------------------------------------------------------
    preallocate:e01d4740c08d400f         complete   active   2     3      [0,1000)
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-preallocate-runs") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `engine-owned arrays [...] take their values from inspect_item on every source item; pass --input-data` (exit 2) | The plugin declares engine-owned arrays, and the command has no source. | Add `--input-data <source URI>`. |
| `engine-owned arrays [...] are not materialized in the target` (from a worker) | The preallocation did not write the arrays, or it stopped early. | Run the command again with `--input-data <source URI>` before you start workers. |
| `Product label '...' is refused: the product at ... records the label '...'` (exit 2) | The target records another label than the one you gave. | Give the recorded label, or choose another target. |
| `plugin declares incompatible resolved index` (exit 1) | The stored index differs from the index of the plugin. The message lists each field that differs. | Use the plugin that created the product, or choose another target. |
| `Plugin '...' does not support slot-range parallelism` | The plugin is not a [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor]. | Choose a plugin that subclasses it. |
| The command exits 1 and names the owner of the exclusive maintenance claim. | A maintenance command holds the claim. | Wait for the command to end. Then run step 2 again. |

## What's Next

- **Next task:** [Plan Slot Ranges](plan-slot-ranges.md) gives each worker one range of the preallocated product.
- **Task:** [Fix A Refused Slot Range](fix-refused-slot-range.md) finds a refusal message and its action.
- **Concept:** [How Parallel Writes Stay Safe](../../concepts/parallel-writes/index.md) explains why disjoint ranges are safe.
- **Reference:** [`firecube zarr preallocate`](../../reference/cli.md) lists every option.
