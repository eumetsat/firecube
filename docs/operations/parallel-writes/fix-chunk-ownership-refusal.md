# Fix A Chunk Ownership Refusal

Operators use this tutorial to cause a chunk ownership refusal on a scratch store and fix it. Firecube refuses a slot range that splits a stored chunk. [Slots](../../concepts/parallel-writes/slots.md) explains the rule. For a refusal on your own product, see [Fix A Refused Slot Range](fix-refused-slot-range.md).

## Before You Begin

- Use a plugin that subclasses [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor]. The examples call it `my_plugin`.
- Install `jq`.

The outputs come from an example plugin. It declares the group `data` with 1000 slots and stores 100 slots in each chunk. Your numbers differ.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. The tutorial writes the scratch store `out/demo.zarr`.

## Step 1: Create A Store With Large Chunks

Preallocate the store. The command creates the arrays of the plugin schema.

=== "CLI"

    ```bash
    firecube zarr preallocate my_plugin \
      --target "file://${PWD}/out/demo.zarr" \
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
      "target": "file:///tmp/firecube-docs/out/demo.zarr",
      "groups": {
        "data": 1000
      }
    }
    ```

=== "Python"

    {{ python_example("ProductZarr.preallocate", "ownership-preallocate") }}

Read the chunk shape of the array `data`:

```bash
jq -c '.chunk_grid.configuration.chunk_shape' out/demo.zarr/data/data/zarr.json
```

```text
[100,10]
```

The first number is the time chunk. One chunk holds 100 slots, such as slots 0 to 99.

## Step 2: Plan Ranges That Fit

Ask Firecube for the slot ranges of the store. Each range is half open. The range `0 100` holds slots 0 to 99.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/demo.zarr" \
      --write-mode direct \
      --format table
    ```

    ```text
    group	slot_start	slot_end
    data	0	100
    data	100	200
    data	200	300
    data	300	400
    data	400	500
    data	500	600
    data	600	700
    data	700	800
    data	800	900
    data	900	1000
    ```

=== "Python"

    {{ python_example("ProductZarr.slots", "ownership-plan") }}

Each range covers exactly one chunk.

## Step 3: Cause The Refusal

Run a worker for slots 0 to 149. A second worker would take slots 150 to 199. Both workers would write the chunk of slots 100 to 199.

Firecube refuses the range with a [`ConfigurationError`][firecube.errors.ConfigurationError]. The command exits with 2.

=== "CLI"

    ```bash
    firecube ingest my_plugin \
      --target "file://${PWD}/out/demo.zarr" \
      --write-mode direct \
      --slot-start 0 \
      --slot-end 150 \
      --slot-group data 2> refusal.log
    echo $?
    grep '^Error' refusal.log
    ```

    ```text
    2
    Error: Group 'data' chunk_shapes=[(100, 10)]; slot range [0, 150) misaligned. Suggested aligned range: [0, 200)
    ```

=== "Python"

    {{ python_example("Product.ingest", "ownership-refusal") }}

The refusal comes before the worker writes. Check that the array holds no chunk:

```bash
find out/demo.zarr/data/data -type f | sort
```

```text
out/demo.zarr/data/data/zarr.json
```

Only the metadata of the array exists.

## Step 4: Run A Range That Fits

Run the first planned range. The worker writes the slots 0 to 99.

=== "CLI"

    ```bash
    firecube ingest my_plugin \
      --target "file://${PWD}/out/demo.zarr" \
      --write-mode direct \
      --slot-start 0 \
      --slot-end 100 \
      --slot-group data 2>/dev/null | jq -c '{files_processed: .metrics.pipeline.files_processed, batches_failed: .metrics.pipeline.batches_failed}'
    ```

    ```text
    {"files_processed":100,"batches_failed":0}
    ```

=== "Python"

    {{ python_example("Product.ingest", "ownership-run") }}

Check the store again:

```bash
find out/demo.zarr/data/data -type f | sort
```

```text
out/demo.zarr/data/data/c/0/0
out/demo.zarr/data/data/zarr.json
```

The worker wrote one chunk object. The range that fits writes a whole chunk.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Completed spans overlap new slot_range=…` (exit 1) | A completed run already covers the range. | Plan again with `firecube zarr slots`. Run a range that the plan lists. |
| `Existing entries for product … detected` (exit 1) | The command has no slot range, and the store holds data. | Add `--slot-start`, `--slot-end` and `--slot-group`. |
| `slot range […) misaligned` (exit 2) on your own product | The range splits a stored unit of your plugin. | Use the aligned range that the message names. See [Fix A Refused Slot Range](fix-refused-slot-range.md). |

## What's Next

- **Next task:** [Run Parallel Zarr Writes](run.md) runs the planned ranges against one store.
- **Task:** [Fix A Refused Slot Range](fix-refused-slot-range.md) finds the action for each refusal message.
- **Concept:** [Slots](../../concepts/parallel-writes/slots.md) explains why Firecube refuses a range that splits a chunk.
- **Task:** [Configure Zarr Chunking](../../guides/plugins/configure-zarr-chunking.md) chooses the chunk layout of a plugin.
- **Reference:** [`firecube zarr slots`](../../reference/cli.md) lists every option of the plan.

## Clean Up

Remove the scratch store and the log file:

```bash
rm -r out/demo.zarr refusal.log
```
