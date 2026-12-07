# Plan And Run A Rechunk

Operators use this task to choose a new layout and copy a finished Zarr product into it. After it, the output holds a verified copy of the source in the new layout.

## Before You Begin

- Prepare the source. See [Prepare A Source For A Rechunk](prepare-a-source.md).
- Stop every writer of the source and of the output.

The examples run in the directory of the learning path. They copy `out/quickstart_plugin_out.zarr` into `out/series.zarr`, with chunks of 2 time steps. On S3, substitute your target URI.

## Step 1: Choose The Layout And Preview The Plan

Add the layout options. Each applies to every array. An omitted option keeps the stored value, except the chunk key encoding and the shard index. The output stores the index at the end of the shard, with the codecs `bytes` and `crc32c`.

- `--chunks timestamp=2,latitude=2,longitude=3` sets the chunk size. Name every dimension of every array. A size is a count, `full` or hours such as `24h`. Hours need a regular time axis in the resolved index and a whole number of steps.
- `--shards timestamp=4,latitude=2,longitude=3` sets the shard size, a multiple of the chunk size. `--shards none` writes unsharded arrays.
- `--codec zstd:level=3` sets the codecs after `bytes`: `zstd`, `blosc` or `crc32c`. Repeat the option to build a chain. The chain replaces every stored codec. To keep an outer `crc32c`, repeat `--codec crc32c`.
- `--chunk-key-encoding` takes `default` or `v2`, with an optional separator such as `default:/` or `v2:.`.
- `--zarr-format 2` writes Zarr v2. See [Export A Zarr v2 Store](../export-zarr-v2.md).
- `--product-name` records another label for the output.

Add `--dry-run` to preview. A dry run leaves the store unchanged, takes no claim and creates no output.

=== "CLI"

    ```bash
    firecube zarr rechunk \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/out/series.zarr" \
      --chunks timestamp=2,latitude=2,longitude=3 \
      --dry-run
    ```

    ```text
    memory budget 2147483648 bytes, 4 workers
    source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb; 4 workers
    array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
    array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
    array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
    array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
    plan: 4 workers, memory budget 2147483648 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb
    expected RSS: plan figure; source-side read buffers of the store library are not included
    would create the output; nothing is written
    ```

=== "Python"

    {{ python_example("ProductZarr.rechunk", "preview") }}

Each `array` line gives the strategy, `units` (shards, or chunks of an unsharded array), `decodes`, `expected RSS` and `scratch`. The line `bytes read unknown` always appears, because the dry run does not hash the source. See [Rechunking](../../../concepts/zarr-products/rechunk.md) for the strategies.

## Step 2: Set Workers And Memory

`--workers` sets the writer threads. The default is 4. Unit `k` belongs to worker `k` modulo the worker count, and any worker count writes the same bytes. `--memory-budget` is a plan figure, not a process limit. The default is `2GiB`. A new budget can change the strategy. Preview again after each change. Keep both values for a resume.

=== "CLI"

    ```bash
    firecube zarr rechunk \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/out/series.zarr" \
      --chunks timestamp=2,latitude=2,longitude=3 \
      --workers 2 \
      --memory-budget 512MiB \
      --dry-run
    ```

    ```text
    memory budget 536870912 bytes, 2 workers
    source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb; 2 workers
    array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
    array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
    array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
    array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
    plan: 2 workers, memory budget 536870912 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb
    expected RSS: plan figure; source-side read buffers of the store library are not included
    would create the output; nothing is written
    ```

=== "Python"

    {{ python_example("ProductZarr.rechunk", "preview-workers") }}

## Step 3: Run The Copy

Run the command without `--dry-run`. The run id and the snapshot vary.

=== "CLI"

    ```bash
    firecube zarr rechunk \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/out/series.zarr" \
      --chunks timestamp=2,latitude=2,longitude=3
    ```

    ```text
    memory budget 2147483648 bytes, 4 workers
    source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb; 4 workers
    array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
    array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
    array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
    array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
    plan: 4 workers, memory budget 2147483648 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb
    expected RSS: plan figure; source-side read buffers of the store library are not included
    copied array default/firecube_timestamp_state: 2 units, band_pull
    copied array default/humidity_pct: 2 units, band_pull
    copied array default/latitude: 1 units, direct_pull
    copied array default/longitude: 1 units, direct_pull
    copied array default/temperature_c: 2 units, band_pull
    copied array default/timestamp: 2 units, band_pull
    wrote 8 of 8 documents, the root last
    verified: the output equals the source bit for bit on 6 arrays
    verified: the source matches snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3
    after snapshot 60bace8d5458b67ac440722812559d2749c238e63765d1945b6f38c2ee762109
    completeness record .firecube/runs/rechunked-69d01a86-5efb-447b-b224-91ecffca3d4e/plan.json
    rechunked quickstart_plugin into file:///tmp/firecube-docs/out/series.zarr in run rechunk-69d01a86-5efb-447b-b224-91ecffca3d4e
    ```

=== "Python"

    {{ python_example("ProductZarr.rechunk", "run") }}

The line `verified: the source matches snapshot …` shows that the source did not change during the copy. The line `completeness record …` shows that the copy is finished.

## Step 4: Run The Command Again

If the output already holds the copy, the command reports it, exits 0 and leaves the store unchanged. Add `--format json` to read the result in a script. The JSON begins with these lines:

=== "CLI"

    ```bash
    firecube zarr rechunk \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/out/series.zarr" \
      --chunks timestamp=2,latitude=2,longitude=3 \
      --format json
    ```

    ```text
    memory budget 2147483648 bytes, 4 workers
    source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb; 4 workers
    output file:///tmp/firecube-docs/out/series.zarr already holds this copy
    {
      "after_snapshot": "60bace8d5458b67ac440722812559d2749c238e63765d1945b6f38c2ee762109",
      "completeness_record": ".firecube/runs/rechunked-69d01a86-5efb-447b-b224-91ecffca3d4e/plan.json",
      "guarantee": "inventory",
      "layout_digest": "sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb",
      "outcome": "already-complete",
      "output": "file:///tmp/firecube-docs/out/series.zarr",
      "plan": {
        "amplification": 1.0,
    ```

=== "Python"

    {{ python_example("ProductZarr.rechunk", "run-again") }}

`outcome` is `rechunked`, `already-complete` or `dry-run`. `guarantee` is `inventory` when a snapshot pins the source and `versions` when a release does.

## Failure Recovery

A refusal before the first write leaves both stores as they were. For refusals about the source, the pin and the output place, see [Prepare A Source For A Rechunk](prepare-a-source.md#failure-recovery) and [Rechunk Gates](../../../concepts/zarr-products/rechunk-gates.md). For a stopped run, see [Resume A Rechunk](resume.md#failure-recovery). For a failed comparison, see [Verify A Rechunked Product](verify.md#failure-recovery).

| Symptom | Meaning | Recovery |
|---|---|---|
| `needs at least … bytes of buffers` (exit 2) | The memory budget is too small. | Raise `--memory-budget` or lower `--workers`. |
| `declare no size for dimensions` or `has no dimension names` (exit 2) | A size omits a dimension, or an array has no dimension names. | Name every dimension. Without names, omit `--chunks` and the shard sizes. |
| `each shard must be a multiple of its chunk` or `Invalid value for --chunks` or `--chunk-key-encoding` (exit 2) | A size or an encoding is malformed. | Use positive counts, `full` or hours. Use `/` or `.` as the separator. |
| `need a regular, described time axis` or `are not a whole number of … s steps` (exit 2) | The hours do not fit the axis. | Give a step count. |
| `are outside bytes, zstd, blosc and crc32c` or `after sharding_indexed need shards` (exit 2) | `--codec` names another codec, or `--shards none` meets codecs after `sharding_indexed`. | Use `zstd`, `blosc` or `crc32c`. Leave out `--shards none`, or declare the chain with `--codec`. |
| `admits numeric, datetime and fixed-width string dtypes only` (exit 2) | An array holds a refused type: variable-length strings, objects, structured values, complex values or a datetime without a unit. | Firecube cannot rechunk this product as it is. |
| The output holds fewer chunk objects than the source | A rechunk stores no unit whose cells all equal the fill value. | No action. The comparison proves the values equal. |

## What's Next

- **Next task:** [Verify A Rechunked Product](verify.md) proves that the output equals the source.
- **Task:** [Resume A Rechunk](resume.md) finishes a copy that stopped.
- **Task:** [Export A Zarr v2 Store](../export-zarr-v2.md) writes the output as Zarr v2.

