# Speed Up Zarr Writes

Operators use this task to speed up the Zarr writes of an ingest run. After it, the batches match the chunks, and the arrays use shards.

## Before You Begin

- Measure the run first. The writes dominate when `non_cpu_wait_s` is high. See [Measure A Slow Run](measure-a-slow-run.md).
- Use a plugin that extends [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor]. The example plugin does.
- Use the 300 files of `big_data`. The script is in [Measure A Slow Run](measure-a-slow-run.md#before-you-begin).
- Change one setting at a time.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

## Step 1: Check The Alignment Of The Batches

A write is aligned when it begins on a chunk boundary and covers whole chunks. An unaligned write makes Zarr read and rewrite a chunk. The example sets a time chunk of 10 and a batch size of 7.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/unaligned.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_batch_size=7 \
      --option zarr_chunk_shape='{"timestamp": 10}' 2>job.log | jq "{unaligned_batches: .metrics.zarr.unaligned_batches, duration_total_s: .metrics.pipeline.duration_total_s}"
    ```

    ```text
    {
      "unaligned_batches": 42,
      "duration_total_s": 5.509288549423218
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "align-before") }}

Firecube also logs a warning that names the chunk length.

## Step 2: Align The Batch Size

Set `pipeline_batch_size` to a multiple of the chunk length. The count of unaligned batches drops to 0.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/aligned.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_batch_size=10 \
      --option zarr_chunk_shape='{"timestamp": 10}' 2>job.log | jq "{unaligned_batches: .metrics.zarr.unaligned_batches, duration_total_s: .metrics.pipeline.duration_total_s}"
    ```

    ```text
    {
      "unaligned_batches": 0,
      "duration_total_s": 3.350041151046753
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "align-after") }}

## Step 3: Record A Run With Small Chunks

A large grid with small chunks creates many small objects. The example sets chunks of 2 timestamps, 50 latitudes and 75 longitudes. The second command counts the files of one array.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/small-chunks.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_batch_size=10 \
      --option zarr_chunk_shape='{"timestamp": 2, "latitude": 50, "longitude": 75}' 2>job.log | jq "{bytes, duration_total_s: .metrics.pipeline.duration_total_s}"
    ```

    ```text
    {
      "bytes": 276056722,
      "duration_total_s": 8.772199630737305
    }
    ```

    ```bash
    find out/small-chunks.zarr/default/temperature_c -type f | wc -l
    ```

    ```text
    2401
    ```

=== "Python"

    {{ python_example("Product.ingest", "chunks-small") }}

    Count the files of the array:

    ```bash
    find out/small-chunks.zarr/default/temperature_c -type f | wc -l
    ```

    ```text
    2401
    ```

## Step 4: Shard The Arrays

Set `zarr_sharding` to `true`. Set `zarr_shard_shape` beside `zarr_chunk_shape`. A shard packs several chunks into one object.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/sharded.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_batch_size=10 \
      --option zarr_chunk_shape='{"timestamp": 2, "latitude": 50, "longitude": 75}' \
      --option zarr_sharding=true \
      --option zarr_shard_shape='{"timestamp": 10, "latitude": 200, "longitude": 300}' 2>job.log | jq "{bytes, duration_total_s: .metrics.pipeline.duration_total_s}"
    ```

    ```text
    {
      "bytes": 276137797,
      "duration_total_s": 5.14121413230896
    }
    ```

    ```bash
    find out/sharded.zarr/default/temperature_c -type f | wc -l
    ```

    ```text
    31
    ```

=== "Python"

    {{ python_example("Product.ingest", "shard") }}

    Count the files of the array:

    ```bash
    find out/sharded.zarr/default/temperature_c -type f | wc -l
    ```

    ```text
    31
    ```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `zarr_sharding=true requires zarr_shard_shape when zarr_chunk_shape is set` (exit 2) | The sharding configuration is incomplete. | Add `--option zarr_shard_shape=<json>`. |
| `Zarr write is unaligned with chunk layout` | A batch does not cover whole chunks. | Follow step 2. |
| `duration_total_s` does not fall after sharding | The store is local or the chunks are large. | Compare the file counts of both runs. Keep sharding when the count falls. |

## What's Next

- **Next task:** [Speed Up Staged Upload](speed-up-staged-upload.md) tunes the publish step of a staged run.
- **Concept:** [The Unit Write Buffer](../../concepts/output-formats/zarr/unit-write-buffer.md) explains when the buffer helps.
- **Reference:** [`ZarrTemplateConfig`][firecube.plugin_sdk.ZarrTemplateConfig] lists the defaults of the Zarr options.
- **Reference:** [Benchmarks](../../reference/benchmarks.md) lists measured workloads.
