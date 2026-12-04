# Tune Performance

This page is for the operator of a slow or memory-hungry ingest run. After it, you can find the phase that dominates the run and change the setting that matches it.

Firecube tuning is straightforward once you know where the time goes: preprocessing, writes, staged upload or memory. For the concurrency models, see [Write Domains](../concepts/parallel-writes/write-domains.md). For measured workloads, see [Benchmarks](../reference/benchmarks.md). The defaults of every option are in the [`EngineConfig` reference](../reference/config.md#engineconfig).

<figure markdown="span">
  ![Firecube performance phases: source files, preprocessing, writes, optional staged upload, and metrics.](../assets/images/firecube-performance-bottlenecks.svg){ width="860" }
  <figcaption markdown="span">Tune the phase that dominates the run. More workers only help when they target the bottleneck.</figcaption>
</figure>

## Measure First

Run a representative source window. Then compare these values:

- total run duration;
- pipeline duration;
- staged upload duration;
- non-CPU wait time;
- files processed;
- storage errors;
- failed batches.

Firecube pushes these as end-of-run metrics when a Pushgateway is configured. The [Metrics](../concepts/observability/metrics.md) page gives the model. The [Observability Reference](../reference/observability.md) lists the metric names.

Change one setting at a time. If batch size, worker count, compression, storage and sharding change together, the result does not show which change helped.

## Benchmark Your Own Product

Start with one representative day or one bounded source window. Record these values for each run:

- source file count and total input size
- output format and write mode
- storage type and driver of the product URI
- `pipeline_batch_size`, `pipeline_workers` and `upload_workers`
- Zarr sharding, compression and staged-write settings
- pipeline duration, upload duration and total duration
- failed batches and storage errors

Change one setting and run again. Compare your numbers with the workloads on [Benchmarks](../reference/benchmarks.md).

## If Preprocessing Is Slow

Preprocessing includes source discovery, parsing, decompression, transformation and the shaping of batches before the write step.

Use pipeline workers when this phase dominates:

```bash
--option pipeline_workers=4
```

The value 2 or more runs the parallel pipeline. The default 1 runs batches one after another.

Raise the worker count in small steps. If CPU use is already high, more workers can add contention and no throughput. If memory grows too much, lower `pipeline_batch_size` or the worker count. The default of `pipeline_batch_size` is 10.

## If Zarr Writes Are Slow

For `GenericZarrIngestor`, more `pipeline_workers` do not make one append writer concurrent. [Write Domains](../concepts/parallel-writes/write-domains.md) explains which write domains run concurrently.

Start with these checks:

- Align `pipeline_batch_size` with the Zarr time chunk size.
- Use `--write-mode staged` when per-chunk round trips dominate S3 direct writes and you have enough local scratch space.
- Use Zarr sharding when a large grid creates many small objects. `zarr_sharding=true` requires `zarr_shard_shape` when `zarr_chunk_shape` is set. Firecube checks this at configuration time.
- Disable compression when CPU is the bottleneck. Enable it when upload size is the bottleneck.
- Set `dask_scheduler=synchronous` when pipeline workers are active. Dask then adds no competing thread pool.
- Set `zarr_unit_write_buffer=true` when a sharded layout on S3 rewrites a whole shard for every piece written into it.

The unit write buffer raises the memory of each process. Its [limits](../concepts/output-formats/zarr/unit-write-buffer.md#limits) name the writes and codecs that it supports. The memory it needs is measured in [Benchmarks](../reference/benchmarks.md#unit-write-buffer-sharded-s3).

For the Zarr product model, see [Zarr](../concepts/output-formats/zarr/index.md). For the same-group concurrency model, see [How Parallel Zarr Writes Stay Safe](../concepts/parallel-writes/index.md). To run that model, use [Run Parallel Zarr Writes](parallel-writes/run.md). For the buffer, see [The Unit Write Buffer](../concepts/output-formats/zarr/unit-write-buffer.md) and the notebook [Unit Write Buffer](../showcase/unit-write-buffer.ipynb).

## Parquet Tuning

If Parquet writes are slow, start with the file layout. Each batch writes an independent file. `GenericParquetIngestor` therefore gains from pipeline workers during preparation and during file writes.

Use larger batches when the run produces too many tiny files. The default writer applies no partition-column option and no row-group-size option. A plugin that needs them must override `output_relpath()` or `write_parquet()`. Measure the resulting reader behaviour.

## If Staged Upload Is Slow

Staged mode writes to a local workspace first. It uploads to the final target after the pipeline completes. If upload duration dominates, raise the upload parallelism before you change the pipeline workers:

```bash
--option upload_workers=8
```

Also check network bandwidth, object-store throttling, object count and the speed of the local workspace. For a large Zarr product, sharding reduces the object count and makes uploads less chatty.

## If Validation Is Slow

`firecube zarr validate` can be slow on a store with many chunks. Give it a chunk budget or a time budget. The steps are in [Bound The Cost](zarr/validate.md#bound-the-cost).

## If Memory Is Tight

Memory pressure comes from batch size, worker count, source decoding or compression. Reduce the in-flight work first:

- Lower `pipeline_batch_size`.
- Lower `pipeline_workers`.
- Avoid compression that you do not need when CPU and memory are tight.
- Use a fixed workspace path with enough disk when staged writes are on.

The unit write buffer raises the memory of each process. Read [If Zarr Writes Are Slow](#if-zarr-writes-are-slow) before you enable it.

Do not tune memory by guessing. Run a smaller source window and change one setting at a time.

## Common Starting Points

For a large gridded Zarr product on S3 with scratch space:

```bash
--write-mode staged \
--option dask_scheduler=synchronous \
--option zarr_sharding=true \
--option pipeline_batch_size=10 \
--option upload_workers=4
```

The values `pipeline_batch_size=10` and `upload_workers=4` are the defaults. The block names them to show the starting point.

For a sharded `DirectZarrIngestor` product on S3, written by several processes:

```bash
--write-mode direct \
--option zarr_unit_write_buffer=true \
--option zarr_region_write_concurrency=1
```

The measurements cover the direct write mode only. The memory per process rises. See [Unit Write Buffer, Sharded S3](../reference/benchmarks.md#unit-write-buffer-sharded-s3). The value `zarr_region_write_concurrency=1` is the default, and the buffer requires it.

For CPU-heavy source parsing:

```bash
--option pipeline_workers=4 \
--option pipeline_batch_size=40
```

For tabular Parquet output:

```bash
--option pipeline_workers=4 \
--option pipeline_batch_size=50
```

## Next Steps

- **Next task:** [Run In Production](run-in-production.md). Set up an unattended job.
- **Concept:** [Benchmarks](../reference/benchmarks.md). Compare measured workload profiles.
- **Concept:** [Write Domains](../concepts/parallel-writes/write-domains.md). Choose safe concurrency.
- **Concept:** [Metrics](../concepts/observability/metrics.md). Inspect timing and throughput signals.
- **Reference:** [Observability Reference](../reference/observability.md). Find metric names and environment variables.
