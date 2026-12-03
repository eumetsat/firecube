# How The Unit Write Buffer Works

This page is for plugin authors and operators who consider the unit write buffer. After it, you understand what the buffer saves, what it costs and where it stops.

The unit write buffer is an option of `DirectZarrIngestor`. It makes Firecube
write each complete stored unit once, instead of once for every piece of data
that falls into it.

<figure markdown="span">
  ![Without the buffer, three pieces make three read, merge and upload cycles on one stored unit. With the buffer, Firecube collects the pieces in memory and uploads the complete unit once.](../../../assets/images/firecube-unit-write-buffer.svg){ width="820" }
  <figcaption markdown="span">The same three pieces reach the same stored unit. The buffer changes how many times the unit travels. The stored unit is a shard when the array is sharded, else a chunk. The final store is the same in both cases.</figcaption>
</figure>

## Why Pieces Are Costly

[Chunk Ownership](chunk-ownership.md#stored-units) defines the stored
unit.

An object store replaces whole objects. A plugin writes data in pieces, for
example one channel or one block of rows. For each piece, Firecube reads the
stored unit back, merges the piece and uploads the whole unit again.

<figure markdown="span">
  ![Bars count the stored units of one run by how often each was written, without and with the buffer.](../../../assets/images/unit-write-buffer-writes-per-unit.png){ width="820" }
  <figcaption markdown="span">Writes per stored unit in one recorded run. The counts are in [Benchmarks](../../benchmarks.md#unit-write-buffer-sharded-s3).</figcaption>
</figure>

## Buffer Behaviour

With `zarr_unit_write_buffer=true`, Firecube collects the pieces of one stored
unit in memory. When the run has supplied every cell of the unit, Firecube
writes the complete unit once.

### Example: Turning The Buffer On

The buffer is a template option. The option list of a plugin names it. This
command lists the options of the test plugin `direct_zarr_capable_test_plugin`:

```bash
firecube ingest direct_zarr_capable_test_plugin --show-options
```

The `[Template Options]` section contains these lines, among others:

```text
  --option zarr_region_write_concurrency
  --option zarr_shard_shape
  --option zarr_sharding
  --option zarr_time_encoding
  --option zarr_unit_write_buffer
  --option zarr_write_empty_chunks
```

To turn the buffer on, add the option to the ingest command. The command
exits with status 0. The test plugin writes one-dimensional slices. These are
outside the [limits](#limits), so the run keeps the normal write path.

```bash
firecube ingest direct_zarr_capable_test_plugin \
  --input-data file:///data/products/in \
  --target file:///data/products/p.zarr \
  --product-name direct_zarr_capable_test_product \
  --write-mode direct \
  --option zarr_unit_write_buffer=true
```

Firecube builds the unit with Zarr itself. For each stored unit it creates a
scratch Zarr array in an in-memory Zarr store, the Zarr
[`MemoryStore`](https://zarr.readthedocs.io/en/stable/api/zarr/storage/#zarr.storage.MemoryStore).
The scratch array has the metadata and the codecs of the destination array.
Each piece goes into it with an ordinary Zarr array write. Zarr encodes the piece and builds the
shard, its index and the edge padding. When the unit is complete, Firecube
reads the finished object back from the memory store and uploads it once. This
is why the final store is byte-identical.

A unit that the run does not supply completely is written piece by piece, as
without the buffer. The final store is byte-identical with the option on or
off. The buffer works on one slot at a time. If the slot fails, Firecube
discards the held pieces.

## Why It Is Safe With Several Processes

The buffer replaces a whole stored unit. That is safe only when no other writer
changes the unit. A process that writes a slot window owns the whole stored
units of its window. Firecube refuses a window that covers a unit only partly,
so two processes never share a unit. The [parallel write model](parallel-writes.md)
explains this ownership.

## When It Helps

| Situation | Effect of the buffer | Why |
|---|---|---|
| Sharded layout on object storage, many pieces in each shard | Large saving | Each piece rewrote the whole shard. |
| Unsharded chunks that a plugin supplies in several pieces | Saving | Each piece rewrote the chunk. |
| Unsharded layout, each chunk written once | No change | Nothing was rewritten. |
| Fast local disk | Little or none | A rewrite costs little. |

The S3 workload on [Benchmarks](../../benchmarks.md#unit-write-buffer-sharded-s3) used a sharded layout. Its ratio is for that workload only.

<figure markdown="span">
  ![Recorded wall time of 12 processes and payload written to S3, with the buffer off and on.](../../../assets/images/unit-write-buffer-preview.png){ width="820" }
  <figcaption markdown="span">Wall time and payload written, with the buffer off and on. The figures are in [Benchmarks](../../benchmarks.md#unit-write-buffer-sharded-s3).</figcaption>
</figure>

## Memory Cost

The buffer trades memory for fewer writes. Each process holds the units of one
slot while it assembles them. The measured memory is in
[Benchmarks](../../benchmarks.md#unit-write-buffer-sharded-s3).

<figure markdown="span">
  ![Bars show peak memory per process, with the buffer off and on. One pair is for the processes that do not write the static grids. One pair is for the process that does.](../../../assets/images/unit-write-buffer-peak-memory.png){ width="820" }
  <figcaption markdown="span">Peak memory per process, with the buffer off and on. The figures are in [Benchmarks](../../benchmarks.md#unit-write-buffer-sharded-s3).</figcaption>
</figure>

## Limits

An array that fits no limit keeps the normal write path. The run still works
and the store is the same.

| Limit | Detail |
|---|---|
| Off by default | The option `zarr_unit_write_buffer` turns it on. |
| `zarr_region_write_concurrency` | Must be 1. Firecube refuses a higher value. |
| Write kind | Region writes of rank 3 or more. |
| Stored unit | One slot deep. |
| Codecs | Supported codecs only. See below. |
| Write mode | The measurements cover the direct mode only. |

### Supported Codecs

A codec is a step that encodes the bytes of a chunk or shard, for example
compression. The buffer can decode the cells it holds and encode them again. It
therefore accepts only a fixed list of codecs that give back the same bytes. An
array outside the list keeps the normal path.

The supported codecs are `bytes`, `zstd` and `crc32c`. A shard
(`sharding_indexed`) is supported when its inner codecs are on that list and
its index codecs are `bytes` then `crc32c`, the default.

Every other codec is outside the list. Examples are `blosc`, `gzip`, `transpose` and a precision-losing numcodecs filter. A Zarr v2 array and an array with a storage transformer are outside the list too. An array with such a codec keeps the normal path.

[Configure Zarr Compression](../../../guides/plugins/configure-zarr-compression.md) explains how a plugin sets the codec. [`ZarrTemplateConfig`](../../../reference/config.md#zarrtemplateconfig) lists the options of the Zarr template.

## Next Steps

- **Task:** [Tune Performance](../../../operations/tune-performance.md#if-zarr-writes-are-slow) shows when to turn the option on.
- **Task:** [Unit Write Buffer: MTG FCI L1C To S3](../../../showcase/unit-write-buffer.ipynb) reproduces the measurement.
- **Next concept:** [How Parallel Zarr Writes Stay Safe](parallel-writes.md) explains how processes own separate stored units.
- **Next concept:** [Zarr](index.md) compares the Zarr write models.
- **Reference:** [Benchmarks](../../benchmarks.md#unit-write-buffer-sharded-s3) reports the measured workload.
