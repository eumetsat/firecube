# The Unit Write Buffer

Plugin authors learn here what the unit write buffer saves, what it costs and where it stops.

The unit write buffer is an option of [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor]. It makes Firecube write each complete stored unit once, instead of once for every piece of data that falls into it.

The figure shows three pieces that reach one stored unit. The upper row is the write without the buffer. The lower row is the write with the buffer.

<figure markdown="span">
  ![Three pieces reach one stored unit: three rewrites without the buffer, one upload with it.](../../../assets/images/firecube-unit-write-buffer-light.svg#only-light){ width="820" }
  ![Three pieces reach one stored unit: three rewrites without the buffer, one upload with it.](../../../assets/images/firecube-unit-write-buffer-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">The buffer changes how many times the unit travels. The final store is the same in both cases.</figcaption>
</figure>

## The Cost Of Pieces

An object store replaces whole objects. A plugin writes data in pieces, for example one channel or one block of rows. For each piece, Firecube reads the stored unit back, merges the piece and uploads the whole unit again. [Stored Units](../../parallel-writes/stored-units.md) defines the stored unit.

## Buffer Behaviour

With `zarr_unit_write_buffer=true`, Firecube collects the pieces of one stored unit in memory. When the run has supplied every cell of the unit, Firecube writes the complete unit once. The option goes on the ingest command:

```bash
firecube ingest direct_zarr_capable_test_plugin \
  --input-data "file://${PWD}/in" \
  --target "file://${PWD}/out/p.zarr" \
  --product-name direct_zarr_capable_test_product \
  --write-mode direct \
  --option zarr_unit_write_buffer=true
```

Firecube builds the unit with Zarr itself. For each stored unit it creates a scratch Zarr array in an in-memory store. The scratch array has the metadata and the codecs of the destination array. Each piece goes into it with an ordinary Zarr array write. When the unit is complete, Firecube uploads the finished object once. This is why the final store is byte-identical.

A unit that the run does not supply completely is written piece by piece, as without the buffer. The buffer works on one slot at a time.

## The Buffer With Several Processes

The buffer replaces a whole stored unit. That is safe only when no other writer changes the unit. A process that writes a slot window owns the whole stored units of its window. Firecube refuses a window that covers a unit only partly, so two processes never share a unit. See [How Parallel Writes Stay Safe](../../parallel-writes/index.md).

## When The Buffer Helps

| Situation | Effect of the buffer | Reason |
|---|---|---|
| Sharded layout on object storage, many pieces in each shard | Large saving | Each piece rewrote the whole shard. |
| Unsharded chunks that a plugin supplies in several pieces | Saving | Each piece rewrote the chunk. |
| Unsharded layout, each chunk written once | No change | Nothing was rewritten. |

The measured ratios are for one sharded S3 workload. See [Benchmarks](../../../reference/benchmarks.md#unit-write-buffer-sharded-s3). The buffer trades memory for fewer writes: each process holds the units of one slot while it assembles them.

## Limits

An array that fits no limit keeps the normal write path. The run still works and the store is the same.

| Limit | Detail |
|---|---|
| Option | The buffer is on only when `zarr_unit_write_buffer` is `true`. |
| `zarr_region_write_concurrency` | Must be 1. Firecube refuses a higher value. |
| Write kind | Region writes of rank 3 or more. |
| Stored unit | One slot deep. |
| Codecs | The supported codecs only. |

The supported codecs are `bytes`, `zstd` and `crc32c`. A shard (`sharding_indexed`) is supported when its inner codecs are on that list and its index codecs are `bytes` then `crc32c`. A codec such as `blosc`, `gzip` or `transpose` keeps the normal path. So do a Zarr v2 array and an array with a storage transformer.

## What's Next

- **Task:** [Speed Up Zarr Writes](../../../operations/tune-performance/speed-up-zarr-writes.md) shows when to turn the option on.
- **Task:** [Unit Write Buffer: MTG FCI L1C To S3](../../../showcase/unit-write-buffer.ipynb) reproduces the measurement.
- **Next concept:** [How Parallel Writes Stay Safe](../../parallel-writes/index.md) explains how processes own separate stored units.
- **Reference:** [Benchmarks](../../../reference/benchmarks.md#unit-write-buffer-sharded-s3) reports the measured workload.
- **Reference:** [`ZarrTemplateConfig`][firecube.plugin_sdk.ZarrTemplateConfig] lists the options of the Zarr template.
