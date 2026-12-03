# Choose The Layout Of A Rechunk

Operators use this page to choose the layout options of `firecube zarr rechunk`. After it, you can state the chunks, shards, codecs and chunk key encoding of the output. You know which refusal each wrong choice gives.

The source must be ready. See [Prepare A Source For A Rechunk](prepare-a-source.md).

## How The Options Apply

Each layout option applies to every array of the product. If you omit an option, each array keeps its stored value, with two exceptions.

- The chunk key encoding is never kept. See [Set The Chunk Key Encoding](#set-the-chunk-key-encoding).
- A sharded array gets the default shard index. The index is stored at the end of the shard, with the codecs `bytes` and `crc32c`. A source that stores the index at the start, or with other codecs, loses that choice.

A run with no layout option copies the product. It resets the shard index and the chunk key encoding. Preview every choice with `--dry-run` before you run. See [Plan And Run A Rechunk](plan-and-run.md#preview-the-plan).

## Set The Chunk Size

Add `--chunks time=4,lat=3,lon=3` to set the chunk size.

- Name every dimension of every array. A missing dimension is a refusal.
- Give a size as a count, as `full` (or `-1`) for the whole extent, or in hours such as `24h`.
- Do not name a dimension that no array has. Firecube ignores such a name.
- Use hours only on a regular time axis that Firecube describes.

Hours need a group that the resolved-index record of the source describes as `regular_time` with a cadence. The hours must be a whole number of steps. If the source has no such record, the plan refuses and asks for a step count. See [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md).

An array that has no dimension names refuses `--chunks` and a `--shards` that names dimensions. The command cannot match a size to a dimension. Omit `--chunks` and the sizes of `--shards`. `--shards none`, `--codec` and `--chunk-key-encoding` still work.

## Set The Shard Size

Add `--shards time=8,lat=6,lon=6` to set the shard size.

- Each shard size must be a multiple of its chunk size.
- `--shards none` writes unsharded arrays.
- An omitted `--shards` keeps the shards of each array.
- A Zarr v2 export has no shards. Add `--shards none` if the source has shards.

## Set The Codecs

Add `--codec zstd:level=3` to set the codecs that follow the little-endian `bytes` codec.

- The codecs are `zstd`, `blosc` and `crc32c`.
- Repeat the option to build a chain.
- `bytes` alone stores raw values.
- On a sharded array, the chain applies to the chunks inside each shard.

If you omit `--codec`, each array keeps its codecs. This includes the codecs that follow `sharding_indexed` in the array document, for example an outer `crc32c`. Only `zstd`, `blosc` and `crc32c` can follow `sharding_indexed`. Any other codec there exits 2.

If you give `--codec`, the chain replaces all stored codecs. The chain drops the codecs after `sharding_indexed`. To keep an outer `crc32c`, repeat it:

```bash
--codec zstd:level=3 --codec crc32c
```

On a sharded array, the repeated `crc32c` is then a codec of the inner chunks.

If the source has codecs after `sharding_indexed`, `--shards none` exits 2. Add `--codec` to declare the chain, or keep the shards.

## Set The Chunk Key Encoding

Add `--chunk-key-encoding default` or `--chunk-key-encoding v2` to set the key of each chunk. Add a separator with `default:/` or `v2:.`.

If you omit the option, a Zarr v3 output uses `default` with `/`. A Zarr v2 output uses `v2` with `.`. The output does not keep the encoding of the source.

## Choose The Zarr Format

Add `--zarr-format 2` to write the output as Zarr v2. The default is 3. See [Export A Zarr v2 Store](../export-zarr-v2.md) for the rules and refusals of the export.

## Failure Recovery

Every refusal before the first write leaves the source and the output as they were.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `Array '…': the chunks declare no size for dimensions …` | 2 | `--chunks` names too few dimensions. The same row holds for `shards`. | Name every dimension. |
| `Array '…' has no dimension names, so its chunks sizes cannot be matched.` | 2 | The array has no dimension names. The same row holds for a `--shards` that names dimensions. `--shards none` does not refuse. | Omit `--chunks` and the sizes of `--shards`. Use `--shards none`, `--codec` or `--chunk-key-encoding` instead. |
| `each shard must be a multiple of its chunk` | 2 | A shard size is not a multiple of its chunk size. | Change `--shards` or `--chunks`. |
| `Array '…': 24 hours of chunks on 'time' need a regular, described time axis; give a step count instead.` | 2 | The source has no `regular_time` record for the dimension. | Give a step count. Or give the source a resolved-index record that describes the axis. |
| `… hours of … are not a whole number of … s steps.` | 2 | The hours do not divide into steps of the cadence. | Change the hours or give a step count. |
| `Array '…' keeps its stored codecs, but its codecs … after sharding_indexed need shards; declare the codecs or keep shards.` | 2 | `--shards none` meets a source with codecs after `sharding_indexed`, for example `crc32c`. | Remove `--shards none`. Or add `--codec` to declare the chain, for example `--codec crc32c`. |
| `Array '…': codecs … after sharding_indexed are outside zstd, blosc and crc32c.` | 2 | A codec after `sharding_indexed`, such as `gzip`, is none of the three that rechunk keeps. | Declare the chain with `--codec`, for example `--codec zstd:level=3`. The chain replaces the `gzip` codec. |
| `Array '…' has dtype …; a layout change admits numeric and datetime dtypes only.` | 2 | The array holds another type, such as strings. | Firecube cannot rechunk this product. |
| `cannot cross v3_to_v2` | 2 | A v2 export meets a shard, a codec without parameters or another node that has no v2 form. | Change the layout options. See [Export A Zarr v2 Store](../export-zarr-v2.md#failure-recovery). |
| `Invalid value for --chunks: a size is a positive count, full (-1), or hours such as 24h` | 2 | A size is zero, negative or malformed. | Give a positive count, `full` or hours. |
| `Invalid value for --chunk-key-encoding` | 2 | The value is none of `default`, `v2`, `default:SEP` or `v2:SEP`. | Use `/` or `.` as the separator. |

## Next Steps

- **Next task:** [Plan And Run A Rechunk](plan-and-run.md) — preview the plan and run the copy
- **Task:** [Export A Zarr v2 Store](../export-zarr-v2.md) — write the output as Zarr v2
- **Task:** [Configure Zarr Chunking](../../../guides/plugins/configure-zarr-chunking.md) — declare the new layout in the plugin after the rechunk
- **Task:** [Rechunk A Zarr Product](index.md) — the order of the pages
