# Export A Zarr v2 Store

This page is for operators who hold a Zarr v3 product that a reader of Zarr v2 must open. After it, you can write a Zarr v2 copy with `firecube zarr rechunk --zarr-format 2` and verify that the copy holds the same values.

The export is a rechunk with a v2 output. The source stays as it is. The copy is a new product at a new URI. The output holds v2 documents only. It has no `zarr.json`. The root has a consolidated `.zmetadata`.

## Prerequisites

- Prepare the source as [Prepare A Source For A Rechunk](rechunk/prepare-a-source.md) states. The source needs a label and a pin, no writer may touch it, and the `--output` URI must not exist.

Export a Zarr v3 source. A Zarr v2 source fails only if it holds an integer array with a non-null `fill_value`, as [Failure Recovery](#failure-recovery) shows.

## Procedure

The example exports the product `MY_PRODUCT` with the array `temperature`. The export changes the chunk size to 4 time steps and compresses with zstd.

1. Pin the source as [Pin A Source](../snapshots/take.md#pin-a-source) states.

2. Preview the export. A dry run writes nothing, takes no claim and creates no output:

   ```bash
   firecube zarr rechunk \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --output "file:///data/products/MY_PRODUCT_V2.zarr" \
     --chunks time=4,lat=3,lon=3 \
     --zarr-format 2 \
     --codec zstd:level=3 \
     --dry-run
   ```

   The output ends with these lines:

   ```text
   expected RSS: plan figure; source-side read buffers of the store library are not included
   would create the output; nothing is written
   ```

3. Run the export. Remove `--dry-run`:

   ```bash
   firecube zarr rechunk \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --output "file:///data/products/MY_PRODUCT_V2.zarr" \
     --chunks time=4,lat=3,lon=3 \
     --zarr-format 2 \
     --codec zstd:level=3
   ```

   The command prints the plan lines, then these lines. The run id and the digests vary:

   ```text
   wrote 11 of 11 documents, the root last
   verified: the output equals the source bit for bit on 4 arrays
   verified: the source matches snapshot 19c8f478…
   after snapshot fb347d2f…
   completeness record .firecube/runs/rechunked-4d37a686-67f4-4aee-89b7-03f5b520095f/plan.json
   rechunked MY_PRODUCT into file:///data/products/MY_PRODUCT_V2.zarr in run rechunk-4d37a686-67f4-4aee-89b7-03f5b520095f
   ```

4. Read the documents of the output. The output has a `.zarray` and a `.zattrs` for each array, and one chunk file for each chunk:

   ```text
   .zattrs
   .zgroup
   .zmetadata
   temperature/.zarray
   temperature/.zattrs
   temperature/0.0.0
   ```

   The `.zarray` of `temperature` records the codec with all its parameters:

   ```json
   "compressor": {"id": "zstd", "level": 3, "checksum": false}
   ```

5. Compare the output with the source. `--strict` proves that the values are bit-identical:

   ```bash
   firecube zarr compare --strict \
     file:///data/products/MY_PRODUCT.zarr \
     file:///data/products/MY_PRODUCT_V2.zarr
   ```

   The command exits 0 and prints a warning. The warning lists layout lines only, because the format, the chunks, the codecs and the key encoding differ:

   ```text
   WARNING: layout differences only (values are bit-identical).
   layout /: consolidated False != True
   layout temperature: zarr_format 3 != 2
   ```

       See [Compare Two Zarr Stores Bit For Bit](compare-strict.md).

If you run the same command again, the output already holds the copy. The command reports it, exits 0 and writes nothing:

```text
output file:///data/products/MY_PRODUCT_V2.zarr already holds this copy
```

## Know The Rules Of The Export

- The command refuses a sharded layout. Add `--shards none`, or leave the shards out when the source has none.
- Every codec needs its parameters. Write `--codec zstd:level=3`. The command refuses a bare `--codec zstd`.
- A `blosc` codec needs `cname`, `clevel`, `shuffle` and `blocksize`. `typesize` is optional.
- A `crc32c` codec becomes a filter. A reader of zarr-python 2.18 needs the `crc32c` package to read such chunks.
- The `.zarray` of an integer array records `fill_value: null`. Firecube therefore writes every chunk of an integer array, including the chunks that the source leaves absent. The command refuses a v2 source array that has a null fill and a missing chunk. This holds for every output format.
- A time-valued int64 array with a NaT fill keeps its fill.

## Failure Recovery

Every refusal before the first write leaves the source and the output as they were.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `cannot cross v3_to_v2` and `is not a valid zstd, blosc or crc32c codec` | 2 | A codec has no parameters. | Write the parameters, for example `--codec zstd:level=3`. |
| `cannot cross v3_to_v2` and `it is sharded` | 2 | The layout has shards. A v2 array has no shards. | Add `--shards none`. |
| `found the output unequal to its source` and `The fill of '…' differs in its bytes: 0 and null` | 1 | The source is a Zarr v2 store with an integer array that has a non-null fill. Firecube does not support this case. | Leave out `--zarr-format 2`. The output is then a Zarr v3 product. |

The rechunk pages list every other refusal. See [Prepare A Source](rechunk/prepare-a-source.md#failure-recovery), [Choose The Layout](rechunk/choose-a-layout.md#failure-recovery), [Plan And Run](rechunk/plan-and-run.md#failure-recovery) and [Verify](rechunk/verify.md#failure-recovery).

Example of the codec refusal. The command writes nothing:

```text
Error: Zarr array 'temperature' cannot cross v3_to_v2: codec {"configuration": {}, "name": "zstd"} is not a valid zstd, blosc or crc32c codec.
```

## Next Steps

- **Task:** [Rechunk A Zarr Product](rechunk/index.md) — change the layout and keep Zarr v3
- **Task:** [Compare Two Zarr Stores Bit For Bit](compare-strict.md) — prove that two stores hold the same values
- **Task:** [Upgrade A Zarr v2 Store To v3](upgrade/index.md) — the reverse direction, in place
