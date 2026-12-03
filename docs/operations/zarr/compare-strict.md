# Compare Two Zarr Stores Bit For Bit

This page is for an operator who must prove that a copy holds the same bits as its source. After it, you can run `firecube zarr compare --strict`, read each difference and size the memory of the run.

Use the strict comparison after a migration, a rechunk, an export or a restore, where "equivalent" is not enough. The command reads only. For the default comparison, see [Compare Zarr Stores](compare.md).

## Prerequisites

- Name both stores with a complete URI. The scheme is `file://` or `s3://`.
- Pass the source store first. Firecube takes the source as the reference when the two stores use different Zarr formats.
- Make sure that each store holds one Zarr format. A store with both v2 and v3 metadata exits 2.
- For `s3://` stores, configure credentials as in [Configure S3 Access](../s3-access.md).

## Compare The Stores

Run the comparison:

```bash
firecube zarr compare --strict \
   file:///data/source.zarr \
   file:///data/copy.zarr
```

The command takes two URIs as arguments and no `-t/--target` option. The options are in this table.

| Option | Default | Effect |
|---|---|---|
| `--strict` | Off | Compares bit for bit. |
| `--storage-type [local\|s3]` | Inferred from the scheme of the first URI | Sets the storage locality of both stores. |
| `--storage-driver [fsspec\|obstore]` | `fsspec` | Sets the storage driver of both stores. |
| `--storage-anonymous` | Off | Reads public S3 buckets without credentials. |

## Read The Result

| Exit | Output on stderr | Meaning |
|---|---|---|
| 0 | none | The stores are bit-identical and have the same layout. |
| 0 | `WARNING` and one line for each layout difference | The stores are bit-identical. Only the layout differs. |
| 1 | One line for each difference, then the layout lines | At least one semantic difference exists. |
| 2 | An error line or a usage message | A store holds both v2 and v3 metadata, or an argument is wrong. |
| 3 | none | The command does not use this code. |
| 4 | `Missing Zarr v3 store metadata at <uri>` | A store has no metadata in its format, or the storage failed. |

A difference prints as `<kind>: <detail>`. A layout line starts with `layout`. For a `value` difference, the detail gives the count of differing elements and the index of the first one.

## Difference Criteria

Each of these must be equal. A difference exits 1.

- The value bits of every array, including the payload of a NaN, the sign of a zero and the byte order.
- The fill value, compared by its bytes. Between a v2 and a v3 store, Firecube compares the fill after the field mapping that the source sets.
- Every attribute, including the run and span identifiers that the default comparison ignores.
- The dimension names.
- Each consolidated metadata image. Firecube rebuilds the image from the documents that it summarises.

These are layout. Firecube reports each one and exits 0:

- The chunk shape and the shard shape.
- The codecs and the key encoding of the chunks.
- The fields `zarr_format`, `consolidated` and `shard_index`.

## The Difference Kinds

Firecube places each differing element in one value kind, in this order: `nan_payload`, `signed_zero`, `byte_order`, `value`.

| Kind | Meaning |
|---|---|
| `missing_array` | An array exists in one store only. |
| `missing_group` | A group exists in one store only. |
| `node_type` | A path is an array in one store and a group in the other. |
| `shape` | The array shapes differ. |
| `dtype` | The decoded data types differ. |
| `fill` | The fill values differ in their bytes, or a fill mapping row does not hold. |
| `attributes` | An attribute differs, is missing or is extra. |
| `dimension_names` | The dimension names differ. |
| `projection` | A v2 and a v3 node differ in a field that no mapping row declares. |
| `unsupported` | A document, data type or fill value is outside what the comparison reads. |
| `nan_payload` | Elements are NaN in both stores with different bits. |
| `signed_zero` | Elements are zero in both stores with different signs. |
| `byte_order` | Elements hold the same bytes in reversed order. |
| `value` | Elements hold different values. |
| `missing_chunk` | A v2 array with a null fill lacks a stored chunk. |
| `consolidated_image` | A consolidated image differs from the rebuild of its own documents. |

## Worked Example

The source store holds a 4 by 4 `float32` array `temp` in 2 by 2 chunks. One element is NaN. An exact copy exits 0 and prints nothing.

A copy whose NaN has another payload exits 1:

```text
nan_payload: Elements of 'temp' differ by NaN payload: 1, the first at (1, 1).
```

A copy with the same bits in 4 by 4 chunks exits 0 with a warning:

```text
WARNING: layout differences only (values are bit-identical).
layout temp: chunks (2, 2) != (4, 4)
```

A copy with an extra attribute exits 1. To make one, copy the store and add `firecube_run_id` to the attributes in `temp/zarr.json` of the copy:

```text
attributes: Attribute 'firecube_run_id' of 'temp' differs: <missing> and "run-2".
```

The order of the stores matters across formats. Take a v3 store with an `int16` array `count` and the fill value 7. Take its v2 export with a null fill value. With the v3 store first, the command exits 0 and prints layout lines only. With the export first, the command exits 1 and prints a `fill` line before the layout lines:

```text
fill: zarr.json:fill_value of 'count' is 7; crosswalk row v2_to_v3.fill_value_null gives 0.
```

## Memory

The comparison reads each array in slabs. A slab holds at most 128 MiB of decoded bytes for each store. The buffers hold one decoded slab for each store and a byte-order copy, which is about three slabs.

A slab exceeds 128 MiB only when one chunk of the first store exceeds it. A store decodes a chunk whole. Size the memory for the largest chunk of either store on top of the three slabs.

A measurement with every value different gave a peak of 320 MiB for `uint8` stores. It gave 385 MiB for big-endian `float32` stores. The slab was the default. The comparison adds no memory for the number of differences.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Missing Zarr v3 store metadata at <uri>` (exit 4) | One input does not point at a store root. | Name the store directory, not a parent directory or an array path. |
| `holds both v2 and v3 metadata` (exit 2) | A store holds the metadata of both formats. The command refuses it. | Compare a store that holds one format. |
| `shape`, `dtype` or `dimension_names` difference | The stores use different array schemas. | Compare the ingestion configuration before you copy or promote either store. |
| `consolidated_image` difference | The consolidated metadata of one store is stale. | Refresh the store that reports it. See [Refresh The Consolidated Metadata Of A Zarr Product](consolidate-metadata.md). [Consolidated Metadata](../../concepts/zarr-products/consolidated-metadata.md) explains why an image goes stale. |
| `fill` difference after the order of the stores changed | The fill mapping from a v2 null fill to v3 depends on the source. | Pass the source store first. |

## Next Steps

- **Task:** [Compare Zarr Stores](compare.md) runs the default comparison.
- **Task:** [Export A Zarr v2 Store](export-zarr-v2.md) writes the copy that you compare.
- **Task:** [Restore Archives](../archive/restore.md#compare-a-store-with-its-restored-archive) compares a restore with its source.
- **Task:** [Inspect And Validate](inspect-and-validate.md) lists the read-only commands.
