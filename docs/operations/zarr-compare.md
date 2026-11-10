# Compare Zarr Stores

## Purpose

Check whether two Zarr stores are operationally equivalent after migration,
re-ingestion, staging promotion, or a storage-driver change. The command is
read-only and boolean: it either confirms equivalence or lists mismatches and
exits nonzero. It can gate a promotion step in a pipeline.

## Prerequisites

- Both inputs are complete Zarr store URIs (`file://` or `s3://`).
- For `s3://` stores, credentials are configured as in
  [Configure S3 Access](s3-access.md).

## Procedure

1. Run the comparison:

   ```bash
   firecube zarr compare \
      file:///data/products/before.zarr \
      file:///data/products/after.zarr
   ```

2. Check the result:

   - **Exit 0, no output**: the stores are fully equivalent.
   - **Exit 0, WARNING on stderr**: the stores have layout-only differences
     (chunk shape or codec differences). Values are equivalent. The WARNING
     looks like:

     ```text
     WARNING: layout differences only (chunks/codecs differ, values equivalent). Use separate encoding options to realign.
     ```

   - **Exit 1, mismatches on stderr**: content differs (values, shapes,
     dtypes, attrs, or missing arrays). One line per difference:

      ```text
      array data/values: shape (2, 2) != (3, 2)
      array data/lat: firecube_static_written True != None
      array data/data: attrs[long_name] 'test data' != <missing>
      array data/data: attrs[zarr_fill_value] <missing> != 0.0
      ```

The comparison covers array paths, shape, dtype, chunks, dimension names,
public attrs, Firecube's static-array marker, and values. Runtime trace attrs
are ignored. Any other nonzero exit status means the command could not run,
for example because a URI is missing, a store has no Zarr metadata, or the
storage flags do not match the URI scheme.

Firecube reports each differing attribute key on its own line as
`attrs[<key>] <left> != <right>`. A key that one store lacks shows as
`<missing>`. Two attributes that hold the same NaN value are equal.

## Compare Two Stores Bit For Bit

Add `--strict` to prove that a copy holds the same bits as its source. Use it
after a migration, a rechunk or a restore, where "equivalent" is not enough.

```bash
firecube zarr compare --strict \
   file:///data/source.zarr \
   file:///data/copy.zarr
```

Give the source store first. When the two stores use different Zarr formats,
Firecube takes the source as the reference for the v2 and v3 field mapping.

### What `--strict` compares

Each of these must be equal. A difference exits 1.

- The value bits of every array, including the payload of a NaN and the sign
  of a zero. A value that decodes to different bits is a difference. A wrong
  byte order in the data is such a difference.
- The fill value, compared by its bytes. For stores of different formats,
  Firecube compares the fill value after the field mapping that the source sets. A v3
  source with an integer fill other than 0, for example 7, equals its v2
  export with a null fill value. For such a fill, the reverse order is a
  difference. With fill 0, both orders compare equal.
- Every attribute. This includes the run and span identifiers that the default
  comparison ignores.
- The dimension names.
- Each consolidated metadata image. Firecube rebuilds the image from the
  documents it summarises and compares the two.

These are layout. Firecube reports each one and still exits 0. The list gives
examples:

- The chunk shape and the shard shape.
- The codecs. The byte order that a codec uses for storage is part of the
  codecs. The comparison decodes the values before it compares them.
- The key encoding of the chunks.
- The `zarr_format`, `consolidated` and `shard_index` fields.

The default comparison, without `--strict`, ignores the runtime trace
attributes. The strict comparison does not.

### Read the result

| Exit | Meaning |
| --- | --- |
| 0, no output | The stores are bit-identical and have the same layout. |
| 0, WARNING on stderr | The stores are bit-identical. Only the layout differs. |
| 1 | At least one semantic difference. Firecube prints one line for each difference. |
| 2 | A store holds both v2 and v3 metadata. Firecube refuses it. |
| 4 | A store has no metadata in its format, or the storage failed. |

Exit 3 is not used by `zarr compare`.

A semantic difference prints a line of the form `<kind>: <detail>`. The kind
is one of these:

- `missing_array`, `missing_group` and `node_type`
- `shape`, `dtype`, `fill`, `attributes` and `dimension_names`
- `value`, `byte_order`, `signed_zero` and `nan_payload`
- `missing_chunk` and `consolidated_image`
- `projection` and `unsupported`

For a value difference, the line gives the count of differing elements and the
index of the first one. Firecube places each differing element in one kind:
`nan_payload` first, then `signed_zero`, then `byte_order`, then `value`.

If the exit status is 1, Firecube also prints the layout lines after the
differences. A layout line starts with `layout`.

### Worked example

The source store holds a 4 by 4 `float32` array `temp` in 2 by 2 chunks. One
element is NaN. An exact copy exits 0 and prints nothing:

```bash
firecube zarr compare --strict file:///tmp/sc/source.zarr file:///tmp/sc/copy.zarr
```

A copy whose NaN has another payload exits 1:

```text
nan_payload: Elements of 'temp' differ by NaN payload: 1, the first at (1, 1).
```

A copy with the same bits in 4 by 4 chunks exits 0 with a warning:

```text
WARNING: layout differences only (values are bit-identical).
layout temp: chunks (2, 2) != (4, 4)
```

To make an extra attribute, copy the store, then edit `temp/zarr.json` in the
copy to add `firecube_run_id`. The copy exits 1:

```text
attributes: Attribute 'firecube_run_id' of 'temp' differs: <missing> and "run-2".
```

The order of the stores matters across formats. Take a v3 store with an
`int16` array `count` and the fill value 7, and its v2 export with a null fill
value. With the v3 store first, the command exits 0 and reports layout lines
only:

```bash
firecube zarr compare --strict file:///tmp/sc/v3.zarr file:///tmp/sc/export_v2.zarr
```

```text
WARNING: layout differences only (values are bit-identical).
layout /: consolidated False != True
layout count: zarr_format 3 != 2
```

With the export first, the command exits 1 and prints a `fill` line before the
layout lines:

```text
fill: zarr.json:fill_value of 'count' is 7; crosswalk row v2_to_v3.fill_value_null gives 0.
```

The output above omits some lines. Both runs print more layout lines for the
codecs and the chunk key encoding.

A store that holds both v2 and v3 metadata exits 2:

```text
Error: The Zarr store 'file:///tmp/sc/both.zarr' holds both v2 and v3 metadata; a strict comparison reads one format per store, so name it.
```

### Memory

The strict comparison reads the arrays in slabs. A slab holds at most 128 MiB
of decoded bytes for each store. The buffers of the comparison hold one decoded
slab for each store and a byte-order copy. These buffers need about three
slabs. A slab can exceed 128 MiB only when one chunk of the first store exceeds
it.

Size the memory for the largest chunk of either store, on top of the comparison
buffers. A store decodes a chunk whole. A store with large chunks can need more
memory than three slabs. One test with 1 MiB source chunks and one 512 MiB
target chunk reached a peak of 1,027,268 KiB resident memory.

## Compare A Store With Its Restored Archive

A ZIP archive restores the store file for file. Compare the source with the
restored store:

```bash
firecube zarr compare \
   file:///data/products/MY_PRODUCT.zarr \
   file:///data/restored/MY_PRODUCT.zarr
```

If the consolidated metadata of the source is valid, the command prints nothing
for a ZIP archive and exits 0. A source with stale consolidated metadata fails
the `--strict` comparison with a `consolidated_image` difference.

A Tensogram archive stores the arrays in its own encoding. A restore decodes
them back into a Zarr store, but the store is not identical to the source. The
command exits 1 and lists the differences. The restored store differs in
these ways:

- The names of the coordinate arrays and the dimension names.
- The dtype of the time coordinate.
- The attributes of an array. The restore nests the user attributes inside one
  attribute named `attrs`. The restored array gains the keys `name`,
  `zarr_chunks`, `zarr_compressor` and `zarr_fill_value`.
- The attributes of the time coordinate. The restored coordinate does not keep
  its own attributes, for example `axis` and `standard_name`.

A source array with `units='K'` and `long_name='test data'` gives these lines:

```text
array temp: attrs[attrs] <missing> != {'units': 'K', 'long_name': 'test data'}
array temp: attrs[long_name] 'test data' != <missing>
array temp: attrs[units] 'K' != <missing>
```

A time coordinate also changes its dtype. The first dtype depends on how the
source encodes time. This line comes from a source that stores native
`datetime64[ns]` values:

```text
array data/timestamp: dtype datetime64[ns] != float64
```

A Tensogram archive that records no product label needs `--product-name <label>`
on `archive restore`.

Do not use `zarr compare` to gate a Tensogram restore. To check the archive
itself, run `firecube archive validate`.

## Failure Recovery

| Symptom | Meaning | Recovery |
| --- | --- | --- |
| `Missing Zarr store metadata` | One input does not point at a Zarr store root. | Check the URI and rerun with the store directory, not a parent directory or array path. |
| `shape`, `dtype`, `chunks`, or `dimension_names` mismatch | The stores use different array schemas. | Compare the ingestion configuration and plugin schema before copying or promoting either store. |
| `attrs[<key>] <left> != <right>` | The user-visible attribute `<key>` differs after Firecube-managed attrs were removed. | Inspect the array metadata and decide which store owns the intended metadata. |
| `values differ` | Array payloads differ. | Re-run the source verification or re-ingest the affected product before promotion. |
| `firecube_static_written` mismatch | A static array has different write-once marker state. | Treat this as a resume-safety difference. Recreate or repair the affected store instead of ignoring the marker. |

## Operational Notes

The check is strict equivalence: no tolerances, no repair, no JSON output. Use
it where a mismatch must stop the workflow, not as a diff tool.

## See Also

- [Run Parallel Zarr Writes](parallel-zarr-writes.md)
- [Inspect And Manage The Resolved Index](firecube-index.md)
