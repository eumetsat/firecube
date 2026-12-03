# Compare Zarr Stores

This page is for an operator who must show that two Zarr stores hold equivalent data. After it, you can run `firecube zarr compare` and read its result.

The command reads only. It reports equivalence or lists the differences and exits 1. A pipeline can use it as a gate before a promotion. To prove that two stores hold the same bits, see [Compare Two Zarr Stores Bit For Bit](compare-strict.md).

## Prerequisites

- Name both stores with a complete URI. The scheme is `file://` or `s3://`. A bare path exits 2.
- For `s3://` stores, configure credentials as in [Configure S3 Access](../s3-access.md).
- Pass the two URIs as arguments. The command has no `-t/--target` option.

## Compare Two Stores

Run the comparison:

```bash
firecube zarr compare \
   file:///data/products/before.zarr \
   file:///data/products/after.zarr
```

The command infers `--storage-type` from the scheme of the first URI. The second URI must use the same scheme. The driver is `fsspec` unless you pass `--storage-driver obstore`. Pass `--storage-anonymous` to read a public S3 bucket without credentials.

## Read The Result

| Exit | Output on stderr | Meaning |
|---|---|---|
| 0 | none | The stores are equivalent. |
| 0 | `WARNING` and one line for each layout difference | The values are equivalent. Only the chunk shape or the codecs differ. |
| 1 | One line for each content difference | The stores differ in an array, a shape, a data type, an attribute or a value. |
| 2 | A usage message | An argument is wrong, for example a URI without a scheme. |
| 4 | `Missing Zarr store metadata at <uri>/zarr.json` | A store has no Zarr metadata. |

One line for each layout difference follows the `WARNING` line:

```text
WARNING: layout differences only (chunks/codecs differ, values equivalent). Use separate encoding options to realign.
array temp: chunks (2, 2) != (4, 4)
```

A content difference prints one line:

```text
array temp: shape (4, 4) != (5, 4)
array b: missing from first store
array a: values differ
array a: firecube_static_written None != True
```

An attribute that differs prints as `attrs[<key>] <left> != <right>`. A key that one store lacks shows as `<missing>`. Two attributes that hold the same NaN value are equal.

## Comparison Coverage

The comparison covers array paths, shape, data type, chunks, dimension names, public attributes, the static-array marker `firecube_static_written` and values. It ignores the runtime trace attributes. It treats two NaN values as equal, whatever their payload.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Missing Zarr store metadata at <uri>/zarr.json` (exit 4) | One input does not point at a Zarr store root. | Name the store directory, not a parent directory or an array path. |
| `shape`, `dtype` or `dimension_names` mismatch | The stores use different array schemas. | Compare the ingestion configuration and the plugin schema before you copy or promote either store. |
| `attrs[<key>] <left> != <right>` | The public attribute `<key>` differs. | Inspect the array metadata. Decide which store owns the intended attribute. |
| `values differ` | The array payloads differ. | Run the source verification again, or ingest the affected product again before the promotion. |
| `firecube_static_written` mismatch | A static array has a different write-once marker. | Recreate or repair the affected store. Do not ignore the marker. |

## Limits

The comparison allows no tolerance, repairs nothing and prints no JSON. Use it where a difference must stop the workflow. It is not a diff tool.

## Next Steps

- **Next task:** [Compare Two Zarr Stores Bit For Bit](compare-strict.md) proves that a copy holds the same bits.
- **Task:** [Compare A Store With Its Restored Archive](../archive/restore.md#compare-a-store-with-its-restored-archive) tests a restore.
- **Task:** [Inspect And Validate](inspect-and-validate.md) lists the read-only commands.
- **Task:** [Export A Zarr v2 Store](export-zarr-v2.md) writes a copy that a Zarr v2 reader opens.
- **Task:** [Run Parallel Zarr Writes](../parallel-writes/run.md) writes a product with several workers.
