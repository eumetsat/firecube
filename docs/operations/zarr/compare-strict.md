# Compare Two Zarr Stores Bit For Bit

Operators use this task to prove that a copy of a Zarr store holds the same bits as its source. After it, you can run `firecube zarr compare --strict` and read each difference.

Use the strict comparison after a migration, a rechunk, an export or a restore, where "equivalent" is not enough. The command reads only. For the default comparison, see [Compare Zarr Stores](compare.md).

## Before You Begin

- Name each store with a complete URI. The scheme is `file://` or `s3://`.
- Pass the two URIs as arguments. The command has no `--target` option.
- Pass the source store first. If the two stores use different Zarr formats, Firecube takes the source as the reference.
- Make sure that each store holds one Zarr format.
- If a store is on S3, configure the credentials first. See [Configure S3 Access](../s3-access.md).
- Reserve memory for about three slabs of 128 MiB, plus the largest chunk of either store. See [`strict_compare_zarr_stores`][firecube.plugin_sdk.strict_compare_zarr_stores].

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. The source store is the cube `out/quickstart_plugin_out.zarr` of [Run Ingestion](../../getting-started/learn/run-an-ingest.md). On S3, substitute your target URI.

Build the store that step 2 compares with the source. The command hides the ingest summary.

```bash
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/chunked.zarr" \
  --product-name quickstart_plugin \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode staged \
  --option zarr_chunk_shape='{"timestamp":2}' \
  >/dev/null 2>&1
```

## Step 1: Compare An Exact Copy

Copy the store. Compare the copy with the source.

```bash
cp -r out/quickstart_plugin_out.zarr out/copy.zarr
firecube zarr compare --strict \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/out/copy.zarr"
echo "exit code: $?"
```

```text
exit code: 0
```

The command prints nothing and exits 0 when the stores are bit-identical and have the same layout.

## Step 2: Compare A Store With Another Layout

Compare the source with `chunked.zarr`, an ingest of the same source with another chunk shape.

```bash
firecube zarr compare --strict \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/out/chunked.zarr"
echo "exit code: $?"
```

```text
WARNING: layout differences only (values are bit-identical).
layout default/firecube_timestamp_state: chunks (4,) != (2,)
layout default/humidity_pct: chunks (4, 2, 3) != (2, 2, 3)
layout default/temperature_c: chunks (4, 2, 3) != (2, 2, 3)
layout default/timestamp: chunks (4,) != (2,)
exit code: 0
```

The stores are bit-identical and only the layout differs. The command warns on standard error and exits 0.

## Step 3: Find A Difference

Edit the copy of step 1. Add an attribute to one array.

```bash
cp -r out/copy.zarr out/edited.zarr
jq '.attributes.firecube_run_id = "run-2"' \
  out/edited.zarr/default/temperature_c/zarr.json > edited.json
mv edited.json out/edited.zarr/default/temperature_c/zarr.json
```

Compare the edited copy with the source.

```bash
firecube zarr compare --strict \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/out/edited.zarr"
echo "exit code: $?"
```

```text
attributes: Attribute 'firecube_run_id' of 'default/temperature_c' differs: <missing> and "run-2".
exit code: 1
```

Each difference prints as `<kind>: <detail>` on standard error. The command exits 1. The default comparison ignores `firecube_run_id` and exits 0 for the same pair.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Missing Zarr v3 store metadata at <uri>` (exit 4) | A URI does not name a store root. | Name the store directory, not its parent directory. |
| `holds both v2 and v3 metadata` (exit 2) | A store holds the metadata of both Zarr formats. | Compare a store that holds one format. |
| `shape: The shape of '<path>' differs` (exit 1) | The arrays have different shapes. | Compare the sources of both stores before you copy or promote either one. |
| `value: Elements of '<path>' differ by value` (exit 1) | The payloads differ. | Make the copy again from its source. Compare again. |
| `consolidated_image` difference (exit 1) | The consolidated metadata of one store is stale. | Refresh the store that reports it. See [Refresh The Consolidated Metadata](consolidate-metadata.md). |
| `fill` difference after you swap the stores (exit 1) | The fill mapping from a v2 null fill to v3 depends on the source. | Pass the source store first. |

## What's Next

- **Task:** [Compare Zarr Stores](compare.md) runs the default comparison.
- **Task:** [Validate A Zarr Group](validate.md) reads the shape, the chunks and the markers of one group.
- **Task:** [Export A Zarr v2 Store](export-zarr-v2.md) writes the copy that you compare.
- **Concept:** [Reproducibility](../../concepts/reproducibility.md) explains when two ingests give equal bytes.
- **Reference:** [`strict_compare_zarr_stores`][firecube.plugin_sdk.strict_compare_zarr_stores] describes the comparison and its report.
