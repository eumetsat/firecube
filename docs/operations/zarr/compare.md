# Compare Zarr Stores

Operators use this task to show that two Zarr stores hold equivalent data. After it, you can read the exit code and the difference lines of `firecube zarr compare`.

The command reads only and needs no product label. A pipeline can use its exit code as a gate before a promotion. To prove that two stores hold the same bits, see [Compare Two Zarr Stores Bit For Bit](compare-strict.md).

## Before You Begin

- Name each store with a complete URI. The scheme is `file://` or `s3://`, and both URIs use the same scheme.
- Pass the two URIs as arguments. The command has no `--target` option.
- Name the root directory of each store. The root holds a `zarr.json` file.
- If a store is on S3, configure the credentials first. See [Configure S3 Access](../s3-access.md). Add `--storage-anonymous` for a public bucket.
- If a writer is active, stop it. Otherwise the result describes a store that still changes.

Firecube takes the storage type from the scheme of the first URI. The driver is `fsspec`. Add `--storage-driver obstore` to change it.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. The first store is the cube `out/quickstart_plugin_out.zarr` of [Run Ingestion](../../getting-started/learn/run-an-ingest.md). On S3, substitute your target URI.

Build the three stores that the steps compare with the first store. The command hides each ingest summary.

```bash
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/second.zarr" \
  --product-name quickstart_plugin \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode staged \
  >/dev/null 2>&1
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/chunked.zarr" \
  --product-name quickstart_plugin \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode staged \
  --option zarr_chunk_shape='{"timestamp":2}' \
  >/dev/null 2>&1
mkdir three_files
cp sample_data/sample01.nc sample_data/sample02.nc sample_data/sample03.nc three_files/
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/three_files" \
  --target "file://${PWD}/out/three_files.zarr" \
  --product-name quickstart_plugin \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode staged \
  >/dev/null 2>&1
```

## Step 1: Compare Equivalent Stores

Compare the first store with `second.zarr`, a second ingest of the same source. The comparison ignores the run and span identifiers, so the two stores are equivalent.

```bash
firecube zarr compare \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/out/second.zarr"
echo "exit code: $?"
```

```text
exit code: 0
```

The command prints nothing and exits 0 when the stores are equivalent.

## Step 2: Compare Stores With Another Layout

Compare the first store with `chunked.zarr`, an ingest of the same source with another chunk shape.

```bash
firecube zarr compare \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/out/chunked.zarr"
echo "exit code: $?"
```

```text
WARNING: layout differences only (chunks/codecs differ, values equivalent). Use separate encoding options to realign.
array default/firecube_timestamp_state: chunks (4,) != (2,)
array default/humidity_pct: chunks (4, 2, 3) != (2, 2, 3)
array default/temperature_c: chunks (4, 2, 3) != (2, 2, 3)
array default/timestamp: chunks (4,) != (2,)
exit code: 0
```

The values are equivalent, and only the chunk shape or the codecs differ. The command warns on standard error and exits 0.

## Step 3: Compare Stores With Another Content

Compare the first store with `three_files.zarr`, an ingest of three of the four source files.

```bash
firecube zarr compare \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/out/three_files.zarr"
echo "exit code: $?"
```

```text
array default/firecube_timestamp_state: shape (4,) != (3,)
array default/humidity_pct: shape (4, 2, 3) != (3, 2, 3)
array default/temperature_c: shape (4, 2, 3) != (3, 2, 3)
array default/timestamp: shape (4,) != (3,)
exit code: 1
```

The command prints one line for each difference on standard error and exits 1. Each line names the array and the difference.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Invalid value for 'A_URI': URI scheme required` (exit 2) | A URI has no scheme. | Write `file://` or `s3://` before the path. |
| `No such option '--target'` (exit 2) | The command takes the two stores as arguments. | Pass the two URIs without an option name. |
| `--storage-type 'local' is incompatible with URI scheme 's3'` (exit 2) | The two URIs use different schemes. | Name two stores of one scheme. |
| `Missing Zarr store metadata at <uri>/zarr.json` (exit 4) | A URI does not name a store root. | Name the store directory, not its parent directory. |
| `array <path>: missing from first store` or `missing from second store` (exit 1) | One store lacks the array. | Compare the plugin and its configuration for both ingests. |
| `array <path>: values differ` (exit 1) | The array payloads differ. | Ingest the source again into a new store. Compare again. |
| `array <path>: attrs[<key>] <missing> != 'K'` (exit 1) | A public attribute differs, or one store lacks it. | Decide which store holds the intended attribute. |

## What's Next

- **Next task:** [Compare Two Zarr Stores Bit For Bit](compare-strict.md) proves that a copy holds the same bits.
- **Task:** [Validate A Zarr Group](validate.md) reads the shape, the chunks and the markers of one group.
- **Task:** [Compare Two Snapshots](../snapshots/compare.md) compares the metadata of one product at two points.
- **Concept:** [Reproducibility](../../concepts/reproducibility.md) explains when two ingests give equal values or equal bytes.
- **Reference:** [`compare_zarr_stores`][firecube.plugin_sdk.compare_zarr_stores] lists the fields that the comparison covers.
