# Prepare A Source For A Rechunk

Operators use this checklist to make a finished Zarr product ready as the source of a rechunk. After it, the source records a label and has a pin, and the output URI is free.

## Before You Begin

- Stop every writer of the source. The exclusive maintenance claim does not stop a process that already writes. See [Before You Run A Maintenance Command](../../maintenance/index.md).
- If the source is on S3, configure the credentials. See [Configure S3 Access](../../s3-access.md).

The examples run in the directory of the learning path. The source is `out/quickstart_plugin_out.zarr`, and the output is `out/series.zarr`. On S3, substitute your target URI.

## Step 1: Check The Label

The rechunk reads the product label from the source. Read the file that records it:

```bash
cat out/quickstart_plugin_out.zarr/.firecube/product.json
```

```text
{"product": "quickstart_plugin", "stamped_at": 1796379436.1583693}
```

The value of `stamped_at` varies. If the file is missing, adopt the store first. See [Adopt A Foreign Store](../adopt-a-foreign-store.md).

## Step 2: Pin The Source

The rechunk refuses a source that has no pin. A snapshot with an inventory pins the source. Take one:

=== "CLI"

    ```bash
    firecube snapshot take \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --inventory
    ```

    ```text
    Snapshot:     5dca4ad48a397b1278329064ba14270d62852ac655ef130d994d771c07be4f42
    Parent:       -
    Manifest:     7b4bca350c922185ddbe59be340c00a7e152f20edcf7be693e6bd23645c93969
    Taken:        2026-12-04T10:17:16+00:00
    Consistency:  observation
    Trigger:      cli
    Run:          -
    Inventory:    e4bcac2b95a3d3ba90a2b7ec9dc64838ea8e7c7dd369ca6f718630c8a1cbd088
    ```

=== "Python"

    {{ python_example("ProductSnapshot.take", "pin-source") }}

The line `Inventory` shows the pin. A release that holds object versions also pins the source. A release that copies the product does not. If you change a metadata document after the pin, take the snapshot again. See [The Pin](../../../concepts/zarr-products/rechunk-gates.md#the-pin).

## Step 3: Check The Metadata Format

The source holds Zarr v3 documents or Zarr v2 documents. The rechunk writes Zarr v3 unless you add `--zarr-format 2`. List the metadata documents of the source:

```bash
find out/quickstart_plugin_out.zarr \( -name zarr.json -o -name .zgroup -o -name .zarray \) | sort
```

```text
out/quickstart_plugin_out.zarr/default/firecube_timestamp_state/zarr.json
out/quickstart_plugin_out.zarr/default/humidity_pct/zarr.json
out/quickstart_plugin_out.zarr/default/latitude/zarr.json
out/quickstart_plugin_out.zarr/default/longitude/zarr.json
out/quickstart_plugin_out.zarr/default/temperature_c/zarr.json
out/quickstart_plugin_out.zarr/default/timestamp/zarr.json
out/quickstart_plugin_out.zarr/default/zarr.json
out/quickstart_plugin_out.zarr/zarr.json
```

Every document is a `zarr.json`, so the source is Zarr v3. A source with `.zgroup` and `.zarray` documents is Zarr v2. Firecube refuses a source with both kinds. See [Resume An Interrupted Upgrade](../upgrade/resume.md).

## Step 4: Choose The Output

Choose an `--output` URI that does not exist, on the same storage as the source. List the directory that holds the output:

```bash
ls out
```

```text
quickstart_plugin_out.zarr
```

The output `out/series.zarr` is absent. The only exception is an output that holds an unfinished copy of the same source and layout. See [Resume A Rechunk](resume.md).

The output must lie outside the source and outside every other product. A copy in two stages writes a scratch array to `<output URI>.rechunk-scratch`. The scratch location follows the same rules. Only the Python argument `scratch` sets it. Firecube removes the scratch objects when the copy of the array ends.

## Failure Recovery

Every refusal comes before the first write. The source and the output stay as they were.

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The source records no label. | Run `firecube adopt`. Run the rechunk again. |
| `cannot be read under a stated guarantee` (exit 2) | The source has no pin. | Take a snapshot with `--inventory`. Run the rechunk again. |
| `changed since its snapshot` (exit 1) | A metadata document differs from the pin. | Take a snapshot with `--inventory`. Run the rechunk again. |
| `cannot read an object by version` (exit 1) | The newest pin is a release of object versions, and the driver is `obstore`. | Add `--storage-driver fsspec`, or take a snapshot with `--inventory`. |
| `The source holds both Zarr v3 and v2 metadata` (exit 1) | The source holds documents of both formats. | Finish or undo its upgrade. See [Resume An Interrupted Upgrade](../upgrade/resume.md). |
| `has a null v2 fill_value and lacks … chunks` (exit 1) | A v2 array has a null fill and a missing chunk. Its values are undefined. | Write every chunk of the array. Take a new snapshot with `--inventory`. |
| `lies inside the source` (exit 2) | The output lies inside the source, or holds it. | Choose an output beside the source. |
| `lies inside the product` (exit 2) | The output lies inside another product. | Choose an output outside every product. |
| `use different storage` (exit 2) | The output is on other storage than the source. | Choose an output on the storage of the source. |
| `The scratch location … lies inside the product …` (exit 2) | The scratch location lies inside a product, or holds the source. | Choose another output, so that its scratch location is free. |
| `cannot be resolved` (exit 2) | Firecube cannot resolve a local path, for example because of a symlink loop. | Fix the path. |
| `Permission denied` or a transport error (exit 4) | The check for an enclosing product cannot read a label record. | Fix the credentials or the connection. Run the command again. |

## What's Next

- **Next task:** [Plan And Run A Rechunk](plan-and-run.md) chooses the layout and runs the copy.
- **Task:** [Take A Snapshot](../../snapshots/take.md) states every option of `snapshot take`.
- **Concept:** [Rechunk Gates](../../../concepts/zarr-products/rechunk-gates.md) explains why the command refuses these sources.

