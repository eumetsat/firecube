# Run The Zarr v2 To v3 Upgrade

Operators use this task to convert a Zarr v2 store to Zarr v3 in place. After it, the store is a Zarr v3 product that the Firecube data writers accept.

## Before You Begin

- Stop every writer of the store. The exclusive maintenance claim does not stop a process that already writes. See [Before You Run A Maintenance Command](../../maintenance/index.md).
- Make sure that you can write to the store.
- If the store is on S3, configure the credentials. See [Configure S3 Access](../../s3-access.md). An anonymous or read-only bucket cannot be upgraded.

The command writes metadata documents only. It never moves or rewrites a chunk. To change the layout, see [Plan And Run A Rechunk](../rechunk/plan-and-run.md).

The examples run in the directory of the learning path. They use a sample Zarr v2 store, `out/legacy.zarr`, with 5 arrays and a consolidated `.zmetadata`. Create it:

```bash
python - <<"PY"
import xarray as xr

parts = [xr.open_dataset(f"sample_data/sample0{i}.nc") for i in range(1, 5)]
xr.concat(parts, dim="timestamp").to_zarr("out/legacy.zarr", zarr_format=2, consolidated=True)
PY
```

## Step 1: Adopt The Store

The upgrade needs a product label. A store that Firecube did not write records none. Adopt the store. The command gives it a control plane and records the label:

=== "CLI"

    ```bash
    firecube adopt \
      --target "file://${PWD}/out/legacy.zarr" \
      --product-name legacy_product \
      --yes-i-really-mean-it
    ```

    ```text
    adopted the store as product legacy_product (run adopt-89837a30-cad5-444d-b38f-c8932e2c3d92, Zarr format 2)
    Warning: the store of product legacy_product is Zarr format 2. Firecube cannot append to it, so ingest and preallocate do not support this store. Upgrade it to Zarr format 3 with firecube zarr upgrade before you ingest into it.
    ```

=== "Python"

    {{ python_example("Product.adopt", "adopt-v2-store") }}

The warning names this upgrade. See [Adopt A Foreign Store](../adopt-a-foreign-store.md) for the options of `adopt`.

## Step 2: Preview The Upgrade

A dry run leaves the store unchanged and takes no claim. It checks the metadata, the presence of the chunks and the admission of the exclusive maintenance claim. It does not compare the views. A real run can still refuse a store that the preview accepts.

=== "CLI"

    ```bash
    firecube zarr upgrade \
      --target "file://${PWD}/out/legacy.zarr" \
      --dry-run
    ```

    ```text
    Error: The product at file:///tmp/firecube-docs/out/legacy.zarr records no product label. Record one with firecube adopt --target file:///tmp/firecube-docs/out/legacy.zarr --product-name <label>.
    ```

=== "Python"

    {{ python_example("ProductZarr.upgrade", "preview") }}

## Step 3: Run The Upgrade

In a terminal, the command asks for confirmation. Off a terminal, the command exits 2 until you add `--yes-i-really-mean-it`. The comparison reads the values of every array through both views. Plan the run time by the size of the store. The run id and the snapshot identifier vary.

=== "CLI"

    ```bash
    firecube zarr upgrade \
      --target "file://${PWD}/out/legacy.zarr" \
      --yes-i-really-mean-it
    ```

    ```text
    before snapshot 78966b374b0bc37eaed8b3619df1666950e00ce3047fa2f90a8062124892646c
    write humidity_pct/zarr.json
    write latitude/zarr.json
    write longitude/zarr.json
    write temperature_c/zarr.json
    write timestamp/zarr.json
    write zarr.json
    delete humidity_pct/.zattrs
    delete humidity_pct/.zarray
    delete latitude/.zattrs
    delete latitude/.zarray
    delete longitude/.zattrs
    delete longitude/.zarray
    delete temperature_c/.zattrs
    delete temperature_c/.zarray
    delete timestamp/.zattrs
    delete timestamp/.zarray
    delete .zmetadata
    delete .zattrs
    delete .zgroup
    wrote 6 of 6 v3 documents
    verified: the v2 and v3 views are equal on 5 arrays
    deleted 13 of 13 v2 documents
    upgraded product legacy_product to Zarr v3 in run upgrade-a38b0347-fe96-4f29-89b8-f876a9daa04f
    ```

=== "Python"

    {{ python_example("ProductZarr.upgrade", "run") }}

If the command stops before it prints the last line, see [Resume An Interrupted Upgrade](resume.md). Every upgrade run id begins with `upgrade-`.

## Step 4: Check The Result

List the files of the store. Only `zarr.json` documents remain, and the chunks are unchanged:

```bash
find out/legacy.zarr -type f -not -path "*/.firecube/*" | sort
```

```text
out/legacy.zarr/humidity_pct/0.0.0
out/legacy.zarr/humidity_pct/zarr.json
out/legacy.zarr/latitude/0
out/legacy.zarr/latitude/zarr.json
out/legacy.zarr/longitude/0
out/legacy.zarr/longitude/zarr.json
out/legacy.zarr/temperature_c/0.0.0
out/legacy.zarr/temperature_c/zarr.json
out/legacy.zarr/timestamp/0
out/legacy.zarr/timestamp/zarr.json
out/legacy.zarr/zarr.json
```

The root `zarr.json` now holds the consolidated image. The run keeps one snapshot, `upgrade-before`, which it takes before the first write. To see what changed, see [Compare Two Snapshots](../../snapshots/compare.md).

## Step 5: Run The Command Again

Check that nothing is left to do. The command exits 0 and leaves the store unchanged. Add `--format json` to read the result in a script. The progress lines go to `stderr`.

=== "CLI"

    ```bash
    firecube zarr upgrade \
      --target "file://${PWD}/out/legacy.zarr" \
      --yes-i-really-mean-it \
      --format json
    ```

    ```text
    product legacy_product holds Zarr v3 metadata only; nothing to upgrade
    {
      "before_snapshot": null,
      "created": [],
      "deleted": [],
      "outcome": "already-v3",
      "resumed_from": null,
      "run_id": null
    }
    ```

=== "Python"

    {{ python_example("ProductZarr.upgrade", "run-again") }}

The value of `outcome` is `upgraded`, `already-v3` or `dry-run`. After a run that carried on an earlier plan, `resumed_from` names the earlier run.

## Failure Recovery

Every refusal before the first write leaves the store as it was.

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. | Run `firecube adopt`. Run the upgrade again. |
| `cannot cross v2_to_v3` (exit 2) | A node has no v3 form. Examples are an array with the memory order `F`, a string dtype and a codec outside `bytes`, `zstd`, `blosc` and `crc32c`. The message lists every such node. | Change each listed array outside Firecube, or rechunk it into a new store. Run the upgrade again. |
| `holds both v3 and v2 metadata` (exit 1) | The store holds both formats, and no unfinished upgrade planned them. | Delete the documents of one format. Run the upgrade again. |
| `has a null v2 fill_value and lacks … chunks` (exit 1) | An array with a null fill lacks a chunk. A v3 reader would read the chunk as a fill value. | Write every chunk of the array. Run the upgrade again. |
| `holds its own consolidated image` (exit 1) | An array holds its own `.zmetadata`. No v3 document carries it. | Delete the `.zmetadata` of that array. Run the upgrade again. |
| `found the v3 view unequal to the v2 view` (exit 1) | The comparison found a difference. The command deleted the v3 documents it wrote. | Read the listed differences. Fix the v2 store. Run the upgrade again. |
| `non-terminal or unreadable run(s) exist` or `active write claim(s) exist` (exit 1) | A claim, an unfinished run or a damaged run blocks the upgrade. The preview refuses the same way. | Run the command that the message prints. Run the upgrade again. |

For a killed run, a storage error or a hand edit of a document, see [Resume An Interrupted Upgrade](resume.md#failure-recovery).

## What's Next

- **Next task:** [Refresh The Consolidated Metadata](../consolidate-metadata.md) after each later ingest that appends data.
- **Task:** [Resume An Interrupted Upgrade](resume.md) finishes a run that stopped.
- **Task:** [Change Zarr Metadata](../change-metadata.md) changes an attribute of the upgraded product.
- **Concept:** [Zarr v2 To v3 Migration](../../../concepts/zarr-products/v2-to-v3.md) explains the reasons behind the rules.

