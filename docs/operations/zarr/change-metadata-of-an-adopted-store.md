# Change Metadata Of An Adopted Store

Operators use this tutorial to adopt a Zarr store that xarray wrote and add a title to it. After it, you compare the snapshots from before and after the change. You also read the store with plain zarr and xarray.

## Before You Begin

- Install `xarray`, `zarr` and `jq` in the environment of Firecube.
- Stop every writer of the store. See [Before You Run A Maintenance Command](../maintenance/index.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. The tutorial writes the scratch store `out/adopted.zarr`.

## Step 1: Create The Foreign Store

Create a Zarr format 2 store with xarray. Firecube did not write it.

```python
import numpy as np
import xarray as xr

ds = xr.Dataset(
    {"temperature": ("time", np.arange(24.0))},
    coords={"time": np.arange(24)},
)
ds.to_zarr("out/adopted.zarr", zarr_format=2, consolidated=True)
```

The call prints nothing. The directory `out/adopted.zarr` holds the files `.zgroup` and `.zmetadata` and the arrays `temperature` and `time`.

## Step 2: Read The Store Before The Change

Save the code that reads the store with plain zarr and xarray. Run it. Step 8 runs it again.

```bash
cat > read_store.py <<'PY'
import xarray as xr
import zarr

path = "out/adopted.zarr"
group = zarr.open_group(path, mode="r", use_consolidated=True)
print("zarr format:", group.metadata.zarr_format)
print("zarr title:", dict(group.attrs).get("title"))
ds = xr.open_zarr(path, consolidated=True)
print("xarray title:", ds.attrs.get("title"))
print("temperature sum:", float(ds["temperature"].sum()))
PY
python read_store.py
```

```text
zarr format: 2
zarr title: None
xarray title: None
temperature sum: 276.0
```

## Step 3: Adopt The Store

Adoption gives the store a product label and a control plane. [Adopt A Foreign Store](adopt-a-foreign-store.md) covers the options.

=== "CLI"

    ```bash
    firecube adopt \
      --target "file://${PWD}/out/adopted.zarr" \
      --product-name my_product \
      --yes-i-really-mean-it
    ```

    ```text
    adopted the store as product my_product (run adopt-9ba2b884-eebd-4baa-94ff-3ef657aeb780, Zarr format 2)
    Warning: the store of product my_product is Zarr format 2. Firecube cannot append to it, so ingest and preallocate do not support this store. Upgrade it to Zarr format 3 with firecube zarr upgrade before you ingest into it.
    ```

=== "Python"

    {{ python_example("Product.adopt", "adopted-adopt") }}

The warning says that Firecube cannot append to a Zarr format 2 store. This tutorial changes metadata only.

## Step 4: Preview The Change

Add `--dry-run` to see the plan. The plan writes two documents. The dry run leaves the store unchanged.

=== "CLI"

    ```bash
    firecube zarr metadata set title="Daily temperature" \
      --target "file://${PWD}/out/adopted.zarr" \
      --dry-run
    ```

    ```text
    set /:title
    class /:title: descriptive, allowed
    write .zattrs
    write .zmetadata (consolidated image)
    planned outcome: executed
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.set", "adopted-preview") }}

## Step 5: Run The Change

Run the command without `--dry-run`. On a terminal, the command asks for confirmation. Off a terminal, add `--yes-i-really-mean-it`.

=== "CLI"

    ```bash
    firecube zarr metadata set title="Daily temperature" \
      --target "file://${PWD}/out/adopted.zarr" \
      --note "add the title" \
      --yes-i-really-mean-it
    ```

    ```text
    set /:title
    class /:title: descriptive, allowed
    write .zattrs
    write .zmetadata (consolidated image)
    outcome: executed
    before snapshot cc3e1c1f1e79e568940631bfedff461fcc60aa195b0b5f2fec1e2abad6d722a2
    wrote 2 of 2 planned documents
    step firecube:ad-hoc-e5edcc47-9dee-414b-909b-75c5139e1175 executed in run zarr-metadata-revision-02e42d3f-4092-4117-9f26-1c7989ac4dab
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.set", "adopted-set") }}

The line `before snapshot` names the snapshot from before the change. The run takes no snapshot after the change.

## Step 6: Take A Snapshot After The Change

=== "CLI"

    ```bash
    firecube snapshot take --target "file://${PWD}/out/adopted.zarr"
    ```

    ```text
    Snapshot:     d569dad75c27807cc22a9ba7a638b88fdd2db721e7aa4435235f2e085119671d
    Parent:       cc3e1c1f1e79e568940631bfedff461fcc60aa195b0b5f2fec1e2abad6d722a2
    Manifest:     b312f9390adf9481dae83fe096f4441d9050cd6b09a1be8ffad12d1f18ab535b
    Taken:        2026-12-04T11:34:05+00:00
    Consistency:  observation
    Trigger:      cli
    Run:          -
    Inventory:    none
    ```

=== "Python"

    {{ python_example("ProductSnapshot.take", "adopted-snapshot") }}

The line `Parent` is the snapshot from before the change.

## Step 7: Compare The Snapshots

Read the oldest snapshot id. Compare it with the newest snapshot.

=== "CLI"

    ```bash
    BEFORE=$(firecube snapshot list --target "file://${PWD}/out/adopted.zarr" -f json | jq -r '.[0].snapshot_id')
    firecube snapshot diff "$BEFORE" latest --target "file://${PWD}/out/adopted.zarr"
    ```

    ```text
    Before:  cc3e1c1f1e79e568940631bfedff461fcc60aa195b0b5f2fec1e2abad6d722a2
    After:   d569dad75c27807cc22a9ba7a638b88fdd2db721e7aa4435235f2e085119671d
    ~ .zattrs
    ~ .zmetadata
    Nodes:
      Node: (root)
        attribute added: firecube_last_modifier = {"at": "2026-12-04T11:34:04.603361+00:00", "distribution": "firecube", "operation": "zarr_metadata_revision", "run_id...
        attribute added: title = "Daily temperature"
    ```

=== "Python"

    {{ python_example("ProductSnapshot.diff", "adopted-diff") }}

Two documents changed. Two root attributes appeared, your `title` and `firecube_last_modifier`. No array document changed.

## Step 8: Read The Store After The Change

Run the code of step 2 again:

```bash
python read_store.py
```

```text
zarr format: 2
zarr title: Daily temperature
xarray title: Daily temperature
temperature sum: 276.0
```

Both libraries read the new title. The sum of the data is the same as before the change.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The store has no product label. | Run step 3. |
| `Confirmation required: zarr metadata set changes the store.` (exit 2) | The command ran off a terminal without confirmation. | Preview with `--dry-run`. Then add `--yes-i-really-mean-it`. |
| `Product label '…' is refused` (exit 2) | The store records another label. | Pass the label that the store records. See [Product Label](../../concepts/product-label.md). |

## What's Next

- **Next task:** [Change Zarr Metadata](change-metadata.md) covers the options, the attribute classes and recovery.
- **Next task:** [Create A Copied Release](../releases/create-a-copied-release.md) names the state after the change.
- **Task:** [Compare Two Snapshots](../snapshots/compare.md) compares any two snapshots of a product.
- **Concept:** [Metadata Snapshots](../../concepts/versioning/metadata-snapshots.md) explains what a snapshot holds.
- **Reference:** [`firecube zarr metadata set`](../../reference/cli.md) lists every option.

## Clean Up

Remove the scratch store and the script:

```bash
rm -r out/adopted.zarr read_store.py
```
