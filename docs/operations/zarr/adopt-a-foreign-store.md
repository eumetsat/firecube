# Adopt A Foreign Store

Operators use this task to adopt a Zarr store that Firecube did not write, such as an xarray store. After it, the store has a product label, a control plane and one `adopt` run, and the maintenance commands accept it.

The adoption records the store as an imported product with unverified chunks. It writes no Zarr document, no chunk and no resolved-index record.

## Before You Begin

- Stop every writer of the store. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Make sure that the store has a root group document: `zarr.json` for Zarr format 3, or `.zgroup` for Zarr format 2.
- Choose the product label. See [Product Label](../../concepts/product-label.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or in any directory built the same way. On S3, substitute your target URI.

The examples adopt `out/foreign.zarr`. Create the store with xarray:

```python
import numpy as np
import xarray as xr

ds = xr.Dataset(
    {"temperature": ("time", np.arange(24.0))},
    coords={"time": np.arange(24)},
)
ds.to_zarr("out/foreign.zarr", consolidated=False)
```

## Step 1: Preview The Adoption

Add `--dry-run` to see what the command records. A dry run leaves the store unchanged and makes the same refusals as the real run.

=== "CLI"

    ```bash
    firecube adopt \
      --target "file://${PWD}/out/foreign.zarr" \
      --product-name foreign \
      --dry-run
    ```

    ```text
    would adopt the store as product foreign in one adopt run (Zarr format 3); nothing is written
    product label foreign would be recorded
    ```

=== "Python"

    {{ python_example("Product.adopt", "preview") }}

## Step 2: Adopt The Store

Run the command without `--dry-run`. On a terminal, the command asks for confirmation. Off a terminal, the command exits 2 until you add `--yes-i-really-mean-it`.

=== "CLI"

    ```bash
    firecube adopt \
      --target "file://${PWD}/out/foreign.zarr" \
      --product-name foreign \
      --yes-i-really-mean-it
    ```

    ```text
    adopted the store as product foreign (run adopt-1879f683-d383-4688-b1a4-5ac02c19b9f7, Zarr format 3)
    ```

=== "Python"

    {{ python_example("Product.adopt", "adopt") }}

## Step 3: Verify The Adoption

List the runs of the product. The list holds one `adopt` run with the status `complete`.

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/foreign.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    adopt-1879f683-d383-4688-b1a4-5ac02c19b9f7 complete   active   2     2     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-adopt-runs") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Confirmation required: adopt changes the store.` (exit 2) | The command ran off a terminal without `--yes-i-really-mean-it`. | Preview with `--dry-run`. Then add the option. |
| `the store has no root group document (zarr.json or .zgroup)` (exit 1) | The target holds no Zarr root group. The command wrote nothing. | Correct the `--target` path. Create the root group. Adopt again. |
| `Warning: the store of product … is Zarr format 2.` | Firecube cannot append to a Zarr format 2 store. The adoption succeeded. | Run `firecube zarr upgrade` before you ingest. See [Run The Zarr v2 To v3 Upgrade](upgrade/run.md). |
| `product … already has a control plane; nothing to adopt` (exit 0) | The store is a product already. The command wrote no run. | None. |
| `Product label 'other' is refused` (exit 2) | The store records another label. | Pass the recorded label. See [Product Label](../../concepts/product-label.md). |
| `Cannot run adopt for product …: active write claim(s) exist` (exit 1) | Another process holds a claim on the store. | Stop that process. If none runs, see [Clear A Blocking Claim](../recover/clear-a-blocking-claim.md). |
| `name more than one label, …, and the product has no label stamp` | The run records of the store name two labels, and `--product-name` is neither. | Pass one of the labels that the message names. |
| `No recovery command runs on a store with no label stamp whose records name several labels` | A run that has not ended or a held claim blocks the label. No command can release it on this store. | Stop its process. Remove every record and directory that the message names, including attempt markers. Then run `firecube adopt --product-name` again with the label that the message names. |
| `No index record found` (exit 1, from `firecube zarr index show`) | The adoption writes no resolved-index record. | Run `firecube zarr index rebuild`. See [Rebuild The Resolved Index](resolved-index/rebuild.md). |
| `records no product label. Record one with firecube adopt` (exit 2) | A command found a store that records no label. | Run `firecube adopt` on the store. Then run the command again. |

## What's Next

- **Next task:** [Rebuild The Resolved Index](resolved-index/rebuild.md) writes the record that the adoption does not write.
- **Next task:** [Take A Snapshot](../snapshots/take.md) records the state of the adopted store.
- **Next task:** [Change Zarr Metadata](change-metadata.md) edits the attributes of the adopted store.
- **Concept:** [Product Label](../../concepts/product-label.md) explains the label that the store records.
- **Reference:** [`Product.adopt`][firecube.Product.adopt] lists the keywords and the exceptions.
