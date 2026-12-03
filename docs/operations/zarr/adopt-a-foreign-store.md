# Adopt A Foreign Store

This page is for operators who hold a Zarr store that Firecube did not write, such as an xarray store. After it, you can adopt the store with `firecube adopt` and run the Firecube maintenance commands on it.

Adoption records the store as an imported product with unverified chunks. It writes `.firecube/schema.json`, the product label in `.firecube/product.json` and one `adopt` run. It writes no Zarr document, no chunk and no resolved-index record. It invents no history of ingested spans.

A real `zarr metadata set`, `zarr metadata apply` and `release create` need the control plane that adoption writes. Most commands also refuse a store that records no product label.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Make sure that you can write to the store.
- Stop every writer of the store. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- Make sure that the store has a root group document: `zarr.json` for Zarr format 3, or `.zgroup` for Zarr format 2.
- Choose the product label. See [Product Label](../../concepts/product-label.md).

The commands on this page use the path `/data/products/MY_PRODUCT.zarr`. The tutorial [Change Metadata Of An Adopted Store](change-metadata-of-an-adopted-store.md#1-create-the-sample-store) creates a sample store at that path. Use your own store and change the path if you prefer.

## Adopt The Store

1. Preview the adoption. A dry run writes nothing and makes the same refusals as the real run. A held claim, an unfinished run or a damaged run refuses it with exit 1:

   ```bash
   firecube adopt \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --product-name MY_PRODUCT \
     --dry-run
   ```

   Expected output resembles:

   ```text
   would adopt the store as product MY_PRODUCT in one adopt run (Zarr format 2); nothing is written
   product label MY_PRODUCT would be recorded
   ```

2. Adopt the store. On a terminal, the command asks for confirmation. Off a terminal, the command exits 2 until you add `--yes-i-really-mean-it`:

   ```bash
   firecube adopt \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --product-name MY_PRODUCT \
     --yes-i-really-mean-it
   ```

   Expected output for a Zarr format 2 store resembles:

   ```text
   adopted the store as product MY_PRODUCT (run adopt-63a5a61d-…, Zarr format 2)
   Warning: the store of product MY_PRODUCT is Zarr format 2. Firecube cannot append to it, so ingest and preallocate do not support this store. Upgrade it to Zarr format 3 with firecube zarr upgrade before you ingest into it.
   ```

   The command prints the warning on stderr, after the line that names the run. The adoption succeeds and exits 0. A Zarr format 3 store prints the first line only.

   Add `-f json` to print the result as JSON on stdout. The progress lines then go to stderr.

3. List the runs of the product:

   ```bash
   firecube chunks runs list --target "file:///data/products/MY_PRODUCT.zarr"
   ```

   Expected output resembles:

   ```text
   Run ID                               Status     State    Parts Events
   --------------------------------------------------------------------------------
   adopt-4d47c395-186c-494b-9a7f-f443999d852a complete   active   2     2
   ```

## Read The Result Of A Repeated Adoption

If the store is a product already, the command writes no run and exits 0:

```text
product MY_PRODUCT already has a control plane; nothing to adopt
```

If that store records no label, the command stamps the label and prints a second line:

```text
recorded product label MY_PRODUCT
```

If the store records another label, the command exits 2 and writes nothing:

```text
Error: Product label 'OTHER' is refused: the product at file:///data/products/MY_PRODUCT.zarr records the label 'MY_PRODUCT'.
```

## Know What Adoption Does Not Create

Adoption writes no resolved-index record. Directly after it, `firecube zarr index show` exits 1 and prints `No index record found`. Three commands write the record: `ingest`, `zarr preallocate` and `zarr index rebuild`. See [The Resolved Index](../../concepts/output-formats/zarr/resolved-index.md#which-commands-write-the-record).

A Zarr format 2 store refuses every data writer. The refusal exits 2, comes before any write and names `firecube zarr upgrade`. See [Upgrade A Zarr v2 Store To v3](upgrade/index.md).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `the store has no root group document (zarr.json or .zgroup)` | The target is not a Zarr store, or the path is wrong. The command wrote nothing. | Correct the `--target` path. Create the root group, then adopt again. |
| `Warning: the store of product … is Zarr format 2` | The store is Zarr format 2. Firecube cannot append to it. | Run `firecube zarr upgrade` before you ingest into the store. `adopt`, `release create` and `snapshot take` still work on the store. |
| `records no product label. Record one with firecube adopt` (exit 2) | A command found a store that records no label. It wrote nothing. | Run `firecube adopt`. Run the command again. |
| `Product label 'OTHER' is refused` (exit 2) | The store records another label. | Pass the recorded label. See [Product Label](../../concepts/product-label.md). |

## Next Steps

- **Task:** [Change Metadata Of An Adopted Store](change-metadata-of-an-adopted-store.md) — tutorial: add a title and compare snapshots
- **Next task:** [Take A Snapshot](../snapshots/take.md) — record the state of the adopted store
- **Next task:** [Change Zarr Metadata](change-metadata.md) — change attributes of an adopted store
- **Task:** [Adopt And Index](adopt-and-index.md) — read the resolved index of the product
- **Task:** [Zarr Products](index.md) — choose the next command for the adopted store
