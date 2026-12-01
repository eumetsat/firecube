# Take A Snapshot

Operators use `firecube snapshot take` to capture the metadata documents of a product. After this page, you can take a snapshot, pin a source with an inventory and read the consistency.

## Prerequisites

Meet the [shared prerequisites](index.md#prerequisites). Stop every writer of the product first.

## Take A Snapshot

```bash
firecube snapshot take \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output resembles:

```text
Snapshot:     a899640037411f64…
Parent:       -
Manifest:     905e4db085a7c417…
Taken:        2026-11-04T00:31:43+00:00
Consistency:  observation
Trigger:      cli
Run:          -
Inventory:    none
```

The sample shortens each identifier. Firecube prints 64 hexadecimal digits.

The command reads no chunk. It creates the directory `.firecube/metadata/` in the store and writes nothing else. The [Control-Plane Spec](../../../reference/control-plane-spec.md#metadata-snapshots-metadata) describes the layout of that directory.

Add `-f json` to print the record as JSON with sorted keys.

## Take A Snapshot With An Inventory

Add `--inventory` to record the size and the sha256 digest of every object. A rechunk uses such a snapshot as the pin of its source. See [Pin A Source](#pin-a-source).

```bash
firecube snapshot take \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --inventory
```

The output has the same lines as in [Take A Snapshot](#take-a-snapshot). The `Inventory` line shows the identifier of the inventory instead of `none`.

The command reads every object of the product, chunks included, and hashes each object in blocks. The run time grows with the size of the store. The inventory lists every object except the files under `.firecube/claims/` and the write temporaries. The command stores the inventory as a file in `.firecube/releases/inventories/`. The record of the snapshot names that file.

The command reads the metadata documents before and after it hashes the objects. If a metadata document changed in between, the command writes nothing and exits 1. Stop every writer first. The inventory is a coherent cut only while no writer runs.

## Pin A Source

A pin is the reference that detects a change of a source during a long copy. A writer outside Firecube can change an object while `firecube zarr rechunk` copies the source. The command compares the source with its pin after the copy. See [Rechunk A Zarr Product](../../../concepts/zarr-products/rechunk-gates.md#the-pin).

Two records pin a source:

- A snapshot that you take with `--inventory`. After the copy, the command hashes the source again and compares it with the inventory. This costs one extra read of the source.
- A pinned release that you make with `firecube release create --retain-versions`. It records the version identifier of every object on a versioned S3 bucket. Every payload read during the copy names the recorded version.

With a pinned release, the checks of the metadata documents read the live source. The verification of the output also reads the live source. A pinned release needs the `fsspec` storage driver. See [Retain As Object Versions](../../releases/create.md#retain-as-object-versions).

A release that copies the product with `--output` does not pin the source.

These rules decide which pin holds the source:

- The pin with the newest snapshot holds the source.
- A newer snapshot without an inventory does not remove an older pin.
- If the live metadata documents differ from the documents of the pin, the command refuses and exits 1. Take a new snapshot with `--inventory`.
- If the source has no pin, the command refuses and exits 2. The message names `firecube snapshot take --inventory`.

## Preview A Snapshot

Add `--dry-run` to `snapshot take`. The command prints the number of documents, the manifest and the parent that the snapshot would record. It writes nothing.

```bash
firecube snapshot take \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --dry-run
```

Expected output resembles:

```text
Dry run: nothing is written.
Label:        MY_PRODUCT (recorded)
Documents:    7
Parent:       -
Manifest:     bfb4d73c990e06806cb6a2524a051c7468785fe6d10f625deae2ac7f3cdfd074
Would write:  up to 7 blobs, one manifest, one record and refs/latest.json; an existing blob is kept
```

With `--dry-run` and `--inventory`, the command hashes every object and prints their count. It writes nothing:

```text
Dry run: nothing is written.
Label:        MY_PRODUCT (recorded)
Documents:    3
Parent:       -
Manifest:     1ce8a782c18f694fbb2a4dd3ccfce07bf0b7c6e53b14f67a583739d587068b7b
Would write:  up to 3 blobs, one manifest, one record and refs/latest.json; an existing blob is kept
Inventory:    would write one digest inventory of 23 objects
```

## Read The Consistency

The `Consistency` line shows how far you can trust a snapshot:

- `observation`: the command took no claim. A writer that runs at the same time can make the snapshot mix states.
- `coherent`: a maintenance run took the snapshot while it held the exclusive claim. The claim refuses the Firecube writers that check it. It does not stop the writers listed in [Maintenance Operations](../../maintenance/index.md#prerequisites).

`snapshot take` always makes an `observation`. `zarr metadata set`, `zarr metadata apply`, `snapshot restore` and `release create` make `coherent` snapshots. See [Change Zarr Metadata](../change-metadata.md), [Restore A Snapshot](restore.md) and [Create A Release](../../releases/create.md).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. The command wrote nothing. | Run `firecube adopt`. See [Product Label](../../../concepts/product-label.md). |
| A snapshot that mixes old and new values | A writer ran while `snapshot take` read the documents. | Stop the writers. Take the snapshot again. |
| `--inventory` exits 1 and names a changed document | A metadata document changed while the command hashed the objects. | Stop the writers. Run the command again. |

## Next Steps

- **[List And Show Snapshots](list-and-show.md)** — find the snapshot that you took
- **[Rechunk A Zarr Product](../rechunk/index.md)** — copy a product into another layout from a snapshot with an inventory
- **[Create A Release](../../releases/create.md)** — bind a coherent snapshot to a version name
- **[Snapshots](index.md)** — the list of actions
