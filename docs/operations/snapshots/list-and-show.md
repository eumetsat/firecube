# List And Show Snapshots

Operators use `firecube snapshot list` and `firecube snapshot show` to find the snapshots of a product and to read one record.

## Prerequisites

Meet the [shared prerequisites](index.md#prerequisites). Both commands read only. They take no claim and write nothing.

## List Snapshots

```bash
firecube snapshot list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

The command prints one line per snapshot, oldest first:

```text
363fbaab31068ed2d347027317e7d2cc95cfbe5117b86a1ca73a8c3ece67d9cb  2026-11-11T17:27:11+00:00  observation  cli  run=-
0be50a13394310185f0d04a0ba6d500bb555f9ec74e3a358908962e3ac589645  2026-11-11T17:27:12+00:00  coherent  zarr-metadata-revision-before  run=zarr-metadata-revision-2041fd85-601d-4140-b158-637ed7102c45
```

A product with no snapshot prints `No metadata snapshots` and exits 0.

## Show One Snapshot

Pass the full 64-digit identifier from `snapshot list`, or `latest`.

```bash
firecube snapshot show latest \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output resembles:

```text
Snapshot:     0be50a13394310185f0d04a0ba6d500bb555f9ec74e3a358908962e3ac589645
Parent:       363fbaab31068ed2d347027317e7d2cc95cfbe5117b86a1ca73a8c3ece67d9cb
Manifest:     7a6d466a97073c1cfa9123dafe021d035ba1078ccd150c548efa9c7338f4b78c
Taken:        2026-11-11T17:27:12+00:00
Consistency:  coherent
Trigger:      zarr-metadata-revision-before
Run:          zarr-metadata-revision-2041fd85-601d-4140-b158-637ed7102c45
Inventory:    none
Documents:    3
  .firecube/schema.json  firecube_schema  87 B  sha256:6986a755f962
  temperature/zarr.json  v3_array  714 B  sha256:0bf3d65fdb72
  zarr.json  v3_group  1200 B  sha256:40b77dfff251
```

The `Consistency` line shows `observation` or `coherent`. See [Read The Consistency](take.md#read-the-consistency).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `is not a snapshot id: expected 64 lowercase hex digits` | The argument is a prefix or contains capital letters. | Copy the full identifier from `snapshot list`, or pass `latest`. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. The command wrote nothing. | Run `firecube adopt`. See [Product Label](../../concepts/product-label.md). |
| `No metadata snapshots` | The product has no snapshot. | Run `snapshot take`. See [Take A Snapshot](take.md). |
| Exit 1 from `show` | The identifier names no snapshot of this product. | Run `snapshot list` and copy an identifier. |

## Next Steps

- **Next task:** [Compare Two Snapshots](compare.md) shows what differs between two snapshots.
- **Next task:** [Restore A Snapshot](restore.md) puts the documents of a snapshot back.
- **Task:** [Take A Snapshot](take.md) captures the metadata documents of a product.
- **Task:** [Snapshots](index.md) lists the actions.
