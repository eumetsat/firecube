# Compare Two Snapshots

Operators use `firecube snapshot diff` to see which metadata documents and which node attributes differ between two snapshots of a product.

## Prerequisites

Meet the [shared prerequisites](index.md#prerequisites). The command reads only. It takes no claim and writes nothing.

## Compare Two Snapshots

```bash
firecube snapshot diff <before-id> latest \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Each of the two arguments is a full identifier or `latest`. Find an identifier with [List And Show Snapshots](list-and-show.md).

A metadata revision takes a snapshot before it writes and none after. To compare the state before a metadata revision with the state after it, follow these steps:

1. Run `snapshot take` after the metadata revision.
2. Compare the before snapshot of the metadata revision with `latest`.

Expected output resembles:

```text
Before:  0be50a13394310185f0d04a0ba6d500bb555f9ec74e3a358908962e3ac589645
After:   7f47d0a046c01459ff7284e14bcb6f1da9658ce084082f884d1b642bac1e9d23
~ zarr.json
Nodes:
  Node: (root)
    attribute added: firecube_last_modifier = {"at": "2026-11-11T17:27:12.147200+00:00", "distribution": "firecube", "operation": "zarr_metadata_revision", "run_id...
    attribute added: title = "Daily"
```

The first block lists the changed documents. `+` marks an added document, `-` a removed document and `~` a changed document.

The `Nodes:` block lists the changes inside each node document. Firecube shortens a long value in this listing.

If the snapshots are equal, the command prints `No differences`. The command exits 0 whether or not the snapshots differ.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `is not a snapshot id: expected 64 lowercase hex digits` | The argument is a prefix or contains capital letters. | Copy the full identifier from `snapshot list`, or pass `latest`. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. The command wrote nothing. | Run `firecube adopt`. See [Product Label](../../concepts/product-label.md). |
| Exit 1 from `diff` | An identifier names no snapshot of this product. | Run `snapshot list` and copy an identifier. |

## Next Steps

- **Next task:** [Restore A Snapshot](restore.md) puts the documents of a snapshot back.
- **Task:** [Change Zarr Metadata](../zarr/change-metadata.md) changes attributes and gives a coherent snapshot of the state before the change.
- **Task:** [List And Show Snapshots](list-and-show.md) finds the identifier of a snapshot.
- **Task:** [Snapshots](index.md) lists the actions.
