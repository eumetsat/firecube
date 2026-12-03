# Compare Releases

Operators use `firecube release diff` to see what differs between a release and the live cube, or between two releases.

The command reads only. It takes no claim and hashes no data.

## Prerequisites

- Make sure that each release that you name exists. Run `firecube release list`.
  See [List And Show Releases](list-and-show.md).

## Compare A Release With The Live Cube

```bash
firecube release diff 2.0.0 \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

## Compare Two Releases

With a second version, the later side is that release:

```bash
firecube release diff 2.0.0 2.1.0 \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

## Read The Result

The command exits 0 whether or not the sides differ. It exits 1 when a named
release does not exist. The output has four sections: the metadata documents, the
metadata revisions, the data extent and the data objects. Add `-f json` for these
keys:

- `before` and `after`. The value of `after` is `null` for the live cube.
- `metadata`, with `added`, `removed`, `changed`, `nodes`, `unparsed`, `before` and
  `after`.
- `metadata_revisions`, with the lists `added` and `removed`.
- `extent`, a list of arrays whose shape differs, with `path`, `before` and `after`.
- `objects`, with `added`, `removed` and `changed`, or `null`.
- `objects_not_compared`, the reason that `objects` is `null`, or `null`.

Firecube compares the data objects only when both sides carry an inventory of the
same kind. Two cases are not compared:

- The later side is the live cube. The text reads `the live cube has no inventory`.
- One release is copied and the other is pinned. The text reads `the two
  inventories record different kinds of object identity`.

## Limits Of The Comparison

- The list of data objects includes keys under `.firecube/`.
- Between two pinned releases, an object that was rewritten with the same bytes
  reads as changed, because its version identifier is new.
- An array document that Firecube cannot parse counts as absent in the extent.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `product … has no release '…'` (exit 1) | A named release does not exist. | See [List And Show Releases](list-and-show.md#failure-recovery). |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. | See [Create A Release](create.md#failure-recovery). |

## Next Steps

- **Next task:** [Verify A Release](verify.md) verifies a release against its inventory.
- **Task:** [Snapshot Metadata](../snapshots/compare.md) compares two snapshots of the metadata.
- **Task:** [Releases](index.md) lists the actions.
