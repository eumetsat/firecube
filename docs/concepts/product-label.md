# Product Label

Read this page if you meet the refusal "records no product label". It explains what the label is, who records it and why commands check it. After it, you can say which commands need a label.

## The Label

A store records its product label once, in the file `.firecube/product.json`. The file holds the label and the time of the stamp:

```json
{"product": "MY_PRODUCT", "stamped_at": 1796304690.2102458}
```

Nothing rewrites the file. The run records and the claims of the store carry the same label.

The label is not the name of the directory. The CLI never infers the label from the URI path.

## Who Records The Label

The first control-plane write of a store creates the stamp. Several commands make that write. Among them are:

- `firecube adopt` records the label of a store that Firecube did not write.
- The first write of `firecube ingest` records the label of a new store.
- `firecube zarr preallocate` and `firecube zarr index rebuild` record the label of a store that holds no label.
- `firecube archive restore` records the label of the archive in the restored store.

The command takes the label from the first source that names one. The sources are the option `--product-name`, the key `default_product_name` of the configuration file and the `PRODUCT_NAME` of the plugin. If no source names a label, the command fails. `firecube adopt` requires `--product-name`.

A store without a stamp takes the label that all its run records and held claims agree on. If they name more than one label, Firecube refuses to guess.

## Why Commands Check The Label

The label ties every record of a store to one product name. A command that reads the label back cannot write records under a second name. The exclusive maintenance claim binds the recorded label, so a second spelling of the URI cannot bypass the claim.

A store without a label has no such name to check. A command that writes to it would have to invent one. Most commands refuse instead.

## A Command Without A Label

A command that takes `--target` reads the recorded label back. If the store records no label, most commands exit 2 and write nothing.

### Example: The Refusal And The Fix

This example uses a Zarr store that Firecube did not write. It holds the data and no `.firecube/` directory. The command `firecube chunks list` reads the label and finds none:

```console
firecube chunks list --target file:///data/products/u.zarr
echo $?
```

```text
Error: The product at file:///data/products/u.zarr records no product label. Record one with firecube adopt --target file:///data/products/u.zarr --product-name <label>.
2
```

The message names the fix. The command `firecube adopt` records the label. Off a terminal, it needs `--yes-i-really-mean-it`. The run ID that the command prints differs on every run:

```console
firecube adopt --target file:///data/products/u.zarr --product-name MY_PRODUCT --yes-i-really-mean-it
cat /data/products/u.zarr/.firecube/product.json
```

```text
adopted the store as product MY_PRODUCT (run adopt-1f4ac321-efbb-42e8-84b5-f9b60da28e06, Zarr format 3)
{"product": "MY_PRODUCT", "stamped_at": 1796304690.2102458}
```

The store now records the label. The command `firecube chunks runs list` lists the adopt run:

```console
firecube chunks runs list --target file:///data/products/u.zarr
```

```text
Run ID                               Status     State    Parts Events
--------------------------------------------------------------------------------
adopt-1f4ac321-efbb-42e8-84b5-f9b60da28e06 complete   active   2     2
```

### Commands That Open A Store Without A Label

Some commands open a store that records no label. Among them are:

- `adopt`, which records the label.
- `ingest`, `zarr preallocate`, `zarr slots`, `zarr index rebuild` and `archive restore`, which record or resolve a label as they write.
- `archive create`, which opens the store under its normalised URI.
- `zarr validate`, `parquet validate`, `parquet consolidate`, `catalog intake`, `advise batch-size` and `advise compliance`, which only read.

Three more cases differ. `zarr compare` takes two URIs and opens no labelled product. A `firecube chunks` command given a base URI skips each store that records no label. The new product of `zarr rechunk` takes its label from the source or from `--product-name`.

### A Second Label

If the store records a label and the command passes another `--product-name`, the command exits 2. The refusal names both labels. `firecube zarr rechunk` is the exception: its `--product-name` names the label of the new product.

## How Adopt Records The Label

Adopt stamps the label of a store that records none. For a store that records a label already, the outcome depends on the label and the files of the store:

- If the store has a control plane and records the label that you pass, adopt changes nothing. It prints `nothing to adopt`.
- If the store holds only `product.json` with that label, adopt creates the schema and the ledger. It also records an adopt run.
- If the store records another label, adopt exits 2 and writes nothing.

[Adopt A Foreign Store](../operations/zarr/adopt-a-foreign-store.md) lists the outcomes for each state of the store.

## Next Steps

- **Task:** [Adopt A Foreign Store](../operations/zarr/adopt-a-foreign-store.md) records the label of a store that Firecube did not write.
- **Next concept:** [Control Plane (ChunkManager)](control-plane.md) shows where the label sits among the records of the control plane.
- **Next concept:** [Exclusive Maintenance](maintenance-runs.md) explains how the claim binds the recorded label.
- **Reference:** [Target And Label](../reference/cli-conventions.md#target-and-label) lists the options that name the label.
