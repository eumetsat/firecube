# Product Label

Read this page if you meet the refusal "records no product label". It explains what the label is, who records it and why commands check it. After it, you can say which commands need a label.

## What The Label Is

A store records its product label once, in the file `.firecube/product.json`. The file holds the label and the time of the stamp:

```json
{"product": "MY_PRODUCT", "stamped_at": 1796130681.7159636}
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

## What A Command Does Without A Label

A command that takes `--target` reads the recorded label back. If the store records no label, most commands exit 2 and write nothing:

```text
Error: The product at file:///data/products/MY_PRODUCT.zarr records no product label. Record one with firecube adopt --target file:///data/products/MY_PRODUCT.zarr --product-name <label>.
```

Some commands open a store that records no label. Among them are:

- `adopt`, which records the label.
- `ingest`, `zarr preallocate`, `zarr slots`, `zarr index rebuild` and `archive restore`, which record or resolve a label as they write.
- `archive create`, which opens the store under its normalised URI.
- `zarr validate`, `parquet validate`, `parquet consolidate`, `catalog intake`, `advise batch-size` and `advise compliance`, which only read.

Three more cases differ. `zarr compare` takes two URIs and opens no labelled product. A `firecube chunks` command given a base URI skips each store that records no label. The new product of `zarr rechunk` takes its label from the source or from `--product-name`.

If the store records a label and the command passes another `--product-name`, the command exits 2. The refusal names both labels. `firecube zarr rechunk` is the exception: its `--product-name` names the label of the new product.

## How Adopt Records The Label

Adopt stamps the label of a store that records none. If the store has a control plane and records the label that you pass, adopt changes nothing and prints `nothing to adopt`. If the store holds only the file `product.json` with that label, adopt still creates the schema and the ledger and records an adopt run. If the store records another label, adopt exits 2 and writes nothing. [Adopt A Foreign Store](../operations/zarr/adopt-a-foreign-store.md) lists the outcomes for each state of the store.

## Related Pages

- **[Adopt A Foreign Store](../operations/zarr/adopt-a-foreign-store.md)**: record the label of a store that Firecube did not write
- **[What A Product Holds](control-plane.md)**: see where the label sits among the records of the control plane
- **[Maintenance Operations](../operations/maintenance/index.md)**: the claim and confirmation rules of the maintenance commands
