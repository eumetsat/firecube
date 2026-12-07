# Product Label

Operators who meet a refusal that says "records no product label" learn here what the label is. After this page, you can say who records the label and why commands check it.

A product label is the name that ties every record of a store to one product. A store records its label once, in the file `.firecube/product.json`. The label can differ from the name of the directory.

<figure markdown="span">
  ![A command that makes the first control-plane write creates the file product.json. A later command reads the label back. It proceeds if the label matches or none is passed. It exits with code 2 if another label is passed or the store records none.](../assets/images/firecube-product-label-light.svg#only-light){ width="860" }
  ![A command that makes the first control-plane write creates the file product.json. A later command reads the label back. It proceeds if the label matches or none is passed. It exits with code 2 if another label is passed or the store records none.](../assets/images/firecube-product-label-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">The first control-plane write stamps the label. Every later command reads the stamp back and compares it.</figcaption>
</figure>

## The Label Record

The file holds two keys. The key `product` holds the label. The key `stamped_at` holds the time of the stamp in seconds since the epoch. This file belongs to the store `out/cube.zarr`:

```json
{"product": "quickstart_plugin", "stamped_at": 1796341561.3253126}
```

Nothing rewrites the file. The run records and the claims of the store carry the same label.

## Who Records The Label

The first control-plane write of a store creates the stamp. These commands make that write:

- `firecube ingest` records the label of a new store.
- `firecube zarr preallocate` and `firecube zarr index rebuild` record the label of a store that holds none.
- `firecube adopt` records the label of a store that Firecube did not write.
- `firecube archive restore` records the label that the archive holds.

The command takes the label from the first source that names one. The sources, in order, are `--product-name`, the key `default_product_name` of the configuration file and the `PRODUCT_NAME` of the plugin. If no source names a label, the command fails. `firecube adopt` requires `--product-name`.

A store without a stamp takes the label that all its run records and held claims agree on. If they name more than one label, Firecube refuses to guess. `firecube adopt --product-name` with one of those labels records it, unless a run or a claim blocks it.

## The Check On The Label

A command writes records only under the recorded label. The exclusive maintenance claim binds the recorded label too. A second spelling of the URI cannot bypass the claim. A store with no label gives the command no name to check, so most commands refuse it.

## Commands And The Label

A command that takes `--target` reads the recorded label back. If the store records none, most commands exit 2 and write nothing. The message names `firecube adopt` as the fix.

If the store records a label and the command passes another `--product-name`, the command exits 2. The message names both labels. `firecube zarr rechunk` is the exception. Its `--product-name` names the label of the new product.

!!! note "Limits"
    Firecube cannot change the label of a store. A new product that `firecube zarr rechunk` writes can take another label.

## What's Next

- **Task:** [Adopt A Foreign Store](../operations/zarr/adopt-a-foreign-store.md) records the label of a store that Firecube did not write.
- **Next concept:** [Control Plane](control-plane.md) shows where the label sits among the records.
- **Next concept:** [Exclusive Maintenance](maintenance-runs.md) explains how the claim binds the recorded label.
- **Reference:** [CLI Conventions](../reference/cli-conventions.md#target-and-label) lists the commands that open a store without a label.
