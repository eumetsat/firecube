# Zarr Overview

Plugin authors who choose how a product writes its Zarr arrays learn here the layout of a Firecube Zarr product. After this page, you can pick the write model that fits your data.

Zarr stores multidimensional data as chunked arrays. A product holds one or more groups. Each group holds arrays with their own dimensions, data types, chunk shapes and attributes.

Chunking lets readers retrieve part of a large product without reading every value. The layout also affects write safety and performance. Two writers must never share a stored unit. [Stored Units](../../parallel-writes/stored-units.md) defines the term.

<figure markdown="span">
  ![A Firecube Zarr product holds groups, arrays and physical chunks. The control plane keeps run, span and claim records beside the store.](../../../assets/images/firecube-zarr-store-layout-light.svg#only-light){ width="820" }
  ![A Firecube Zarr product holds groups, arrays and physical chunks. The control plane keeps run, span and claim records beside the store.](../../../assets/images/firecube-zarr-store-layout-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">A Firecube Zarr product keeps array data in Zarr groups and chunks. The control plane keeps run, span and claim records beside the store.</figcaption>
</figure>

## Zarr Data And Control-Plane Records

The control plane is the set of Firecube records under `.firecube/` beside the product. It describes runs, written spans and active claims. These records are not Zarr chunks. Zarr tools read the arrays and ignore the control plane. [Control Plane](../../control-plane.md) explains what a product holds.

The listing of a product that the example plugin wrote shows both parts. The command lists the product root and its control plane:

```bash
ls -A out/cube.zarr out/cube.zarr/.firecube
```

The first part of the output is the Zarr data. The second part is the control plane:

```text
out/cube.zarr:
default
.firecube
zarr.json

out/cube.zarr/.firecube:
attempts
claims
.firecube-claims.lock
ledger
product.json
runs
schema.json
```

## Choose A Zarr Write Model

Firecube supports two Zarr authoring classes. Parallel writes are an optional extension of one of them. They are not a third plugin class.

| Data your plugin can supply | Write model | Write consequence |
|---|---|---|
| Complete `xarray.Dataset` batches, already ordered along the append dimension | [GenericZarrIngestor (Append)](generic-append.md) | Firecube finds the end of the group and serializes dataset construction and append mutations. |
| A declared array schema and exact indexed write locations | [DirectZarrIngestor (Region)](direct-region.md) | The plugin controls placement. Serial stores can grow as later indexes are written. |
| The direct-write contract plus a fixed extent and deterministic indexes | [How Parallel Writes Stay Safe](../../parallel-writes/index.md) | Separate processes can own disjoint ranges that cover whole stored units of one group. |

Choose sequential appends when complete dataset batches represent the product naturally. Choose direct writes when the plugin must control individual array writes. Choose them also when the plugin must remove the serialized same-group append path.

Add slot-range parallelism only when several processes must write one Zarr group. The product must also satisfy the fixed-layout requirements. A [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] without the slot contract stays a serial writer.

## Records That Belong To The Product

Two subjects apply to every write model. [The Resolved Index](resolved-index.md) explains the record of the declared index. [The Unit Write Buffer](unit-write-buffer.md) explains an option that writes each stored unit once.

## What's Next

- **Task:** [Plugin Development](../../../guides/plugins/index.md) shows how to choose and implement a plugin authoring class.
- **Next concept:** [GenericZarrIngestor (Append)](generic-append.md) explains the dataset-append write model.
- **Next concept:** [DirectZarrIngestor (Region)](direct-region.md) explains the indexed write model.
- **Next concept:** [Time Axes And Coordinate Ownership](time-axes.md) explains what the coordinate array stores.
- **Next concept:** [Re-Running A Product](rerun.md) explains what a second run keeps and replaces.
