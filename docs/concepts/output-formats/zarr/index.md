# Zarr

This page is for plugin authors who choose how a product writes its Zarr arrays. After it, you understand the layout of a Firecube Zarr product and which write model fits which data.

Zarr stores multidimensional data as chunked arrays. A product can contain one or more groups. Each group can contain arrays with their own dimensions, data types, chunk shapes and attributes.

Chunking lets readers retrieve part of a large product without reading every value. The layout also affects write safety and performance. Two writers must never share a stored unit. [Chunk Ownership](chunk-ownership.md#stored-units) defines the term.

<figure markdown="span">
  ![Firecube Zarr product layout showing groups, arrays, physical chunks, and the control plane.](../../../assets/images/firecube-zarr-store-layout.svg){ width="820" }
  <figcaption markdown="span">A Firecube Zarr product keeps array data in Zarr groups and chunks. The control plane keeps run, span and claim records beside the store.</figcaption>
</figure>

## Zarr Data And Control-Plane Records

The control plane is the set of Firecube records under `.firecube/` beside the product. It describes runs, written spans and active claims. These records are not Zarr chunks. Zarr tools read the arrays. [Control Plane (ChunkManager)](../../control-plane.md) explains what a product holds.

## Choose A Zarr Write Model

Firecube supports two Zarr authoring classes. Parallel writes are an optional extension of one of them. They are not a third plugin class.

| Data your plugin can supply | Write model | Write consequence |
|---|---|---|
| Complete `xarray.Dataset` batches, already ordered along the append dimension | [GenericZarrIngestor (Append)](generic-append.md) | Firecube finds the end of the group and serializes dataset construction and append mutations. |
| A declared array schema and exact indexed write locations | [DirectZarrIngestor (Region)](direct-region.md) | The plugin controls placement. Serial stores can grow as later indexes are written. |
| The direct-write contract plus a fixed extent and deterministic indexes | [How Parallel Zarr Writes Stay Safe](parallel-writes.md) | Separate processes can own disjoint ranges that cover whole stored units of one group. |

Choose sequential appends when complete dataset batches represent the product naturally. Choose direct writes when the plugin must control individual array writes. Choose them also when the plugin must remove the serialized same-group append path.

Add slot-range parallelism only when several processes must write one Zarr group. The product must also satisfy the fixed-layout requirements. A `DirectZarrIngestor` without the slot contract stays a serial writer.

## Example: The Hook That Each Class Requires

Each authoring class leaves one hook for the plugin to implement. This script prints the abstract hooks of the two classes:

```python
import firecube.plugin_sdk as sdk

for name in ("GenericZarrIngestor", "DirectZarrIngestor"):
    print(name, sorted(getattr(sdk, name).__abstractmethods__))
```

The script prints:

```text
GenericZarrIngestor ['build_dataset']
DirectZarrIngestor ['zarr_schema']
```

A `GenericZarrIngestor` plugin returns datasets. A `DirectZarrIngestor` plugin declares the schema and then emits write intents.

## Related Subjects

- [Time Axes And Coordinate Ownership](time-axes.md) explains what the coordinate array stores.
- [Re-Running A Product](rerun.md) explains what a second run keeps and replaces.
- [The Resolved Index](resolved-index.md) explains the record of the declared index.
- [How The Unit Write Buffer Works](unit-write-buffer.md) explains an option that writes each stored unit once.

## Next Steps

- **Task:** [Plugin Development](../../../guides/plugins/index.md) shows how to choose and implement a plugin authoring class.
- **Task:** [Tune Performance](../../../operations/tune-performance.md) tunes chunking, sharding, compression and batch size.
- **Next concept:** [GenericZarrIngestor (Append)](generic-append.md) explains the `GenericZarrIngestor` write model.
- **Next concept:** [DirectZarrIngestor (Region)](direct-region.md) explains the `DirectZarrIngestor` write model.
