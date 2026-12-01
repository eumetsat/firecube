# Glossary

Use this page when you need a short definition before reading a deeper concept
page.

## Terms

**Plugin** — Product-specific code that reads source items and shapes output
data. See [Plugins](../guides/plugins/index.md).

**Run** — One `firecube ingest ...` execution against one product target.

**Batch** — A group of source items processed as one unit of work.

**Product URI** — The full `file://` or `s3://` location of the output product,
such as `file:///data/products/MY_PRODUCT.zarr`.

**Product root** — The storage location for one Firecube product. It contains
the readable data store and ChunkManager state.

**Data store** — The product data that users and downstream tools read, such as
Zarr arrays, Parquet files, or a Tensogram `.tgm` file.

**ChunkManager** — Firecube's product lifecycle surface. It records runs, spans,
write claims, and cleanup state so products can be inspected, resumed,
recovered, and cleaned up. `ChunkManager` is the internal class behind the
`firecube chunks` commands. Read the records from code through `product.records`
of a `firecube.Product`, which `firecube.open_product` yields. See
[Records](../reference/python-api.md#firecube.ProductRecords).

**ChunkManager record** — A logical Firecube record about run, span, or claim
state. It is not a physical Zarr array chunk.

**Zarr chunk** — A physical storage chunk inside a Zarr array. Zarr chunks are
controlled by output-format tuning options and affect read/write performance.

**Claim** — A write-coordination record used to prevent conflicting work against
the same product area.

**Span** — A record of what one run wrote, usually with group or time coverage.

**Ledger** — The numbered record of how each run ended and of each change to
the spans of a product. It lives in `.firecube/ledger/`. The ledger entry that
takes effect decides the state of a run. See
[Ledger](../reference/control-plane-spec.md#ledger).

**Checkpoint** — The stored fold of the ledger in `.firecube/checkpoint/`. A
reader starts from it and reads only the entries after it. It is derived data.
If it is missing or damaged, a reader replays the ledger. See
[Checkpoint](../operations/chunk-manager/compact.md).

**Attempt marker** — A file in `.firecube/attempts/` that exists while an
attempt of a run has not ended. The attempt renews its heartbeat every 30
seconds. The marker is stale 120 seconds after the last heartbeat. See
[Attempt markers](../reference/control-plane-spec.md#attempt-markers).

**Storage driver** — The I/O implementation selected for a run, such as
`fsspec` or `obstore`.

**Output format** — The shape Firecube writes: Zarr for gridded datacubes,
Parquet for tabular records, or Tensogram for packaging finished Zarr products.

**Write mode** — The write strategy selected for ingestion. `staged` writes to a
temporary local product before committing; `direct` writes to the target product
path directly.

**Pipeline worker** — A worker inside one Firecube run that can prepare or write
batches concurrently when the plugin class and output format allow it.

**Slot** — One step of the time axis of a product. The cadence of the axis sets
the length of the step. The axis declares how many slots it has with
`slot_count` or `end_date`. See [Chunk Ownership](output-formats/zarr/chunk-ownership.md#what-a-slot-is).

**Slot range** — A fixed index range assigned to a direct-Zarr worker. Slot
ranges must be disjoint and chunk-aligned for safe parallel writes.

## Next Steps

- **[Concepts](index.md)** — return to the chapter map
- **[Storage & ChunkManager](chunkmanager.md)** — understand product state,
  recovery, claims, and cleanup
- **[Output Formats](output-formats/index.md)** — choose Zarr, Parquet, or
  Tensogram
- **[Parallelism](parallelism.md)** — choose a safe parallel model
