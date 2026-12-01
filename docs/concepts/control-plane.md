# What A Product Holds

Operators who run `firecube chunks` or copy, archive or restore a product read this page to learn what a product keeps. The page also gives the reason for each part. After it, you can tell a control-plane record from a Zarr chunk. You can also say what you lose when you leave `.firecube/` behind.

## Two Parts In One Root

A product is one root that a product URI names. The root holds two parts.

The first part is the data store. It is the Zarr store, the Parquet dataset or the Tensogram file that users read.

The second part is the control plane. The control plane is the set of records that Firecube writes in the directory `.firecube/` of the same root. It tells Firecube what ran, what each run wrote and who may write now.

<figure markdown="span">
  ![A Firecube product root contains a readable data store and the control plane.](../assets/images/firecube-storage-chunkmanager-flow.svg){ width="860" }
  <figcaption markdown="span">Users and catalogs read the data store. Firecube reads the control plane to inspect, resume, coordinate and clean up the product.</figcaption>
</figure>

ChunkManager is the name of the internal class that reads and writes the control plane. The `firecube chunks` commands are its command-line door. The `records` object of a `firecube.Product` is its Python door.

## What The Control Plane Records

The control plane holds these kinds of record:

- **The layout descriptor** `schema.json` names the layout of the control plane.
- **The product label** `product.json` names the product. See [Product Label](product-label.md).
- **Runs** record one execution of a command that writes. A run has the status `started`, `complete`, `failed`, `abandoned` or `damaged`.
- **Spans** record what one batch of a run wrote to one group. They live in the event segments of a run.
- **Claims** give one owner the right to write one write domain. See [Runs, Claims And Staleness](runs-and-claims.md).
- **Attempt markers** show that an attempt of a run has not ended.
- **The ledger** numbers how each run ended and each change to the spans. See [Ledger And Checkpoint](ledger-and-checkpoint.md).
- **The checkpoint** is the stored fold of the ledger. It is derived data.
- **The resolved index** and the slot index record the groups and axes that the plugin declared. See [The Resolved Index](output-formats/zarr/resolved-index.md).
- **Metadata snapshots, releases and inventories** record states of the metadata documents and of the objects of the product.

Only the kinds that a product has used exist. A product that never ran a release has no `releases/` directory.

## A Record Is Not A Zarr Chunk

In `firecube chunks`, a chunk is a control-plane record about the coverage of a run or a span. A Zarr chunk is a stored block of one array in the data store.

The two never share a path. The control plane lives under `.firecube/`. The Zarr chunks live under the array directories of the data store.

Read "chunk" in the output of `firecube chunks` as "record". The record of a span says which part of the data store a batch wrote. It does not hold that data.

## Why The Control Plane Lives Beside The Data

Firecube writes the control plane through the same storage driver as the data. It needs no database and no lock service.

Writers coordinate through conditional writes on that storage. A ledger entry takes its number by create-if-absent. A claim and an attempt marker change by compare-and-swap. Two processes that share only the product URI can therefore exclude each other.

Resume checks, claims and cleanup read these records. They do not guess from storage paths. Do not edit the records by hand.

The same placement keeps the state with the data. A copy of the root is a copy of the history, the claims and the label.

A copy of the data store alone has no history. Firecube cannot resume, inspect, recover or clean up such a copy. Move the whole root, or use the archive and restore commands, which keep `.firecube/`.

## Where To Go Next

- **[Runs, Claims And Staleness](runs-and-claims.md)**: learn when Firecube calls a run or a claim stale.
- **[Ledger And Checkpoint](ledger-and-checkpoint.md)**: learn how the ledger decides the state of a run.
- **[Exclusive Maintenance](maintenance-runs.md)**: learn how a maintenance run keeps other writers away.
- **[Product Storage](storage.md)**: choose the target, the driver and the write mode.
- **[ChunkManager Operations](../operations/chunk-manager/index.md)**: inspect, recover, delete or rebuild the checkpoint.
- **[Control-Plane Specification](../reference/control-plane-spec.md)**: read the file formats of every record.
