# Glossary

Read this page when you are a reader of the concept pages and need a short definition of a Firecube term. After it, you can follow the link of a term to the page that owns it.

## Terms

**Archive** — One local file that holds a finished Zarr product. A zip archive
keeps the bytes and the history of the control plane. See
[Archives](../concepts/versioning/archives.md).

**Attempt marker** — A file in `.firecube/attempts/` that exists while an
attempt of a run has not ended. The attempt renews its heartbeat every 30
seconds. The marker is stale 120 seconds after the last heartbeat. See
[Attempt markers](../concepts/runs-and-claims.md#attempt-markers).

**Batch** — A group of source items processed as one unit of work.

**Checkpoint** — The stored fold of the ledger in `.firecube/checkpoint/`. It is
derived data. If it is missing or damaged, a reader replays the ledger. See
[Ledger And Checkpoint](../concepts/ledger-and-checkpoint.md#the-checkpoint).

**ChunkManager** — The internal class behind the `firecube chunks` commands. It
reads and writes the control plane of a product. Read the records from code
through `product.records` of a `firecube.Product`, which `firecube.open_product`
yields. See [Records](python-api/records.md#firecube.ProductRecords).

**ChunkManager record** — A control-plane record about a run, a span or a claim.
It is not a Zarr chunk. See
[Runs, Spans And Records](../concepts/control-plane.md#runs-spans-and-records).

**Claim** — A record that gives one owner the right to write one write domain.
See [Runs, Claims And Staleness](../concepts/runs-and-claims.md#claims).

**Config file** — The `config.toml` file that the CLI reads for storage settings and
plugin defaults. The Python door reads none. See
[Configuration Reference](config.md#configuration-file).

**Control plane** — The records that Firecube writes in the directory
`.firecube/` of a product root, beside the data store. See
[Control Plane (ChunkManager)](../concepts/control-plane.md).

**Data store** — The product data that users and downstream tools read, such as
Zarr arrays or Parquet files.

**Digest inventory** — The list of every object of a product with its size and
its digest. A release and an archive always take one. See
[Inventories](../concepts/versioning/inventories.md).

**Dry run** — A run of a command with `--dry-run`. It writes nothing and makes the
refusals of the real run. `zarr preallocate` is an exception. See
[Dry Runs](../operations/maintenance/index.md#dry-runs).

**Exclusive maintenance claim** — The claim that a maintenance run takes to keep
other writers away from the product. See
[Exclusive Maintenance](../concepts/maintenance-runs.md).

**Heartbeat** — The time that a claim or marker owner renews every 30 seconds.
It shows that the owner still runs. See
[Staleness](../concepts/staleness.md).

**Ledger** — The numbered record of how each run ended and of each change to
the spans of a product. It lives in `.firecube/ledger/`. The first terminal
entry of an attempt decides its state. See
[Ledger And Checkpoint](../concepts/ledger-and-checkpoint.md#the-ledger).

**Metadata snapshot** — A byte-exact copy of the Zarr metadata documents of a
product at one moment. It holds no chunk bytes. See
[Metadata Snapshots](../concepts/versioning/metadata-snapshots.md).

**Output format** — The shape Firecube writes: Zarr for gridded datacubes
or Parquet for tabular records.

**Pipeline worker** — A worker inside one Firecube run that can prepare or write
batches concurrently. The plugin class and output format must allow it.

**Plugin** — Product-specific code that reads source items and shapes output
data. See [Plugins](../guides/plugins/index.md).

**Product label** — The name that a store records once in `.firecube/product.json`.
See [Product Label](../concepts/product-label.md).

**Product root** — The storage location for one Firecube product. It contains
the readable data store and the control plane.

**Product URI** — The full `file://` or `s3://` location of the output product,
such as `file:///data/products/MY_PRODUCT.zarr`.

**Python door** — The `firecube` package API, entered through `firecube.open_product`.
It reads no `FIRECUBE_*` variable and no config file. See
[Settings In Python](../concepts/configuration.md#settings-in-python).

**Release** — A version name that you choose, bound to one verified state of a
product. A copied release keeps the objects. A pinned release keeps their version
ids. See [Releases](../concepts/versioning/releases.md).

**Run** — One execution of a command that writes to a product. An ingest is a
run. A maintenance command that records its work is a run too. A run has the
status `started`, `complete`, `failed`, `abandoned` or `damaged`. See
[Runs](../concepts/runs-and-claims.md#the-status-of-a-run).

**Slot** — One step of the time axis of a product. The cadence of the axis sets
the length of the step. The axis declares how many slots it has with
`slot_count` or `end_date`. See [Slots](../concepts/parallel-writes/slots.md).

**Slot range** — A fixed index range assigned to a direct-Zarr worker. Slot
ranges must be disjoint. Each range must cover whole stored units, a chunk or a
shard, for safe parallel writes.

**Span** — A record of what one batch of a run wrote to one group, usually with
time, index or region coverage.

**Stale** — The state of a claim, a marker or a run whose last sign of life is
too old. The default threshold is 120 seconds for a claim and a marker. A run
without a marker has 3600 seconds. See
[Staleness](../concepts/staleness.md).

**Storage driver** — The I/O implementation selected for a run, such as
`fsspec` or `obstore`.

**Storage type** — The class of storage a product lives on, `local` or `s3`. The
CLI infers it from the URI scheme. See
[Configuration Reference](config.md#configuration-file).

**Write domain** — The part of a product that one claim covers, such as one Zarr
region. Only one owner holds a write domain at a time. See
[Claims](../concepts/runs-and-claims.md#claims).

**Write mode** — The write strategy selected for ingestion. `staged` writes to a
temporary local product before committing. `direct` writes to the target product
path directly.

**Zarr chunk** — A stored block of one Zarr array. Output-format tuning options
control it, and it affects read and write performance.

## Next Steps

- **[Concepts](../concepts/index.md)** — return to the chapter map
- **[Control Plane (ChunkManager)](../concepts/control-plane.md)** — understand product state,
  recovery, claims, and cleanup
- **[Output Formats](../concepts/output-formats/index.md)** — choose Zarr or Parquet
- **[How Parallel Writes Stay Safe](../concepts/parallel-writes/index.md)** — choose a safe parallel model
