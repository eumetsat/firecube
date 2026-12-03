# Control Plane (ChunkManager)

Operators who run `firecube chunks` or copy, archive or restore a product read this page to learn what a product keeps. The page also gives the reason for each part. After it, you can tell a control-plane record from a Zarr chunk. You can also say what you lose when you leave `.firecube/` behind.

## Two Parts In One Root

A product is one root that a product URI names. The root holds two parts.

The first part is the data store. It is the Zarr store or the Parquet dataset that users read.

The second part is the control plane. The control plane is the set of records that Firecube writes in the directory `.firecube/` of the same root. It tells Firecube what ran, what each run wrote and who may write now.

<figure markdown="span">
  ![A Firecube product root contains a readable data store and the control plane.](../assets/images/firecube-storage-chunkmanager-flow.svg){ width="860" }
  <figcaption markdown="span">Users and catalogs read the data store. Firecube reads the control plane to inspect, resume, coordinate and clean up the product.</figcaption>
</figure>

ChunkManager is the name of the internal class that reads and writes the control plane. The `firecube chunks` commands are its command-line door. The `records` object of a `firecube.Product` is its Python door.

## Record Kinds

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

Only the kinds that a product has used exist. A product that never wrote a release or an inventory has no `releases/` directory.

<figure markdown="span">
  ![Firecube commands write ChunkManager records for runs, spans, claims and the checkpoint. The firecube chunks commands read those records to inspect, recover and clean up a product.](../assets/images/firecube-chunkmanager-records.svg){ width="820" }
  <figcaption markdown="span">Ingestion, archive restore and maintenance write the records. `firecube chunks` reads them when you inspect, recover or clean up a product.</figcaption>
</figure>

### Example: The `.firecube/` Directory

This example lists the control plane of a Zarr product after six ingest runs. The product also has a checkpoint, which `firecube chunks compact rebuild` wrote. The listing omits the guard files `.firecube-claims.lock`.

```console
cd /data/products/p.zarr
find .firecube -maxdepth 1 -not -name '.firecube-claims.lock' | sort
```

```text
.firecube
.firecube/attempts
.firecube/checkpoint
.firecube/claims
.firecube/ledger
.firecube/product.json
.firecube/runs
.firecube/schema.json
```

The directories `attempts/` and `claims/` are empty because every run ended. The directory `runs/` holds one directory for each run.

## A Record Is Not A Zarr Chunk

In `firecube chunks`, a chunk is a control-plane record about the coverage of a run or a span. A Zarr chunk is a stored block of one array in the data store.

The two never share a path. The control plane lives under `.firecube/`. The Zarr chunks live under the array directories of the data store.

Read "chunk" in the output of `firecube chunks` as "record". The record of a span says which part of the data store a batch wrote. It does not hold that data.

### Example: A Record Beside A Zarr Chunk

The record of one run is the file `run.json` under `.firecube/runs/`. It holds the status and the counts of the run:

```console
python -m json.tool .firecube/runs/e2e_zarr-host-0f9c6f7ba7d84eccbfb113648f213c64/run.json
```

```json
{
    "attempt": "18edc197abc014b29486d42fe325d938",
    "completed_at": 1796304683.6988022,
    "events": 3,
    "ledger_number": 5,
    "parts": 2,
    "product": "e2e_zarr",
    "run_id": "e2e_zarr-host-0f9c6f7ba7d84eccbfb113648f213c64",
    "run_stale_threshold_s": 3600,
    "run_uri": "file:///data/products/p.zarr/.firecube/runs/e2e_zarr-host-0f9c6f7ba7d84eccbfb113648f213c64",
    "schema_version": "v2",
    "started_at": 1796304683.5563424,
    "status": "complete",
    "timestamps_skipped": 0,
    "updated_at": 1796304683.6988022
}
```

A Zarr chunk of the same product is a file under an array directory. The array `temp` of the group `default` holds one chunk for each time step:

```console
find default/temp -type f | sort
```

```text
default/temp/c/0/0/0
default/temp/c/1/0/0
default/temp/c/2/0/0
default/temp/c/3/0/0
default/temp/c/4/0/0
default/temp/c/5/0/0
default/temp/zarr.json
```

The run record holds no array values. The chunk file holds the values and no record.

### Example: Inspect A Product

The command `firecube chunks list` lists the span records of a product. The option `--target` takes the product URI. The output below is the real output on the product above. The `Key` and `Meta` columns are cut by the command:

```console
firecube chunks list --target file:///data/products/p.zarr
```

```text
Product  Key                                                          Type   Size (MB)  Date                Meta
----------------------------------------------------------------------------------------------------------------------------------------------------
e2e_zarr span_e2e_zarr-host-9b699c7e869048bd8ff4bd9c8040b5e2_e2e_z... span   0.0        2026-12-03 14:31:26 {"plugin":"e2e_zarr","run_id":"e2e_za...
e2e_zarr span_e2e_zarr-host-0f9c6f7ba7d84eccbfb113648f213c64_e2e_z... span   0.0        2026-12-03 14:31:23 {"batch_id":"e2e_zarr_batch_0000","gr...
e2e_zarr span_e2e_zarr-host-7282db4cf051466c906637d1fdad7b7a_e2e_z... span   0.0        2026-12-03 14:31:22 {"batch_id":"e2e_zarr_batch_0000","gr...
e2e_zarr span_e2e_zarr-host-7a1086b7db724aaf90753a6b37a19a1e_e2e_z... span   0.0        2026-12-03 14:31:22 {"batch_id":"e2e_zarr_batch_0000","gr...
e2e_zarr span_e2e_zarr-host-dae10c9d8b154ff895783032f6bccd8f_e2e_z... span   0.0        2026-12-03 14:31:21 {"batch_id":"e2e_zarr_batch_0000","gr...
e2e_zarr span_e2e_zarr-host-f068ee8497034d2ea46e34b0a4e692bc_e2e_z... span   0.0        2026-12-03 14:31:20 {"batch_id":"e2e_zarr_batch_0000","gr...

Summary: 6 chunks, 0.0 MB total
```

Each row is a span record, not a Zarr chunk. See [Inspect](../operations/chunk-manager/inspect.md) for the filters and the other lists.

## Why The Control Plane Lives Beside The Data

Firecube writes the control plane through the same storage driver as the data. It needs no database and no lock service.

Writers coordinate through conditional writes on that storage. A ledger entry takes its number by create-if-absent. A claim and an attempt marker change by compare-and-swap. Two processes that share only the product URI can therefore exclude each other.

Resume checks, claims and cleanup read these records. They do not guess from storage paths. Do not edit the records by hand.

The same placement keeps the state with the data. A copy of the root is a copy of the history, the claims and the label.

!!! note "Limits"
    A copy of the data store alone has no history. Firecube cannot resume, inspect, recover or clean up such a copy. Move the whole root, or use the archive and restore commands, which keep `.firecube/`.

## Next Steps

- **Task:** [ChunkManager Operations](../operations/chunk-manager/index.md) lists the page for each symptom. Examples are a stuck run, a damaged run and a missing checkpoint.
- **Task:** [Inspect](../operations/chunk-manager/inspect.md) shows the filters and the other lists.
- **Next concept:** [Runs, Claims And Staleness](runs-and-claims.md) explains when Firecube calls a run or a claim stale.
- **Next concept:** [Ledger And Checkpoint](ledger-and-checkpoint.md) explains how the ledger decides the state of a run.
- **Reference:** [Control-Plane Specification](../reference/control-plane-spec.md) gives the file formats of every record.
