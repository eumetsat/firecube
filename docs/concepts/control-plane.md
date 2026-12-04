# Control Plane

Operators who copy, archive or inspect a product learn here what a product keeps beside its data. After this page, you can say what you lose when you leave `.firecube/` behind.

A product is one root that a product URI names. The root holds two parts. The data store is the Zarr store or the Parquet dataset that users read. The control plane is the set of records in the directory `.firecube/` of the same root. The control plane tells Firecube what ran, what each run wrote and who may write now.

<figure markdown="span">
  ![A Firecube product root holds a readable data store and the control plane in the directory .firecube. Users and catalogs read the data store. Firecube commands read and write the control plane.](../assets/images/firecube-product-root-light.svg#only-light){ width="860" }
  ![A Firecube product root holds a readable data store and the control plane in the directory .firecube. Users and catalogs read the data store. Firecube commands read and write the control plane.](../assets/images/firecube-product-root-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Users and catalogs read the data store. Firecube reads the control plane to resume, coordinate, inspect and recover the product.</figcaption>
</figure>

## Record Kinds

The control plane holds the kinds of record in the table. Each kind has its own path under `.firecube/`.

| Kind | Path | Content | Explained in |
|---|---|---|---|
| Layout descriptor | `schema.json` | The layout of the control plane. | [Control-Plane Specification](../reference/control-plane-spec.md) |
| Product label | `product.json` | The name of the product. | [Product Label](product-label.md) |
| Run | `runs/<run id>/run.json` | One execution of a command that writes. | [Runs And Claims](runs-and-claims.md) |
| Span | `runs/<run id>/` | What one batch of a run wrote to one group. | [Glossary](../reference/glossary.md) |
| Claim | `claims/` | The right of one owner to write one write domain. | [Write Domains](parallel-writes/write-domains.md) |
| Attempt marker | `attempts/` | One attempt of a run that has not ended. | [Staleness](staleness.md) |
| Ledger | `ledger/` | How each run ended, in numbered entries. | [Ledger And Checkpoint](ledger-and-checkpoint.md) |
| Checkpoint | `checkpoint/` | The stored fold of the ledger. | [Ledger And Checkpoint](ledger-and-checkpoint.md) |
| Resolved index | `index/` | The groups and axis lengths that a plugin declared. | [The Resolved Index](output-formats/zarr/resolved-index.md) |
| Metadata snapshot | `metadata/` | A state of the metadata documents. | [Metadata Snapshots](versioning/metadata-snapshots.md) |
| Release and inventory | `releases/` | A release and the objects that it names. | [Releases](versioning/releases.md) |

A product has only the kinds that it used. A product that never wrote a release has no `releases/` directory. The listing below shows `.firecube/` after one ingest. It leaves out the guard files `.firecube-claims.lock`.

```console
cd out/cube.zarr
find .firecube -maxdepth 1 -not -name '.firecube-claims.lock' | sort
```

```text
.firecube
.firecube/attempts
.firecube/claims
.firecube/ledger
.firecube/product.json
.firecube/runs
.firecube/schema.json
```

The directories `attempts/` and `claims/` are empty. The directory `runs/` holds one directory for each run.

## Runs, Spans And Records

A run is one execution of a command that writes. [Runs And Claims](runs-and-claims.md) defines its statuses.

A span is the record of what one batch of a run wrote to one group. It names the arrays and the time index ranges of the batch. A run records one span for each batch and group that it writes. A span record holds no array values.

`firecube chunks list` prints one row for each span record and calls the row a chunk. A Zarr chunk is a stored block of one array in the data store.

<figure markdown="span">
  ![One run writes spans. Each span record under .firecube points at a range of time slots of the data store and holds no values. The Zarr chunks of the array under the array directory hold the values.](../assets/images/firecube-run-spans-chunks-light.svg#only-light){ width="860" }
  ![One run writes spans. Each span record under .firecube points at a range of time slots of the data store and holds no values. The Zarr chunks of the array under the array directory hold the values.](../assets/images/firecube-run-spans-chunks-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">A span record points at a range of the data store. The Zarr chunks of the array hold the values.</figcaption>
</figure>

## Placement Beside The Data

Firecube writes the control plane through the same storage driver as the data. It needs no database and no lock service.

Writers coordinate through conditional writes on that storage. A ledger entry takes its number by create-if-absent. A claim changes only by a conditional write that checks the record it last read. Two processes that share only the product URI can therefore exclude each other.

Resume checks, claims and cleanup read these records. Do not edit the records by hand.

A copy of the root is a copy of the history, the claims and the label.

!!! note "Limits"
    A copy of the data store alone has no history. Firecube cannot resume, inspect, recover or clean up such a copy. Move the whole root, or archive the product and restore it. [Archives](versioning/archives.md) says what an archive keeps.

## What's Next

- **Task:** [List Records](../operations/chunk-manager/list-records.md) lists the span records of a product.
- **Next concept:** [Runs And Claims](runs-and-claims.md) explains the status of a run and the right to write.
- **Next concept:** [Ledger And Checkpoint](ledger-and-checkpoint.md) explains how the ledger decides how a run ended.
- **Next concept:** [Product Label](product-label.md) explains the name that ties the records to one product.
- **Reference:** [Control-Plane Specification](../reference/control-plane-spec.md) gives the file format of every record.
