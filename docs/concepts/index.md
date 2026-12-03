# Concepts

Read these pages when you want to understand how Firecube works and why it works that way. Concepts are explanations. To do a task, go to [Operations](../operations/index.md). For exact options and file formats, go to [Reference](../reference/cli.md). For a term, see the [Glossary](glossary.md).

## Plugins

Read this when you write a plugin and need to know what the engine does around it.

- [How A Plugin Runs](plugin-model.md): place each hook in the run and say which side owns which decision.

## Storage & ChunkManager

Read this when you decide where a product lives or want to know what `.firecube/` holds.

- [Configuration Model](configuration.md): place a value in the right source and say which source wins.
- [Product Storage](storage.md): choose the target, the driver and the write mode of an ingest run.
- [Control Plane (ChunkManager)](control-plane.md): learn what a product keeps in `.firecube/` and what you lose without it.

## Output Formats

Read this when you choose how a product is written: Zarr or Parquet.

- [Output Formats](output-formats/index.md): choose which output format fits which product shape.

### Zarr

- [Zarr](output-formats/zarr/index.md): learn the layout of a Zarr product and which write model fits which data.
- [GenericZarrIngestor (Append)](output-formats/zarr/generic-append.md): decide whether the dataset-append write model fits a product.
- [DirectZarrIngestor (Region)](output-formats/zarr/direct-region.md): learn how direct writes place data at absolute indexes.
- [Time Axes And Coordinate Ownership](output-formats/zarr/time-axes.md): choose a `TimeAxis` constructor and learn why only the engine writes the coordinate array.
- [Re-Running A Product](output-formats/zarr/rerun.md): learn what a second run keeps, replaces and refuses.

### Parallel Writes

- [How Parallel Zarr Writes Stay Safe](output-formats/zarr/parallel-writes.md): learn what makes several processes writing one Zarr group safe.
- [Chunk Ownership](output-formats/zarr/chunk-ownership.md): learn what a slot and a stored unit are, and when Firecube refuses a slot range.
- [How The Unit Write Buffer Works](output-formats/zarr/unit-write-buffer.md): learn what the buffer saves, what it costs and where it stops.
- [The Resolved Index](output-formats/zarr/resolved-index.md): learn which commands write the resolved-index record and what `verify` and `rebuild` do.

### Parquet

- [Parquet](output-formats/parquet.md): learn the Parquet output layout and why each run needs a fresh store.

## Zarr Products

Read this when you maintain a finished Zarr product: metadata, layers, rechunking and upgrades.

- [Consolidated Metadata](zarr-products/consolidated-metadata.md): learn why readers see an old array shape after an ingest.
- [Multiresolution Layers](zarr-products/multiresolution-layers.md): learn what a multiresolution layer is, when it pays and what it costs.
- [Rechunking](zarr-products/rechunk.md): learn what `firecube zarr rechunk` does and size a run.
- [Rechunk Gates](zarr-products/rechunk-gates.md): learn which risk each gate closes and why rechunk refuses a source or an output.
- [Zarr v2 To v3 Migration](zarr-products/v2-to-v3.md): learn what `firecube zarr upgrade` changes and keeps.
- [Attributes After A Metadata Revision](zarr-products/attributes-after-metadata-revision.md): learn what an ingest does to a revised attribute.

## Snapshots, Releases And Archives

Read this when you keep a finished Zarr product in a known state: a snapshot, a release or an archive.

- [Snapshots, Releases And Archives](versioning/index.md): learn how a snapshot, a release and an archive differ and choose one.
- [Metadata Snapshots](versioning/metadata-snapshots.md): learn what a snapshot holds and what it cannot restore.
- [Digest Inventories](versioning/digest-inventories.md): learn what an inventory lists and which commands write one.
- [Releases](versioning/releases.md): learn what a release names and how a copied release keeps a state.
- [Archives](versioning/archives.md): learn what a zip archive holds and what a restore brings back.
- [Pinned Releases](versioning/pinned-releases.md): learn what a pinned release keeps and what it needs from the bucket.
- [Tensogram](versioning/tensogram.md): learn what a `.tgm` archive is and how a restore differs from the source.

## Product State

Read this when a run is stuck or you need to know who may write a product now.

- [Product Label](product-label.md): learn who records the label in `.firecube/product.json` and which commands need it.
- [Runs, Claims And Staleness](runs-and-claims.md): learn when Firecube calls a run or a claim stale.
- [Ledger And Checkpoint](ledger-and-checkpoint.md): learn how Firecube decides how a run ended.
- [Exclusive Maintenance](maintenance-runs.md): learn how a maintenance run takes the exclusive claim and keeps other writers away.

## Running And Scheduling

Read this when you start Firecube from a scheduler, a CI job or a workflow system.

- [Orchestration](orchestration.md): learn which side answers each scheduling question, because Firecube does not schedule jobs.
- [Orchestrator Contract](orchestration/external-orchestrator.md): learn what an orchestrator provides for a command and which side owns each concern.
- [Parallelism And Concurrent Runs](parallelism.md): choose workers and predict whether Firecube admits a second run.
- [Retries And Recovery](orchestration/retries.md): learn what a retry keeps, what it replaces and which refusals to expect.

## Observability

Read this when you connect Firecube to logs, metrics or traces.

- [Observability](observability/index.md): learn which signals one command emits and which page explains each.
- [Metrics](observability/metrics.md): learn which metrics a run emits and tell an engine metric from a plugin metric.
- [Logs](observability/logs.md): learn where Firecube writes logs and how to join a line to a trace.
- [Traces](observability/traces.md): learn which spans a command emits and how a trace joins to an external job.

## Measured Behaviour

Read this when you need example numbers or want to compare two runs.

- [Benchmarks](benchmarks.md): see example workload profiles that show what Firecube measurements look like.
- [Reproducibility](reproducibility.md): learn what Firecube guarantees when the same ingestion runs twice.

## Placing A New Page

A page goes to the group that names the thing the reader works with. If no group names it, add the group to the Concepts nav and to this index.
