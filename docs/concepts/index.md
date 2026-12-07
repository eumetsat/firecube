# Concepts

Read these pages to understand how Firecube works and why it works that way. To do a task, go to [Operations](../operations/index.md). For options and file formats, go to [Reference](../reference/cli.md). For a term, see the [Glossary](../reference/glossary.md).

<figure markdown="span">
  ![Source data flows through the Firecube engine, the plugin and the write path into a product root. The product root holds a data store of Zarr or Parquet files. It also holds control-plane records of runs, spans and claims. The engine also emits metrics, logs and traces as observability signals.](../assets/images/firecube-concepts-flow-light.svg#only-light){ width="744" }

  ![Source data flows through the Firecube engine, the plugin and the write path into a product root. The product root holds a data store of Zarr or Parquet files. It also holds control-plane records of runs, spans and claims. The engine also emits metrics, logs and traces as observability signals.](../assets/images/firecube-concepts-flow-dark.svg#only-dark){ width="744" }
  <figcaption markdown="span">A run moves source data through the engine, a plugin and the write path into a product. The run emits metrics, logs and traces beside it.</figcaption>
</figure>

## Plugins

A plugin owns the meaning of a product, and the engine owns the writing.

**Pages:** [How A Plugin Runs](plugin-model.md)

## Configuration And Storage

Firecube takes each setting from one source and writes each product to one storage target.

**Pages:** [Configuration Model](configuration.md) · [Product Storage](storage.md)

## The Product And Its Records

A product keeps its runs, claims and ledger beside the data in `.firecube/`.

**Pages:** [Control Plane](control-plane.md) · [Product Label](product-label.md) · [Runs And Claims](runs-and-claims.md) · [Staleness](staleness.md) · [Ledger And Checkpoint](ledger-and-checkpoint.md) · [Exclusive Maintenance](maintenance-runs.md) · [The Resolved Index](output-formats/zarr/resolved-index.md)

## Output Formats

The output format decides how Firecube writes a product and what a second run does.

**Pages:** [Output Formats](output-formats/index.md) · [Parquet](output-formats/parquet.md) · [Zarr Overview](output-formats/zarr/index.md) · [GenericZarrIngestor (Append)](output-formats/zarr/generic-append.md) · [DirectZarrIngestor (Region)](output-formats/zarr/direct-region.md) · [Time Axes And Coordinate Ownership](output-formats/zarr/time-axes.md) · [Re-Running A Product](output-formats/zarr/rerun.md)

## Parallel Writes

Several writers can fill one Zarr product when each writer owns a separate part of it.

**Pages:** [How Parallel Writes Stay Safe](parallel-writes/index.md) · [Write Domains](parallel-writes/write-domains.md) · [Concurrent Runs](parallel-writes/concurrent-runs.md) · [Slots](parallel-writes/slots.md) · [Stored Units](parallel-writes/stored-units.md) · [The Unit Write Buffer](output-formats/zarr/unit-write-buffer.md)

## Maintaining A Zarr Product

A finished Zarr product changes its metadata, layout and format through maintenance commands.

**Pages:** [Zarr Metadata](zarr-products/zarr-metadata.md) · [Multiresolution Layers](zarr-products/multiresolution-layers.md) · [Rechunking](zarr-products/rechunk.md) · [Rechunk Gates](zarr-products/rechunk-gates.md) · [Zarr v2 To v3 Migration](zarr-products/v2-to-v3.md) · [Reproducibility](reproducibility.md)

## Snapshots, Releases And Archives

A snapshot, a release and an archive each keep a finished product in a known state.

**Pages:** [Snapshots, Releases And Archives](versioning/index.md) · [Metadata Snapshots](versioning/metadata-snapshots.md) · [Inventories](versioning/inventories.md) · [Releases](versioning/releases.md) · [Archives](versioning/archives.md) · [Pinned Releases](versioning/pinned-releases.md) · [Tensogram](versioning/tensogram.md)

## Running And Scheduling

An external scheduler starts Firecube jobs, and every retry is a new run.

**Pages:** [Orchestrator Contract](orchestration/external-orchestrator.md) · [Retries](orchestration/retries.md)

## Observability

A batch run emits metrics, logs and traces that carry one run identifier.

**Pages:** [Observability](observability/index.md) · [Metrics](observability/metrics.md) · [Logs](observability/logs.md) · [Traces](observability/traces.md)
