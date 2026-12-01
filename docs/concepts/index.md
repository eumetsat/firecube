# Concepts

Use these pages to understand how Firecube reads source data, writes products and keeps runs recoverable. For a first run, start with the [Quickstart](../quickstart/index.md). For command and configuration surfaces, use the [Reference](../reference/cli.md). For a short definition of a term, use the [Glossary](glossary.md).

<figure markdown="span">
  ![Firecube source data flows through the engine and plugin to a product root with a data store, control-plane records, and observability signals.](../assets/images/firecube-concepts-flow.svg){ width="900" }
  <figcaption markdown="span">The plugin shapes product data. Firecube handles the operational path around it: batching, writes, control-plane records and observability.</figcaption>
</figure>

## Plugins

- **[How A Plugin Runs](plugin-model.md)** — understand which hooks run when and which side owns each decision.

## Configuration And Storage

- **[Configuration Model](configuration.md)** — understand which source wins when two sources set one value.
- **[Product Storage](storage.md)** — understand the target, the storage driver and the write mode.

## Output Formats

- **[Output Formats](output-formats/index.md)** — understand which format fits which product shape.
- **[Zarr](output-formats/zarr/index.md)** — understand the layout of a Zarr product. For the write-model comparison, see [Choose A Zarr Write Model](output-formats/zarr/index.md#choose-a-zarr-write-model).
- **[GenericZarrIngestor (Append)](output-formats/zarr/generic-append.md)** — understand the append write model.
- **[DirectZarrIngestor (Region)](output-formats/zarr/direct-region.md)** — understand how direct writes place data.
- **[Time Axes](output-formats/zarr/time-axes.md)** — understand what each `TimeAxis` constructor stores.
- **[Re-Running A Product](output-formats/zarr/rerun.md)** — understand what a re-run keeps, replaces and refuses.
- **[How Parallel Writes Stay Safe](output-formats/zarr/parallel-writes.md)** — understand what makes parallel Zarr writes safe.
- **[Chunk Ownership](output-formats/zarr/chunk-ownership.md)** — understand why two writers of one stored unit lose data.
- **[The Unit Write Buffer](output-formats/zarr/unit-write-buffer.md)** — understand what the buffer saves and costs.
- **[The Resolved Index](output-formats/zarr/resolved-index.md)** — understand which commands write the record and what `verify` and `rebuild` do.
- **[Parquet](output-formats/parquet.md)** — understand the table layout and why each run needs a fresh store.
- **[Zip Archives](output-formats/zip-archive.md)** — understand what the default archive holds and how it differs from a release.
- **[Tensogram (Deprecated)](output-formats/tensogram.md)** — understand what a `.tgm` archive is and when to keep one.

## Zarr Products

- **[Consolidated Metadata](zarr-products/consolidated-metadata.md)** — understand why a reader sees an old array shape after an ingest.
- **[Multiresolution Layers](zarr-products/multiresolution-layers.md)** — decide whether to add coarse copies of a gridded dataset.
- **[What A Rechunk Does And What It Costs](zarr-products/rechunk.md)** — size a rechunk run.
- **[What The Rechunk Gates Protect](zarr-products/rechunk-gates.md)** — understand why rechunk refuses a source or an output.
- **[What Changes When A Store Moves From v2 To v3](zarr-products/v2-to-v3.md)** — understand what the upgrade changes and keeps.
- **[Attributes After A Metadata Revision](zarr-products/attributes-after-metadata-revision.md)** — understand what an ingest does to a revised attribute.

## Product State

- **[What A Product Holds](control-plane.md)** — tell a control-plane record from a Zarr chunk.
- **[Product Label](product-label.md)** — understand who records the label and why most commands check it.
- **[Runs, Claims And Staleness](runs-and-claims.md)** — understand when Firecube calls a run or a claim stale.
- **[Ledger And Checkpoint](ledger-and-checkpoint.md)** — understand which record has the last word on a run.
- **[Exclusive Maintenance](maintenance-runs.md)** — understand how a maintenance run keeps other writers away.

## Running And Scheduling

- **[Orchestration](orchestration.md)** — understand where each scheduling question is answered.
- **[Orchestrator Contract](orchestration/external-orchestrator.md)** — understand what an external orchestrator provides.
- **[Parallelism And Concurrent Runs](parallelism.md)** — predict whether Firecube admits a second run.
- **[Retries And Recovery](orchestration/retries.md)** — understand what a retry keeps and replaces.

## Observability

- **[Observability](observability/index.md)** — choose the signal that answers your question.
- **[Metrics](observability/metrics.md)** — tell an engine metric from a plugin metric.
- **[Logs](observability/logs.md)** — tell logs from command output.
- **[Traces](observability/traces.md)** — find a run in your tracing backend.

## Measured Behaviour

- **[Benchmarks](benchmarks.md)** — see what Firecube measurements look like.
- **[Reproducibility](reproducibility.md)** — learn when two runs give the same values and the same bytes.
