---
hide:
  - navigation
  - toc
title: Firecube
---

<div class="fc-hero" markdown>

![Firecube](assets/firecube-logo-title-2x.png){ .fc-logo }

<div markdown>

# A plugin-driven ingestion engine for analysis-ready data cubes.

Firecube handles the operational work of building and maintaining cubes, so you can focus on the data.

[Quickstart](getting-started/index.md){ .md-button .md-button--primary }
[Plugin registry](plugin-registry/index.md){ .md-button }

</div>

</div>

<div class="fc-band fc-band--alt fc-band--flip" markdown>

<div class="fc-text" markdown>

## A batch processing engine with an operational memory.

Firecube writes **native Zarr** and **Parquet**, so native readers such as xarray open the output directly. It also records every batch it writes, beside the data, which is why a failed Zarr run resumes where it stopped and writes nothing twice.

[Ingestion safety](concepts/control-plane.md){ .md-button .md-button--primary }
[How a plugin runs](concepts/plugin-model.md){ .md-button }

</div>

<div class="fc-figure" markdown>

![Run 1 writes and records batches 1 to 4, then fails at batch 5. Run 2 reads the records, skips batches 1 to 4 and writes batches 5 and 6. No batch is written twice.](assets/images/home-resume-light.svg#only-light){ loading=lazy }
![Run 1 writes and records batches 1 to 4, then fails at batch 5. Run 2 reads the records, skips batches 1 to 4 and writes batches 5 and 6. No batch is written twice.](assets/images/home-resume-dark.svg#only-dark){ loading=lazy }

</div>

</div>

<div class="fc-band" markdown>

<div class="fc-text" markdown>

## Parallel workers on the same cube, without conflict.

Preallocate the cube once and give each worker its own window of slots. The workers write at the same time, and Firecube records each claim and refuses any worker whose window overlaps another.

[Run parallel Zarr writes](operations/parallel-writes/run.md){ .md-button .md-button--primary }
[How Parallel Writes Stay Safe](concepts/parallel-writes/index.md){ .md-button }

</div>

<div class="fc-figure" markdown>

![A cube with 12 time slots is preallocated. Three workers each own a window of 4 slots and write at the same time. A fourth worker whose window overlaps two others is refused.](assets/images/home-slots-light.svg#only-light){ loading=lazy }
![A cube with 12 time slots is preallocated. Three workers each own a window of 4 slots and write at the same time. A fourth worker whose window overlaps two others is refused.](assets/images/home-slots-dark.svg#only-dark){ loading=lazy }

</div>

</div>

<div class="fc-band fc-band--alt fc-band--flip" markdown>

<div class="fc-text" markdown>

## Snapshot, release and archive a finished cube.

A snapshot freezes the metadata of the cube. A release gives a version name to an inventory of every object, and you can verify it later. An archive packs the whole cube into one zip file.

[Releases](operations/index.md#releases){ .md-button .md-button--primary }
[Snapshots](operations/index.md#snapshots){ .md-button }
[Archives](operations/index.md#archives){ .md-button }

</div>

<div class="fc-figure" markdown>

![A finished cube gets a snapshot, a release with an object inventory, a later verification and a zip archive.](assets/images/home-releases-light.svg#only-light){ loading=lazy }
![A finished cube gets a snapshot, a release with an object inventory, a later verification and a zip archive.](assets/images/home-releases-dark.svg#only-dark){ loading=lazy }

</div>

</div>

<div class="fc-band fc-band--wide" markdown>

<div class="fc-text" markdown>

## The plugin owns the meaning of the data.

Your plugin knows what the data means. It finds and reads the files and applies your own logic, such as regridding. Firecube takes care of batching, writing and recording, and builds the cube.

[Create a plugin](guides/plugins/create-a-plugin.md){ .md-button .md-button--primary }

</div>

<div class="fc-figure" markdown>

![Source files go to your plugin, which finds and reads them, applies your logic and returns a dataset. Firecube then batches, writes and records the data and builds the cube.](assets/images/home-plugin-flow-light.svg#only-light){ loading=lazy }
![Source files go to your plugin, which finds and reads them, applies your logic and returns a dataset. Firecube then batches, writes and records the data and builds the cube.](assets/images/home-plugin-flow-dark.svg#only-dark){ loading=lazy }

</div>

</div>

<div class="fc-band fc-band--alt fc-band--flip" markdown>

<div class="fc-text" markdown>

## Your dataset may already have a plugin.

Every plugin in the registry is its own Python package. If your dataset is not listed, write a plugin and add it to the table with a pull request.

[Plugin registry](plugin-registry/index.md){ .md-button .md-button--primary }
[Add your plugin](plugin-registry/index.md#add-your-plugin){ .md-button }

</div>

<div class="fc-table" markdown>

| Plugin | What it ingests |
|---|---|
| `firecube-mtg-fci-l1c` | MTG FCI Level 1C FDHSI and HRFI products, into direct-region Zarr stores |
| `firecube-quickstart-plugin` | The worked example: time-indexed NetCDF files written to a Zarr cube |
| **+ your plugin** | Add a row to this table with a pull request. |

</div>

</div>

<div class="fc-band fc-tools" markdown>

## Tools for the whole life of a cube.

=== "Rechunking"

    Change the chunk layout of a finished cube. Firecube copies the cube into a new one with the layout you choose. It compares the copy with the source bit for bit and leaves the source as it is.

    [Rechunk a cube](operations/zarr/rechunk/plan-and-run.md){ .md-button .md-button--primary }
    [What a rechunk costs](concepts/zarr-products/rechunk.md){ .md-button }

    ![A cube is copied with a new chunk layout and the copy is compared with the source.](assets/images/home-rechunk-light.svg#only-light){ loading=lazy }
    ![A cube is copied with a new chunk layout and the copy is compared with the source.](assets/images/home-rechunk-dark.svg#only-dark){ loading=lazy }

=== "Observability"

    One command emits structured logs and traces while it runs and, if you configure a Pushgateway, pushes its metrics before it exits. No sidecar is needed.

    [Observability](concepts/observability/index.md){ .md-button .md-button--primary }
    [Enable observability](operations/enable-observability.md){ .md-button }

    ![One ingest command emits logs, traces and metrics.](assets/images/home-observability-light.svg#only-light){ loading=lazy }
    ![One ingest command emits logs, traces and metrics.](assets/images/home-observability-dark.svg#only-dark){ loading=lazy }

=== "More tools"

    Firecube also runs compliance checks on a cube. It takes its source files from a STAC API and writes an Intake catalog. It builds multiresolution layers and offers its commands as a Python API.

    [Concepts](concepts/index.md){ .md-button .md-button--primary }
    [Operations](operations/index.md){ .md-button }
    [Reference](reference/index.md){ .md-button }

    ![Eight more topics from the documentation appear one by one.](assets/images/home-more-tools-light.svg#only-light){ loading=lazy }
    ![Eight more topics from the documentation appear one by one.](assets/images/home-more-tools-dark.svg#only-dark){ loading=lazy }

</div>
