# Tensogram

Operators who hold `.tgm` archives read this page to learn what a Tensogram file holds and what its restore keeps.

Firecube uses [Tensogram](https://github.com/ecmwf/tensogram) to write Zarr data as a single `.tgm` file. `archive create --archive-format tensogram` writes it from an existing Zarr product. The file suits a chunked product that must be transferred, downloaded or kept in cold storage.

Zarr remains the layout for ingestion and analysis. [Archives](archives.md) compares the Tensogram format with the zip format.

<figure markdown="span">
  ![A Zarr product is packaged into Tensogram data messages plus a final ChunkManager message, then restored back to Zarr.](../../assets/images/firecube-tensogram-flow.svg){ width="820" }
  <figcaption markdown="span">Firecube packages selected Zarr data into `.tgm` messages and stores ChunkManager records as the final message. A restore recreates the spans and the runs that own them.</figcaption>
</figure>

## Tensogram And Zarr

Zarr is the layout for incremental writes and partial reads. Tensogram packs selected Zarr data into messages inside one file. A restore of the file recreates a Zarr product.

A Tensogram archive stores the arrays in its own encoding. A restored store therefore carries other array attributes than its source. It can also differ in the names of the coordinates and in the dtype of time.

### Example: Compare A Restored Store With Its Source

The example restored a `.tgm` archive of a small product with `archive restore`. The command compares the source with the restored store:

```bash
firecube zarr compare file:///tmp/vr/MY_PRODUCT.zarr file:///tmp/vr/tgm/restored.zarr
```

The command exits with status 1. The restored arrays carry four extra attributes: `name`, `zarr_chunks`, `zarr_compressor` and `zarr_fill_value`:

```text
array temperature: attrs[name] <missing> != 'temperature'
array temperature: attrs[zarr_chunks] <missing> != [4, 2]
array temperature: attrs[zarr_compressor] <missing> != {'name': 'zstd', 'configuration': {'level': 0, 'checksum': False}}
array temperature: attrs[zarr_fill_value] <missing> != nan
array time: attrs[name] <missing> != 'time'
array time: attrs[zarr_chunks] <missing> != [4]
array time: attrs[zarr_compressor] <missing> != {'name': 'zstd', 'configuration': {'level': 0, 'checksum': False}}
array time: attrs[zarr_fill_value] <missing> != 0
array x: attrs[name] <missing> != 'x'
array x: attrs[zarr_chunks] <missing> != [2]
array x: attrs[zarr_compressor] <missing> != {'name': 'zstd', 'configuration': {'level': 0, 'checksum': False}}
array x: attrs[zarr_fill_value] <missing> != 0
```

## The Restore Of A Tensogram Archive

A Tensogram archive of a Firecube product also holds the spans, the runs and the claims of the product. A restore replays the spans and the runs that own them. The restored product keeps the history of its writes.

A restore does not bring back the metadata snapshots, the inventories or the release records. A restored product lists no snapshot and no release.

The figure compares what a zip restore and a Tensogram restore bring back.

<figure markdown="span">
  ![A zip restore returns the arrays byte for byte plus snapshots, inventories, release records and runs. A Tensogram restore returns re-encoded arrays and runs.](../../assets/images/firecube-versions-formats.svg){ width="820" }
  <figcaption markdown="span">What a zip restore and a Tensogram restore bring back.</figcaption>
</figure>

## The Selection Options

Only the Tensogram format takes `--group`, `--start-date`, `--end-date` and `--variables`. They select a part of the product. A zip archive holds the whole product. The command exits 2 when you pass one of these options with a zip archive.

A Tensogram archive is never incremental. `archive create --since` with `--archive-format tensogram` exits 2.

## The Fit Of Each Format

Choose Tensogram when a consumer reads the file in its Tensogram encoding. Choose it when you archive only some groups, dates or variables.

Choose zip when you need the Zarr payload and metadata byte for byte. Choose zip when you need snapshots, release records or an incremental chain after a restore.

## Open With Xarray

A consumer with `tensogram-xarray` installed can open a `.tgm` file with the xarray engine `tensogram`. Firecube does not need that package. The `.tgm` workflows of Firecube are in [Work With Tensogram Archives](../../operations/archive/tensogram.md).

!!! note "Limits"
    A Tensogram restore returns no metadata snapshot, no inventory and no release record.

    A Tensogram archive is never incremental.

    A command that reads or writes a `.tgm` file needs the `tensogram` extra.

## Next Steps

- **Task:** [Work With Tensogram Archives](../../operations/archive/tensogram.md) shows how to create, inspect or restore `.tgm` files.
- **Task:** [Archive Operations](../../operations/archive/index.md) lists the archive commands.
- **Next concept:** [Archives](archives.md) compares the zip format and the Tensogram format.
- **Next concept:** [Zarr](../output-formats/zarr/index.md) explains the normal chunked product layout.
