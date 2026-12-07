# Tensogram

Operators who hold `.tgm` archives read this page to learn what a Tensogram file holds and what its restore keeps.

Firecube uses [Tensogram](https://github.com/ecmwf/tensogram) to write Zarr data as a single `.tgm` file. `archive create --archive-format tensogram` writes it from an existing Zarr product. The file suits a chunked product that must be transferred, downloaded or kept in cold storage. [Archives](archives.md) compares the Tensogram format with the zip format.

The figure follows a Zarr product into a `.tgm` file and back to Zarr. The last message of the file holds the control-plane records.

<figure markdown="span">
  ![Firecube packs a Zarr product into Tensogram data messages and one final message of control-plane records. A restore writes Zarr again.](../../assets/images/firecube-tensogram-flow-light.svg#only-light){ width="820" }
  ![Firecube packs a Zarr product into Tensogram data messages and one final message of control-plane records. A restore writes Zarr again.](../../assets/images/firecube-tensogram-flow-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">Firecube packs selected Zarr data into `.tgm` messages and stores the control-plane records as the final message. A restore recreates the spans and the runs that own them.</figcaption>
</figure>

## Tensogram And Zarr

Zarr is the layout for incremental writes and partial reads. Tensogram packs selected Zarr data into messages inside one file. A restore of the file recreates a Zarr product.

A Tensogram archive stores the arrays in its own encoding. A restored store therefore carries other array attributes than its source. The dtype of the time coordinate can differ too.

### Example: Compare A Restored Store With Its Source

The example restores a `.tgm` archive of the product of the learning path with `archive restore`. The command compares the source with the restored store. The output starts with these lines:

```bash
firecube zarr compare \
  "file://${PWD}/out/cube.zarr" \
  "file://${PWD}/tgm/restored.zarr"
```

The command exits with status 1. The restored arrays gain the attributes `name`, `zarr_chunks`, `zarr_compressor` and `zarr_fill_value`. They lose attributes such as `firecube_meaning`:

```text
array default/firecube_timestamp_state: attrs[firecube_meaning] {'0': 'unknown', '1': 'present', '2': 'deleted_by_firecube', '3': 'failed_batch'} != <missing>
array default/firecube_timestamp_state: attrs[name] <missing> != 'firecube_timestamp_state'
array default/firecube_timestamp_state: attrs[zarr_chunks] <missing> != [4]
array default/firecube_timestamp_state: attrs[zarr_compressor] <missing> != {'name': 'zstd', 'configuration': {'level': 0, 'checksum': False}}
array default/firecube_timestamp_state: attrs[zarr_fill_value] <missing> != 0
```

The full output also reports the time coordinate. Its dtype changes from `int64` to `float64`, and it loses the attributes `units` and `calendar`.

## The Restore Of A Tensogram Archive

A Tensogram archive of a Firecube product also holds the spans, the runs and the held claims of the product. A restore replays the spans and the runs that own them. The restored product keeps the history of its writes.

The figure compares what a zip restore and a Tensogram restore bring back.

<figure markdown="span">
  ![A zip restore returns exact arrays, snapshots, inventories, release records and runs. A Tensogram restore returns re-encoded arrays and runs.](../../assets/images/firecube-versions-formats-light.svg#only-light){ width="820" }
  ![A zip restore returns exact arrays, snapshots, inventories, release records and runs. A Tensogram restore returns re-encoded arrays and runs.](../../assets/images/firecube-versions-formats-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">What a zip restore and a Tensogram restore bring back.</figcaption>
</figure>

## The Selection Options

Only the Tensogram format takes `--group`, `--start-date`, `--end-date` and `--variables`. They select a part of the product. A zip archive holds the whole product. The command exits 2 when you pass one of these options with a zip archive.

A Tensogram archive is always full. `archive create --since` with `--archive-format tensogram` exits 2.

## The Fit Of Each Format

Choose Tensogram when a consumer reads the file in its Tensogram encoding. Choose it when you archive only some groups, dates or variables.

Choose zip when you need the Zarr payload and metadata byte for byte. Choose zip when you need snapshots, release records or an incremental chain after a restore.

## Open With Xarray

A consumer with `tensogram-xarray` installed can open a `.tgm` file with the xarray engine `tensogram`.

!!! note "Limits"
    A Tensogram restore returns the arrays and the runs. A restored product lists zero snapshots and zero releases.

    A command that reads or writes a `.tgm` file needs the `tensogram` extra.

## What's Next

- **Task:** [Create A Full Archive](../../operations/archive/create-a-full-archive.md) writes a full archive of a Zarr product.
- **Task:** [Restore An Archive](../../operations/archive/restore-an-archive.md) writes an archive back to a Zarr store.
- **Next concept:** [Archives](archives.md) compares the zip format and the Tensogram format.
- **Next concept:** [Zarr](../output-formats/zarr/index.md) explains the normal chunked product layout.
- **Reference:** [CLI Reference](../../reference/cli.md) lists `archive create` and `archive restore`.
