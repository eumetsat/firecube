# Inspect An Archive

Operators use this task to read an archive file before they move it or restore it. After it, you know what the archive holds and whether the file is intact.

## Before You Begin

- Hold the archive as a local file. The three commands take no storage options and refuse a remote URI.
- To read a Tensogram archive, install the extra with `uv pip install 'firecube[tensogram]'`.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The archive is `archives/quickstart_plugin.zip`, and the Tensogram archive is `archives/quickstart_plugin.tgm`. [Create A Full Archive](create-a-full-archive.md) writes both.

## Step 1: Read The Metadata

Print the format, the size, the marker and the variables of each group. The line `Mode` reads `full` for a full archive.

```bash
firecube archive info \
  --archive "file://${PWD}/archives/quickstart_plugin.zip"
```

```text
Path:           /tmp/firecube-docs/archives/quickstart_plugin.zip
Format:         zip
Size:           0.04 MB
Entries:        50
Mode:           full
Version:        archive-create-27ec0321-4805-4015-a26b-6e7b64ed9121
Previous release: -
Previous backup URI: -
Deleted keys:   0
Groups:         (root), default
Control-plane:  present

Group: default
  Variables:
    firecube_timestamp_state: shape=[4] dtype=uint8 chunks=[3] codec=zstd
    humidity_pct: shape=[4, 2, 3] dtype=float64 chunks=[3, 2, 3] codec=zstd
    latitude: shape=[2] dtype=float64 chunks=[2] codec=zstd
    longitude: shape=[3] dtype=float64 chunks=[3] codec=zstd
    temperature_c: shape=[4, 2, 3] dtype=float64 chunks=[3, 2, 3] codec=zstd
    timestamp: shape=[4] dtype=int64 chunks=[3] codec=zstd
```

An incremental archive prints the same lines with `Mode: incremental`. See [Create An Incremental Archive](create-an-incremental-archive.md#step-3-read-the-marker). Add `--format json` for scripts. The JSON object has the keys `path`, `format`, `size_bytes`, `entries`, `groups`, `has_controlplane`, `marker` and `group_details`.

## Step 2: List The Contents

Print each group as an xarray dataset. Add `-f json` to print every variable of each group as JSON.

```bash
firecube archive list \
  --archive "file://${PWD}/archives/quickstart_plugin.zip"
```

```text
Groups: 1

Group: default
<xarray.Dataset> Size: 460B
Dimensions:                   (timestamp: 4, latitude: 2, longitude: 3)
Coordinates:
  * timestamp                 (timestamp) datetime64[ns] 32B 2024-07-01 ... 2...
  * latitude                  (latitude) float64 16B 50.0 51.0
  * longitude                 (longitude) float64 24B 7.0 8.0 9.0
Data variables:
    firecube_timestamp_state  (timestamp) uint8 4B dask.array<chunksize=(3,), meta=np.ndarray>
    humidity_pct              (timestamp, latitude, longitude) float64 192B dask.array<chunksize=(3, 2, 3), meta=np.ndarray>
    temperature_c             (timestamp, latitude, longitude) float64 192B dask.array<chunksize=(3, 2, 3), meta=np.ndarray>
Attributes:
    title:    Sample Data for Quickstart Plugin
```

## Step 3: Validate The Archive

Validate the file. The command tests the CRC of every entry and that the archive opens as Zarr. The option `--quick` skips the CRC test.

```bash
firecube archive validate \
  --archive "file://${PWD}/archives/quickstart_plugin.zip"
```

```text
VALID: /tmp/firecube-docs/archives/quickstart_plugin.zip (no issues)
```

The command exits 1 and prints `INVALID` when it finds an issue. Add `-f json` to print the result as JSON.

## Step 4: Inspect A Tensogram Archive

The three commands take a `.tgm` file with the same options. Skip this step for a zip archive.

```bash
firecube archive info \
  --archive "file://${PWD}/archives/quickstart_plugin.tgm"
```

```text
Path:           /tmp/firecube-docs/archives/quickstart_plugin.tgm
Format:         v1 (multi-group)
Size:           0.01 MB
Groups:         default
Control-plane:  present

Group: default
  Source:    file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr
  Archived:  2026-12-04T11:32:41.227082+00:00
  Codec:     zstd
  Variables:
    firecube_timestamp_state: shape=[4] dtype=uint8 chunks=[3]
    humidity_pct: shape=[4, 2, 3] dtype=float64 chunks=[3, 2, 3]
    temperature_c: shape=[4, 2, 3] dtype=float64 chunks=[3, 2, 3]
```

```bash
firecube archive validate \
  --archive "file://${PWD}/archives/quickstart_plugin.tgm"
```

```text
VALID: /tmp/firecube-docs/archives/quickstart_plugin.tgm (2 message(s), no issues)
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Archive not found: …` (exit 1) | The path is wrong, or the create failed. | Correct the path, or run `archive create` again. |
| `Remote .zip artifacts not yet supported` (exit 1) | `--archive` names a remote URI. | Copy the file to local disk. |
| `INVALID: …` (exit 1) | The archive is incomplete or corrupt. | Create the archive again from the source product. |
| `Archive contains no messages.` | The `.tgm` file holds no message. | Create the archive again from the source product. |
| `requires the tensogram extras` | The archive is a `.tgm` file, and the extra is missing. | Install `firecube[tensogram]`. |

## What's Next

- **Next task:** [Restore An Archive](restore-an-archive.md) writes a validated archive back to a Zarr store.
- **Task:** [Create A Full Archive](create-a-full-archive.md) writes the archive again.
- **Task:** [Read An Archive With Xarray](read-a-release-with-xarray.md) opens the data without a restore.
- **Concept:** [Archives](../../concepts/versioning/archives.md) explains the marker that `archive info` prints.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `archive info`, `archive list` and `archive validate`.
