# Inspect And Validate Archives

This page is for the operator who holds an archive file. After it, you can read the metadata of the archive, list its contents and validate its integrity before a transfer or a restore.

The examples use a zip archive. The commands take a `.tgm` file with the same flags. The `.tgm` output is in [Work With Tensogram Archives](tensogram.md#inspect-a-tensogram-archive).

```bash
ARCHIVE_URI="file:///data/archives/MY_PRODUCT.zip"
```

The archive must be a local file. The three commands take no storage flags.

## Show Metadata

```bash
firecube archive info --archive "$ARCHIVE_URI"
```

Expected output resembles:

```text
Path:           /data/archives/MY_PRODUCT.zip
Format:         zip
Size:           0.01 MB
Entries:        18
Groups:         (root), data
Control-plane:  present

Group: data
  Variables:
    temperature: shape=[4, 2, 3] dtype=float64 chunks=[4, 2, 3] codec=zstd
```

For an archive that has a marker, the output adds the lines `Mode:`, `Version:`, `Previous release:`, `Previous backup URI:` and `Deleted keys:`. See [Inspect And Validate A Backup](incremental-backups.md#inspect-and-validate-a-backup).

Use JSON for scripts:

```bash
firecube archive info --archive "$ARCHIVE_URI" --format json
```

`archive info` offers the formats `table` and `json`. The JSON object has the keys `path`, `format`, `size_bytes`, `entries`, `groups`, `has_controlplane`, `marker` and `group_details`.

## List Contents

```bash
firecube archive list --archive "$ARCHIVE_URI"
```

The command prints each group as an xarray dataset. Expected output resembles:

```text
Groups: 1

Group: (root)
<xarray.Dataset> Size: 192B
Dimensions:      (time: 4, y: 2, x: 3)
Dimensions without coordinates: time, y, x
Data variables:
    temperature  (time, y, x) float64 192B dask.array<chunksize=(4, 2, 3), meta=np.ndarray>
```

Add `-f json` to print every variable of each group as JSON. The output starts with the keys `format` and `groups`.

## Root Group Label

If the archive holds the root group of the source product, the commands label that group `(root)`. `archive info` and `archive list` print `Group: (root)`. `archive info` prints `(root)` in the `Groups:` line. `archive create` prints it in its own `Groups:` line.

## Validate Integrity

```bash
firecube archive validate --archive "$ARCHIVE_URI"
```

Expected output:

```text
VALID: /data/archives/MY_PRODUCT.zip (no issues)
```

The command validates the CRC of every entry. It also validates that the archive opens as Zarr. Use `--quick` to skip the CRC step:

```bash
firecube archive validate --archive "$ARCHIVE_URI" --quick
```

Add `-f json` to print the result as JSON:

```json
{
  "path": "/data/archives/MY_PRODUCT.zip",
  "valid": true,
  "issues": []
}
```

A file that is not a zip archive is invalid. The command exits with code 1:

```text
INVALID: /data/archives/BAD.zip (1 issue(s))
  not a zip file: File is not a zip file
```

`archive validate` tests one file. A restore of a backup chain tests the whole chain. See [Back Up A Product With Incremental Backups](incremental-backups.md).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Archive not found: …` (exit 1) | The archive path is wrong, or the create failed. | Correct `ARCHIVE_URI`, or run `archive create` again. |
| `Remote .zip artifacts not yet supported` (exit 1) | The `--archive` value is a remote URI. | Copy the file to local disk. |
| `INVALID: …` (exit 1) | The archive is incomplete or corrupt. | Create the archive again from the source product. |
| `requires the tensogram extras` | The archive is a `.tgm` file, and the tensogram extra is not installed. | See [Work With Tensogram Archives](tensogram.md#prerequisites). |

## Next Steps

- **Task:** [Create Archives](create.md). Rebuild or replace an archive.
- **Next task:** [Restore Archives](restore.md). Restore a validated archive to a Zarr product.
