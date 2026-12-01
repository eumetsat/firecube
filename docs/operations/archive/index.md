# Archive Operations

Use archive operations to turn a finished Zarr product into a portable `.zip` file. The command writes a zip archive by default. You can inspect, validate and restore the archive back to Zarr.

The deprecated Tensogram `.tgm` format still works. Version v0.2.0 removes the creation of `.tgm` archives. Restore of an existing `.tgm` archive stays.

Archive operations are separate from normal product ingestion. An archive is a portable artifact. The restored Zarr product gets its own ChunkManager state.

An archive is not a release and not a snapshot. See [How A Release Differs From A Snapshot And An Archive](../releases/index.md#how-a-release-differs-from-a-snapshot-and-an-archive).

## Storage Options

Only `archive create` and `archive restore` take the storage flags. The rules for the flags are in the [Configuration Reference](../../reference/config.md), and the S3 credentials are in [Configure S3 Access](../s3-access.md).

## Command Groups

| Command | Use it for |
|---|---|
| `firecube archive create` | Convert Zarr to a `.zip` file, or with `--since` to an incremental `.zip` file. |
| `firecube archive info` | Show archive metadata. |
| `firecube archive list` | List archived groups and variables. |
| `firecube archive validate` | Check archive integrity. |
| `firecube archive restore` | Restore `.zip` or `.tgm` back to Zarr. |

The archive file must be a local file for every command. A zip restore writes to a local target only.

## Next Steps

Zip archives:

- **[Create Archives](create.md)** — create a full or incremental `.zip` archive
- **[Inspect And Validate Archives](inspect.md)** — inspect metadata or verify archive integrity
- **[Restore Archives](restore.md)** — restore a `.zip` file to Zarr
- **[Archive And Restore From Python](archive-from-python.md)** — archive and restore from a script

Backup chains:

- **[Back Up A Product With Incremental Backups](incremental-backups.md)** — keep the chunk bytes of a product in a chain of `.zip` archives
- **[Read A Release With Xarray](read-a-release-with-xarray.md)** — open the data of a release or a backup from its `.zip` archive

Tensogram (deprecated):

- **[Work With Tensogram Archives](tensogram.md)** — create, inspect or restore a `.tgm` file
- **[Tensogram Output Format](../../concepts/output-formats/tensogram.md)** — what a Tensogram file is
