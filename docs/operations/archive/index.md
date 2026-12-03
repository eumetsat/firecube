# Archive Operations

This page is for operators who turn a finished Zarr product into a portable `.zip` file. The command writes a zip archive by default. You can inspect, validate and restore the archive back to Zarr.

The Tensogram `.tgm` format is the other archive format. See [Work With Tensogram Archives](tensogram.md).

Archive operations are separate from normal product ingestion. An archive is a portable artifact. The restored Zarr product gets its own ChunkManager state.

An archive is not a release and not a snapshot. See [Snapshots, Releases And Archives](../../concepts/versioning/index.md) for how the kinds differ.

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

- **Task:** [Create Archives](create.md). Create a full or incremental `.zip` archive.
- **Task:** [Inspect And Validate Archives](inspect.md). Inspect metadata or validate archive integrity.
- **Task:** [Restore Archives](restore.md). Restore a `.zip` file to Zarr.
- **Task:** [Archive And Restore From Python](archive-from-python.md). Archive and restore from a script.
- **Task:** [Back Up A Product With Incremental Backups](incremental-backups.md). Keep the chunk bytes of a product in a chain of `.zip` archives.
