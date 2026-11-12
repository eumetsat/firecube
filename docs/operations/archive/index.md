# Archive Operations

Use archive operations to turn a finished Zarr product into a portable
`.zip` file. The command writes a zip archive by default. Both the zip format
and the deprecated Tensogram `.tgm` format can be inspected, validated, and
restored back to Zarr. Version v0.2.0 removes the creation of `.tgm` archives.
Restore of an existing `.tgm` archive stays.

Archive operations are separate from normal product ingestion. An archive
is a portable artifact; the restored Zarr product gets its own ChunkManager
state.

## Prerequisites

`.zip` archives need no extra. For `.tgm` archives, install Firecube with the
tensogram extra:

```bash
uv pip install 'firecube[tensogram]'
```

The archive commands infer the storage type from the URI scheme. A `file://`
URI selects `local`, and an `s3://` URI selects `s3`. The driver defaults to
`fsspec`. The storage flags are optional.

To state a value yourself, pass the flags. The `--storage-type` value must
match the URI scheme. Otherwise the command exits with an error. The
`--storage-driver` flag takes `fsspec` or `obstore`.

```bash
--storage-type local
--storage-driver fsspec
```

For S3-backed products, configure credentials as described in
[Configuration Reference](../../reference/config.md).

## Command Groups

| Command | Use it for |
|---|---|
| `firecube archive create` | Convert Zarr to a `.zip` file, or with `--since` to an incremental `.zip` file. |
| `firecube archive info` | Show archive metadata. |
| `firecube archive list` | List archived groups and variables. |
| `firecube archive validate` | Check archive integrity. |
| `firecube archive restore` | Restore `.tgm` or `.zip` back to Zarr. |

`.zip` archives must be local files and restore to local targets only.

## Next Steps

- **[Create Archives](create.md)** — create a full or incremental `.zip` archive
- **[Inspect And Validate Archives](inspect.md)** — inspect metadata or verify archive integrity
- **[Restore Archives](restore.md)** — restore a `.tgm` or `.zip` file to Zarr
- **[Back Up A Product With Incremental Backups](incremental-backups.md)** — keep the chunk bytes of a product in a chain of `.zip` archives
- **[Read A Release With Xarray](read-a-release-with-xarray.md)** — open the data of a release from its `.zip` archive
- **[Tensogram Output Format](../../concepts/output-formats/archive.md)** — format overview
