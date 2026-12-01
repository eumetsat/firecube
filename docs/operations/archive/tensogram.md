# Work With Tensogram Archives

This page is for the operator who must create, inspect or restore a Tensogram `.tgm` archive. After it, you can run each of the three tasks and you know what a restore returns.

!!! warning "Tensogram creation ends in v0.2.0"
    Do not start new work on `--archive-format tensogram`. Version v0.2.0 ends the creation of `.tgm` archives. Restore of an existing `.tgm` archive stays. Use the zip format for a new archive. See [Create Archives](create.md).

## Prerequisites

Install Firecube with the tensogram extra:

```bash
uv pip install 'firecube[tensogram]'
```

Without the extra, a command that reads or writes a `.tgm` file fails with `requires the tensogram extras`.

The `.tgm` file must be a local file. Every archive command refuses a remote `.tgm` file. A Tensogram restore can write to an S3 target.

```bash
TARGET="file:///data/products/MY_PRODUCT.zarr"
ARCHIVE_URI="file:///data/archives/MY_PRODUCT.tgm"
RESTORED_URI="file:///data/restored/MY_PRODUCT.zarr"
```

## Create A Tensogram Archive

Pass `--archive-format tensogram` and a path that ends in `.tgm`:

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "$ARCHIVE_URI" \
  --archive-format tensogram \
  --compression zstd
```

The command prints this warning on stderr, then creates the archive:

```text
Warning: --archive-format tensogram is deprecated. v0.2.0 removes creation of .tgm archives; restore of existing .tgm files stays. Use zip.
```

Expected output resembles:

```text
Archive created: /data/archives/MY_PRODUCT.tgm
  Snapshot: 81405763170d0b54ee049416d594e8f21afa9601cdee167bfaa4df6029dae494
  Groups: (root)
  Variables: temp
  Size: 0.00 MB
```

Only a Tensogram archive takes these options. A zip archive holds the whole product and ignores `--compression`.

- `--group` archives one product group.
- `--start-date` and `--end-date` archive a time range.
- `--variables` archives the named variables.
- `--compression` selects the codec. The values are `blosc2`, `szip`, `zstd`, `lz4`, `zfp` and `sz3`. The default is `zstd`.

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "$ARCHIVE_URI" \
  --archive-format tensogram \
  --group F024 \
  --start-date 2024-01-01 \
  --end-date 2024-02-01 \
  --variables FWI,lat,lon
```

The command exits 2 in these cases:

- You name a `.zip` path with `--archive-format tensogram`.
- You name a `.tgm` path with the zip format. A zip file at a `.tgm` path never restores, because restore picks the reader by the suffix.
- You pass `--since`. A Tensogram archive is never incremental.
- You pass `--group`, `--start-date`, `--end-date` or `--variables` with the zip format.

A Tensogram create follows the claim and run rules of zip. See [Access And Claims](create.md#access-and-claims).

## Inspect A Tensogram Archive

Show the metadata:

```bash
firecube archive info --archive "$ARCHIVE_URI"
```

Expected output resembles:

```text
Path:           /data/archives/MY_PRODUCT.tgm
Format:         v1 (multi-group)
Size:           0.00 MB
Groups:         data
Control-plane:  present

Group: data
  Source:    file:///data/products/MY_PRODUCT.zarr
  Codec:     zstd
  Variables:
    data: shape=[1000, 10] dtype=float32 chunks=[100, 10]
```

If the archive holds the root group of the source product, the commands label that group `(root)`.

List the contents:

```bash
firecube archive list --archive "$ARCHIVE_URI"
```

Expected output resembles:

```text
Messages: 2

Group: data
  Source:  file:///data/products/MY_PRODUCT.zarr
  Codec:   zstd
  Objects: 1
    [0] data: shape=[1000, 10] dtype=float32 compression=zstd

[control-plane]
  Product: product.zarr
```

Validate the file:

```bash
firecube archive validate --archive "$ARCHIVE_URI"
```

Expected output:

```text
VALID: /data/archives/MY_PRODUCT.tgm (2 message(s), no issues)
```

`--quick` validates the structure only. `-f json` prints the result of each command as JSON. The other options are in [Inspect And Validate Archives](inspect.md).

A `.tgm` archive with no messages is invalid. The command exits with code 1:

```text
INVALID: /data/archives/EMPTY.tgm (1 issue(s))
  [file] offset=0: Archive contains no messages.
```

## Restore A Tensogram Archive

Restore the archive to a Zarr store:

```bash
firecube archive restore \
  --archive "$ARCHIVE_URI" \
  --target "$RESTORED_URI"
```

Expected output resembles:

```text
restored group: data
Zarr restored: file:///data/restored/MY_PRODUCT.zarr
  Groups: data
  Variables: data
  Coordinates:
  Control-plane: restored
```

The label, dry-run and overwrite rules are the rules of every restore. See [Restore Archives](restore.md).

A restore returns the spans and the runs of the product, not the claims, the snapshots or the releases. See [Tensogram And Zarr](../../concepts/output-formats/tensogram.md#tensogram-and-zarr).

To keep a release, copy it to a zip file with `release create <version> --output <file>.zip`. See [Create A Copied Release](../releases/create.md#create-a-copied-release).

## Compare A Restore With Its Source

A Tensogram archive stores the arrays in its own encoding. A restore decodes them into a Zarr store that is not identical to the source. `firecube zarr compare` exits 1 and lists the differences. The restored store differs in these ways:

- The names of the coordinate arrays and the dimension names.
- The dtype of the time coordinate.
- The attributes of an array. The restore nests the user attributes inside one attribute named `attrs`. The restored array gains the keys `name`, `zarr_chunks`, `zarr_compressor` and `zarr_fill_value`.
- The attributes of the time coordinate. The restored coordinate does not keep its own attributes, for example `axis` and `standard_name`.

A source array with `units='K'` and `long_name='test data'` gives these lines:

```text
array temp: attrs[attrs] <missing> != {'units': 'K', 'long_name': 'test data'}
array temp: attrs[long_name] 'test data' != <missing>
array temp: attrs[units] 'K' != <missing>
```

A time coordinate also changes its dtype. This line comes from a source that stores native `datetime64[ns]` values:

```text
array data/timestamp: dtype datetime64[ns] != float64
```

Do not use `zarr compare` to gate a Tensogram restore. To validate the archive itself, run `firecube archive validate --archive "$ARCHIVE_URI"`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `requires the tensogram extras` | The tensogram extra is not installed. | Install `firecube[tensogram]` in the active environment. |
| `Invalid Tensogram archive <path>` | The archive failed its structural validation. Firecube deleted and replaced no existing data. | Do not restore this archive. Create a new archive from the source product. |
| `Error: Archive contains no messages.` | `archive info` read a `.tgm` archive with no messages. The command exits with code 1. | Create the archive again from the source product. |
| `INVALID: …` with `Archive contains no messages.` | `archive validate` found no messages. The command exits with code 1. | Create the archive again from the source product. |
| `Remote .tgm artifacts not yet supported` | The `--archive` value is a remote URI. | Copy the file to local disk. |
| `--archive names a .tgm file, but the archive format is zip` (exit 2) | The create names a `.tgm` path and uses the zip format. | Name a `.zip` path, or pass `--archive-format tensogram`. |

## Next Steps

- **[Concept: Tensogram](../../concepts/output-formats/tensogram.md)** — what a Tensogram file is and how it relates to Zarr
- **[Restore Archives](restore.md)** — the rules of a restore, an overwrite and a recovery
- **[Archive Operations](index.md)** — the map of all archive commands
