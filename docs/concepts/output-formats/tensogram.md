# Tensogram

This page is for operators who hold `.tgm` archives. After it, you understand what a Tensogram file is and how a restore differs from the source. You also know when to keep a `.tgm` archive.

!!! warning "Tensogram creation is deprecated"
    The default archive format is zip. `--archive-format tensogram` is deprecated. Version v0.2.0 removes the creation of `.tgm` archives. Restore of an existing `.tgm` archive stays. See [Archive Operations](../../operations/archive/index.md).

Firecube uses [Tensogram](https://github.com/ecmwf/tensogram) to write Zarr data as a single `.tgm` file. The file suits a chunked Zarr product that must be transferred, downloaded or kept in cold storage.

Zarr remains the normal cube layout for ingestion and analysis. The `.tgm` file is a package that Firecube creates from an existing Zarr product. The [zip archive](zip-archive.md) is the default package.

<figure markdown="span">
  ![A Zarr product is packaged into Tensogram data messages plus a final ChunkManager message, then restored back to Zarr.](../../assets/images/firecube-tensogram-flow.svg){ width="820" }
  <figcaption markdown="span">Firecube packages selected Zarr data into `.tgm` messages and stores ChunkManager records as the final message. A restore recreates the spans and the runs that own them.</figcaption>
</figure>

## Tensogram And Zarr

Zarr is the normal layout for incremental writes and partial reads. Tensogram packs selected Zarr data into messages inside one file. A restore of the file recreates a Zarr product.

A Tensogram archive stores the arrays in its own encoding. A restored store therefore differs from its source in the names of the coordinates, the dtype of time and the attributes. The zip format preserves the Zarr payload and metadata of the source.

When Firecube packages one of its Zarr products, it also includes the spans, the runs and the claims of the product. A restore replays the spans and the runs that own them. It does not restore the claims, the metadata snapshots or the release records. A restored product has the history of what was written, and it has no release.

## When To Keep A `.tgm` Archive

Keep a `.tgm` archive in three cases:

- A consumer reads the file in its Tensogram encoding.
- The data in the archive has no other copy.
- The product needs no release, no snapshot and no store that keeps the source payload.

Do not rely on a `.tgm` archive when you need one of these results:

- A restored store that keeps the Zarr payload and metadata of the source. Only a zip archive gives it.
- A release or a metadata snapshot of the product. A `.tgm` restore returns neither.
- An incremental backup chain. Only zip archives take `--since`.

The restore of a `.tgm` archive stays after v0.2.0. Keeping an existing archive is therefore safe. Creating a new one is not, because v0.2.0 removes the creation.

To keep a release, copy it to a zip archive. Zip is also the format of incremental backups. See [Back Up A Product With Incremental Backups](../../operations/archive/incremental-backups.md).

## Open With Xarray

A consumer with `tensogram-xarray` installed can open a `.tgm` file with the xarray engine `tensogram`. Firecube does not need that package. The `.tgm` workflows of Firecube are in [Work With Tensogram Archives](../../operations/archive/tensogram.md).

## Next Steps

- **[Zip Archive](zip-archive.md)**: the default archive format
- **[Work With Tensogram Archives](../../operations/archive/tensogram.md)**: create, inspect or restore `.tgm` files
- **[Archive Operations](../../operations/archive/index.md)**: the archive commands
- **[Zarr](zarr/index.md)**: understand the normal chunked product layout
