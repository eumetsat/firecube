# Output Formats

This page is for plugin authors and operators who choose what a Firecube product is written as. After it, you know which output format fits which product shape and how the archive formats relate to them.

Firecube writes two product formats. **Zarr** holds multidimensional arrays. **Parquet** holds tables. Firecube also writes an archive of a finished Zarr product as one file. The default archive format is **zip**. The **Tensogram** archive format is deprecated.

The output format is separate from storage. The same product shape can go to a local `file://` target or an `s3://` target. Only the ingest flags change.

<figure markdown="span">
  ![Firecube turns source products into Zarr, Parquet, or Tensogram outputs.](../../assets/images/firecube-output-format-choice.svg){ width="820" }
  <figcaption markdown="span">Pick the output format from the product shape first. Storage is a separate runtime choice.</figcaption>
</figure>

## Choose By Product Shape

| Your product is | Use | Why |
|---|---|---|
| A multidimensional array product | **[Zarr](zarr/index.md)** | Readers can open subsets of a large array product without downloading everything. |
| Rows, detections, point observations, or feature records | **[Parquet](parquet.md)** | Each batch can write independent columnar files that downstream tools can filter efficiently. |
| A finished Zarr product that must move as one file | **[Zip archive](zip-archive.md)** | The product becomes one `.zip` file for transfer, download or backup. This is the default archive format. |
| An existing `.tgm` archive | **[Tensogram](tensogram.md)** | Firecube restores `.tgm` files. The creation of `.tgm` archives is deprecated. |

A plugin produces a Zarr or Parquet product. An archive is not a product format. It packages a finished Zarr product. To build a plugin, use the [Plugin Development overview](../../guides/plugins/index.md) to choose the public class. The pages here describe the persisted product, not the plugin implementation.

## Next Steps

- **[Zarr](zarr/index.md)**: understand groups, arrays and stored units
- **[Parquet](parquet.md)**: understand the dataset and part-file layout
- **[Zip Archive](zip-archive.md)**: understand what a zip archive holds and restores
- **[Tensogram](tensogram.md)**: understand the deprecated `.tgm` format
- **[Create a Plugin](../../guides/plugins/create-a-plugin.md)**: create a plugin after choosing the product shape
- **[Tune Performance](../../operations/tune-performance.md)**: tune chunking, sharding, compression and batch size
