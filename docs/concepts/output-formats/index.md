# Output Formats

Plugin authors and operators who choose what a Firecube product is written as learn here which output format fits which product shape. After this page, you can pick Zarr or Parquet for a product.

!!! warning "Changed in 0.1.9"
    The command `firecube ingest` no longer takes `--output-format`. The public class of a plugin fixes the output format. The command `firecube plugins describe <name>` shows the output format of a plugin.

Firecube writes two product formats. **Zarr** holds multidimensional arrays. **Parquet** holds tables. An archive is a copy of a finished Zarr product and is not a product format. See [Snapshots, Releases And Archives](../versioning/index.md).

The output format is separate from storage. The same product shape can go to a local `file://` target or an `s3://` target. Only the ingest flags change.

<figure markdown="span">
  ![Firecube reads source files, zip files or remote URIs. Its plugin reads the data and its engine runs the batches. The output is a Zarr product or a Parquet product.](../../assets/images/firecube-output-format-choice-light.svg#only-light){ width="820" }
  ![Firecube reads source files, zip files or remote URIs. Its plugin reads the data and its engine runs the batches. The output is a Zarr product or a Parquet product.](../../assets/images/firecube-output-format-choice-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">Pick the output format from the product shape first. Storage is a separate runtime choice.</figcaption>
</figure>

## Choose By Product Shape

| Your product is | Use | Why |
|---|---|---|
| A multidimensional array product | **[Zarr](zarr/index.md)** | Readers can open subsets of a large array product without downloading everything. |
| Rows, detections, point observations or feature records | **[Parquet](parquet.md)** | Each batch can write independent columnar files that downstream tools can filter efficiently. |

## What's Next

- **Task:** [Create A Plugin](../../guides/plugins/create-a-plugin.md) creates a plugin after you choose the product shape.
- **Overview:** [Plugin Development](../../guides/plugins/index.md) helps you choose the public class.
- **Task:** [Speed Up Zarr Writes](../../operations/tune-performance/speed-up-zarr-writes.md) tunes chunking, sharding, compression and batch size.
- **Next concept:** [Zarr Overview](zarr/index.md) explains groups, arrays and stored units.
- **Next concept:** [Parquet](parquet.md) explains the dataset and part-file layout.
- **Next concept:** [Snapshots, Releases And Archives](../versioning/index.md) explains how a snapshot, a release and an archive keep a finished Zarr product.
