# Output Formats

This page is for plugin authors and operators who choose what a Firecube product is written as. After it, you know which output format fits which product shape.

Firecube writes two product formats. **Zarr** holds multidimensional arrays. **Parquet** holds tables. An archive is not a product format. [Snapshots, Releases And Archives](../versioning/index.md) explains the archive of a finished Zarr product.

The output format is separate from storage. The same product shape can go to a local `file://` target or an `s3://` target. Only the ingest flags change.

<figure markdown="span">
  ![Firecube turns source products into Zarr or Parquet outputs.](../../assets/images/firecube-output-format-choice.svg){ width="820" }
  <figcaption markdown="span">Pick the output format from the product shape first. Storage is a separate runtime choice.</figcaption>
</figure>

## Choose By Product Shape

| Your product is | Use | Why |
|---|---|---|
| A multidimensional array product | **[Zarr](zarr/index.md)** | Readers can open subsets of a large array product without downloading everything. |
| Rows, detections, point observations, or feature records | **[Parquet](parquet.md)** | Each batch can write independent columnar files that downstream tools can filter efficiently. |

A plugin produces a Zarr or Parquet product. To build a plugin, use the [Plugin Development overview](../../guides/plugins/index.md) to choose the public class. The pages here describe the persisted product, not the plugin implementation.

## Example: The Output Format Of A Plugin Class

The public class that a plugin extends fixes the output format. Each class has the attribute `output_format`. This script prints it for three classes:

```python
import firecube.plugin_sdk as sdk

for name in ("GenericZarrIngestor", "DirectZarrIngestor", "GenericParquetIngestor"):
    print(name, getattr(sdk, name).output_format)
```

The script prints:

```text
GenericZarrIngestor zarr
DirectZarrIngestor zarr
GenericParquetIngestor parquet
```

Two Zarr classes write the same format with different write models. [Zarr](zarr/index.md) compares them.

## Next Steps

- **Task:** [Create A Plugin](../../guides/plugins/create-a-plugin.md) creates a plugin after you choose the product shape.
- **Task:** [Tune Performance](../../operations/tune-performance.md) tunes chunking, sharding, compression and batch size.
- **Next concept:** [Zarr](zarr/index.md) explains groups, arrays and stored units.
- **Next concept:** [Parquet](parquet.md) explains the dataset and part-file layout.
- **Next concept:** [Snapshots, Releases And Archives](../versioning/index.md) explains how a snapshot, a release and an archive keep a finished Zarr product.
