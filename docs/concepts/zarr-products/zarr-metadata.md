# Zarr Metadata

Operators and plugin authors learn here what the consolidated image of a Zarr product is and which writer decides an attribute. After this page, you can say why a reader sees an old shape.

A Zarr v3 product describes each array and group in one `zarr.json` document. A reader that opens the tree reads one document for each node. On object storage, that costs one request for each document.

## The Consolidated Image

A consolidated image is a copy of the array and group documents below a group. In a Zarr v3 product, the copy sits in the `zarr.json` of the group. In a Zarr v2 product, it sits in the `.zmetadata` of the group. A reader that trusts the image opens the whole tree with one read. The live documents stay the source of truth.

The figure shows a root `zarr.json` that holds a copy of the array document. Look at the shape in the copy and the shape in the live document. They differ after an ingest grew the array.

<figure markdown="span">
  ![The root zarr.json copies the array shape as 4 by 3. The live array document says 6 by 3. The default reader follows the copy.](../../assets/images/firecube-consolidated-image-light.svg#only-light){ width="860" }
  ![The root zarr.json copies the array shape as 4 by 3. The live array document says 6 by 3. The default reader follows the copy.](../../assets/images/firecube-consolidated-image-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">The image is a copy. A refresh rebuilds it from the live documents.</figcaption>
</figure>

| Product | Image |
|---|---|
| A Zarr v3 product that an ingest wrote | None. The option `zarr_consolidate` does not change that. A zarr-python call, such as `zarr.consolidate_metadata`, adds one. |
| An adopted Zarr v3 store | The image that its writer made, if any. |
| A Zarr v2 store | The `.zmetadata` of its root, if its writer consolidated it. |
| A store after `firecube zarr upgrade` | An image in the root `zarr.json`, built from the `.zmetadata`. None if the v2 root had none. |

## Why A Reader Sees An Old Shape

The default reader of zarr-python and xarray trusts the image if one exists. A reader that passes `consolidated=False` reads the live documents. A reader that passes `consolidated=True` needs an image. If the product has none, xarray raises a `ValueError`.

An ingest that grows an array writes the live document of the array and not the image. The default reader then returns the old shape. After such an ingest, Firecube logs one warning that names the refresh command. The warning covers the root image and written groups' images.

The example grew the array `temperature` from 4 to 6 rows after an image existed. The script opens the product twice with xarray:

```python
import xarray as xr

path = "out/cm.zarr"
print(xr.open_zarr(path)["temperature"].shape)
print(xr.open_zarr(path, consolidated=False)["temperature"].shape)
```

```text
(4, 3)
(6, 3)
```

## Refreshing The Image

A refresh rebuilds the image of each group that already carries one, from the live documents below it. Child groups come first and the root comes last. A refresh creates no image and writes no other document. If every image is current, it writes nothing. If a document changes during the run, the run stops.

Three commands write an image that exists:

| Command | Effect on an existing image |
|---|---|
| `firecube zarr metadata consolidate` | Rebuilds each image from the live documents. |
| `firecube zarr metadata set` and `apply` | Rewrite the root image from the changed documents. |
| `firecube zarr multires` | Rebuilds each image after it writes the layers. |

`firecube zarr compare --strict` checks that each image matches the documents that it summarises.

## Attributes After A Metadata Change

A Zarr metadata revision changes an attribute in the documents of a finished product. A later ingest also writes attributes. The ingest compares nothing with the metadata revision. The write path of the ingest decides which value stays.

| Write path | A changed group attribute |
|---|---|
| [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] without a slot range, and `firecube zarr preallocate` | A declared key replaces the stored value. A stored key that the plugin does not declare stays. |
| [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] with `--slot-start` and `--slot-end` | The stored attributes stay if every declared array exists and matches. If the ingest creates an array, the row above applies. |
| [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] append | The stored attributes stay. The ingest logs `Group attributes differ from stored; keeping first-write values`. |
| [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] first write to an existing root group | The stored keys and the plugin keys stay. The plugin value wins. |

A DirectZarr ingest writes the attributes of an array when it creates the array. A slot-range ingest refuses a declared array attribute that differs from the stored one, with a `Schema drift` error.

A plugin that declares the key overwrites a value that you set, in every row where the plugin value replaces or wins. To keep a changed value, declare it in the plugin before the next ingest.

!!! note "Limits"
    A refresh copies the live documents and repairs none of them. A reader that must not trust an old image can pass `consolidated=False`.

## What's Next

- **Task:** [Refresh The Consolidated Metadata Of A Zarr Product](../../operations/zarr/consolidate-metadata.md) refreshes the image after an ingest.
- **Task:** [Change Zarr Metadata](../../operations/zarr/change-metadata.md) changes one attribute of a finished product.
- **Task:** [Apply A Plugin Metadata Revision](../../operations/zarr/apply-a-metadata-revision.md) applies a metadata revision that a plugin installs.
- **Task:** [Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md#know-what-an-ingest-does-to-changed-attributes) declares the value in the plugin.
- **Next concept:** [Exclusive Maintenance](../maintenance-runs.md) explains how a refresh keeps other writers away.
