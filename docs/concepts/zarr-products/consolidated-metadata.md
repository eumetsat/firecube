# Consolidated Metadata

Operators who read or refresh a product read this page to learn what the consolidated metadata image of a Zarr product is. After it, you understand why a reader sees an old array shape after an ingest.

A product on object storage holds one metadata document for each array and group. A reader that opens the tree needs one request for each document. The consolidated image removes most of those requests. It also makes the reader depend on a copy.

## The Image

A consolidated image is a copy of the array and group documents of a group. In a Zarr v3 product, the copy sits in the `zarr.json` of the group. In a Zarr v2 product, it sits in the `.zmetadata` of the group.

A reader that trusts the image opens the whole tree with one read of that file. The reader does not read each array document. This saves requests on object storage.

The image is a copy. The live array documents stay the source of truth. A refresh rebuilds the image from them.

## Which Products Have An Image

A Zarr v3 product that Firecube wrote has no image. An ingest writes none, and the template option `zarr_consolidate` does not change that. A zarr-python call, such as `zarr.consolidate_metadata`, adds one later.

An adopted Zarr v3 store can carry an image. A Zarr v2 store carries one if its writer consolidated it.

A `firecube zarr upgrade` of a v2 store builds the image of the root `zarr.json` from the `.zmetadata` of the v2 root. If the v2 root had no `.zmetadata`, the upgrade builds none.

## Who Reads The Image

The default reader of zarr-python and xarray trusts the image if one exists. A reader that passes `consolidated=False` ignores the image and reads the live documents.

A reader that passes `consolidated=True` needs an image. If the product has none, xarray raises a `ValueError`. See [Read A Release With Xarray](../../operations/releases/read-a-release-with-xarray.md).

## Why A Reader Sees An Old Shape

An ingest that grows an array writes the live document of the array. It does not rewrite the image. The default reader then returns the old shape until someone refreshes the image.

After such an ingest, Firecube logs one warning for the run. The warning names the refresh command. It covers the image of the root `zarr.json` only. A stale image in a child group gives no warning.

### Example: A Reader Sees An Old Shape

This example uses a Zarr v3 product whose array `temperature` grew from 4 to 6 rows after an image existed. The script opens the product twice with xarray. The first call trusts the image. The second call passes `consolidated=False` and reads the live documents.

```python
import xarray as xr

path = "/data/products/cm.zarr"
print(xr.open_zarr(path)["temperature"].shape)
print(xr.open_zarr(path, consolidated=False)["temperature"].shape)
```

```text
(4, 3)
(6, 3)
```

The default reader returns the old shape `(4, 3)`. The live document says `(6, 3)`. Run the refresh to make the image match:

```bash
firecube zarr metadata consolidate --target file:///data/products/cm.zarr
```

```text
wrote zarr.json in run zarr-metadata-consolidate-f323742c-4487-4530-9592-70cfccc9b9cf
```

The same script now prints `(6, 3)` twice. The run id varies.

## Refresh Behaviour

A refresh rebuilds the image of each group that already carries one. It builds each image from the live documents below that group. Child groups come first and the root comes last.

A refresh creates no image. A group without an image stays without one. If the product has no image, the command reports that and writes nothing. A refresh writes no other document and no chunk.

A refresh changes nothing if every image already matches its rebuilt bytes. The command reports that every image is current.

## Which Commands Touch The Image

Three commands write an image that exists. None of them creates one.

| Command | What it does to an existing image |
|---|---|
| `firecube zarr metadata consolidate` | Rebuilds each image from the live documents. |
| `firecube zarr metadata set` and `apply` | Rewrite the root image from the changed documents. |
| `firecube zarr multires` | Rebuilds each image after it writes the layers. |

Other commands, such as `firecube snapshot restore` and `firecube zarr compare --strict`, also act on the image. [Metadata And Snapshots](../../operations/zarr/metadata-and-snapshots.md) and [Compare Two Zarr Stores Bit For Bit](../../operations/zarr/compare-strict.md) state what they do.

## Refresh Safeguards

A refresh writes an image only while the document still holds the bytes that the plan read. If a document changes during the run, the run can stop with some images refreshed. The next run plans again from the live documents.

!!! note "Limits"
    A refresh does not repair a wrong live document. It copies what the documents say. If a reader must not trust an old image, refresh it or open the product with `consolidated=False`.

## Next Steps

- **Task:** [Refresh The Consolidated Metadata Of A Zarr Product](../../operations/zarr/consolidate-metadata.md) — refresh the image after an ingest
- **Task:** [Metadata And Snapshots](../../operations/zarr/metadata-and-snapshots.md) — choose the command that changes or captures metadata
- **Next concept:** [Exclusive Maintenance](../maintenance-runs.md) — how a refresh keeps other writers away
- **Task:** [Compare Two Zarr Stores Bit For Bit](../../operations/zarr/compare-strict.md) — how the strict comparison treats the image
