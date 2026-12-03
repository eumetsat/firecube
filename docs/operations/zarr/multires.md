# Build Multiresolution Layers

This page is for operators who hold a finished Zarr v3 product on a latitude and longitude grid. After it, you can add coarser copies of the data to the product with `firecube zarr multires`. A viewer can then read a coarse layer instead of the full grid.

The command writes each coarse layer as a group below `multires/` in the same product. It never changes the original arrays. To learn how the layers are built, read [Multiresolution Layers](../../concepts/zarr-products/multiresolution-layers.md).

## Prerequisites

- Install Firecube and activate its virtual environment.
- Stop every writer of the product. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- Make sure that the product records a label. See [Product Label](../../concepts/product-label.md).
- Make sure that the product holds Zarr v3 documents only. For a Zarr v2 store, run [Upgrade A Zarr v2 Store To v3](upgrade/index.md) first.
- Name the latitude and longitude coordinates of the dataset. Each coordinate must be 1-D and lie on its own dimension.
- For an `s3://` product, configure credentials as in [Configure S3 Access](../s3-access.md).

## Procedure

The example uses a product, `MY_PRODUCT`, on a 6 by 6 grid with a step of 1 degree.

1. Preview the layers. A dry run writes nothing. It goes through the same checks as the real run:

   ```bash
   firecube zarr multires \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --resolutions 3 \
     --dry-run
   ```

   Expected output resembles:

   ```json
   {
     "dry_run": true,
     "product": "MY_PRODUCT",
     "group": "",
     "store_uri": "file:///data/products/MY_PRODUCT.zarr",
     "layers": [
       "multires/3.0deg"
     ],
     "plan": [
       {
         "layer": "multires/3.0deg",
         "lat_factor": 3,
         "lon_factor": 3,
         "replaces_existing": false
       }
     ]
   }
   ```

   The key `replaces_existing` is `true` when a layer of that name exists. A real run replaces such a layer.

2. Build the layers:

   ```bash
   firecube zarr multires \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --resolutions 3
   ```

   The command prints its progress as JSON log lines on stderr. It prints the keys `product`, `group`, `store_uri` and `layers` as JSON on stdout. The list `layers` holds `multires/3.0deg`.

3. Open the layer with xarray. The grid is 2 by 2 now:

   ```python
   import xarray as xr

   layer = xr.open_zarr(
       "/data/products/MY_PRODUCT.zarr",
       group="multires/3.0deg",
       consolidated=False,
   )
   print(dict(layer.sizes))
   ```

   ```text
   {'time': 8, 'lat': 2, 'lon': 2}
   ```

## Choose The Options

- `-r` or `--resolutions` sets a resolution in degrees. Repeat the option for more layers. If you omit it, the command builds the layers 1.0 and 0.5.
- `-g` or `--group` names the group that holds the dataset. The layers go to `<group>/multires/<resolution>deg`. If you omit it, the command uses the root.
- `--lat-name` and `--lon-name` name the coordinates to coarsen. The defaults are `lat` and `lon`.
- `--dry-run` prints the plan and writes nothing.

The command takes no `--write-mode` and no `--yes-i-really-mean-it`. [`firecube zarr multires`](../../reference/cli.md#firecube-zarr-multires) lists every option with its default.

Do not pass `--storage-anonymous`. The command writes layers, and the flag is for reading public buckets. The command does not refuse the flag.

## Failure Recovery

The refusal for a missing label, the refusal for a Zarr v2 store and the refusal for a missing coordinate exit 2. Each comes before the first write.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `records no product label. Record one with firecube adopt` | 2 | The store records no label. | Run `firecube adopt`. Run the command again. |
| `holds Zarr v2 metadata` | 2 | The store holds Zarr v2 documents. The command writes Zarr v3 only. | Run `firecube zarr upgrade`. Run the command again. |
| `Coordinate '…' is not in the dataset` | 2 | The dataset has no coordinate of that name. The message names the option that sets the name. | If the dataset sits in a group, pass `--group`. Otherwise pass the right name with `--lat-name` or `--lon-name`. |
| `Cannot open root dataset` | 1 | The root group does not open as one dataset. A grouped layout can cause this. | Pass `--group`. |
| `No group found in store` | 1 | The group that `--group` names does not exist. | Pass the path of an existing group. |
| `active write claim(s) exist` | 1 | Another owner holds the exclusive maintenance claim. | Follow [Recover Runs And Claims](../chunk-manager/recover.md). |

If the command stops part way, run it again.

## Next Steps

- **Next task:** [Snapshot Metadata](../snapshots/take.md) records the metadata of the product after the build.
- **Concept:** [Multiresolution Layers](../../concepts/zarr-products/multiresolution-layers.md) explains what the layers are and what they cost.
- **Reference:** [Python API](../../reference/python-api.md) documents `Product.zarr.multires` for a script.
