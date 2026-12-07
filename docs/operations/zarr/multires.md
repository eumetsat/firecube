# Build Multiresolution Layers

Operators use this task to add coarser copies of the data to a finished Zarr v3 product on a latitude and longitude grid. After it, a viewer can read a coarse layer instead of the full grid.

## Before You Begin

- Stop every writer of the product. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Make sure that the product records a label. See [Product Label](../../concepts/product-label.md).
- Make sure that the product holds Zarr v3 documents only. For a Zarr v2 store, see [Run The Zarr v2 To v3 Upgrade](upgrade/run.md).
- Name the latitude and longitude coordinates of the dataset. Each coordinate must be 1-D and lie on its own dimension.
- If the product is on S3, configure the credentials. See [Configure S3 Access](../s3-access.md).

The command writes each layer as a group below `multires/` of the product, and never changes the original arrays. See [Multiresolution Layers](../../concepts/zarr-products/multiresolution-layers.md).

The examples run in the directory of the learning path. The dataset is in the group `default` of `out/quickstart_plugin_out.zarr`. The coordinates are `latitude` and `longitude`. On S3, substitute your target URI.

## Step 1: Preview The Layers

The command takes these options:

- `-r` or `--resolutions` sets the resolution of a layer in degrees. Repeat it for more layers. The default builds the layers 1.0 and 0.5.
- `-g` or `--group` names the group that holds the dataset. The layers go to `<group>/multires/<resolution>deg`. The default is the root.
- `--lat-name` and `--lon-name` name the coordinates to coarsen. The defaults are `lat` and `lon`.

A dry run reads the product and reports the plan. The store stays unchanged. It applies the same refusals as the real run. The key `replaces_existing` is `true` when a layer of that name exists, and a real run replaces it.

=== "CLI"

    ```bash
    firecube zarr multires \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --group default \
      --lat-name latitude \
      --lon-name longitude \
      --resolutions 2 \
      --dry-run
    ```

    ```text
    {
      "dry_run": true,
      "product": "quickstart_plugin",
      "group": "default",
      "store_uri": "file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr",
      "layers": [
        "default/multires/2.0deg"
      ],
      "plan": [
        {
          "layer": "default/multires/2.0deg",
          "lat_factor": 2,
          "lon_factor": 2,
          "replaces_existing": false
        }
      ]
    }
    ```

=== "Python"

    {{ python_example("ProductZarr.multires", "preview") }}

## Step 2: Build The Layers

Run the command again without `--dry-run`. The command prints JSON log lines on `stderr`. The redirect hides them. The result goes to `stdout`.

=== "CLI"

    ```bash
    firecube zarr multires \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --group default \
      --lat-name latitude \
      --lon-name longitude \
      --resolutions 2 2>/dev/null
    ```

    ```text
    {
      "product": "quickstart_plugin",
      "group": "default",
      "store_uri": "file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr",
      "layers": [
        "default/multires/2.0deg"
      ]
    }
    ```

=== "Python"

    {{ python_example("ProductZarr.multires", "build") }}

If the command stops part way, run it again.

## Step 3: Open A Layer

Open the layer with xarray. The grid of the layer is 1 by 1:

```bash
python - <<"PY"
import xarray as xr

layer = xr.open_zarr("out/quickstart_plugin_out.zarr", group="default/multires/2.0deg", consolidated=False)
print(dict(layer.sizes))
PY
```

```text
{'timestamp': 4, 'latitude': 1, 'longitude': 1}
```

## Failure Recovery

Three refusals come before the first write: a missing label, a Zarr v2 store and a missing coordinate. Each exits 2.

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. | Run `firecube adopt`. Run the command again. |
| `holds Zarr v2 metadata` (exit 2) | The store holds Zarr v2 documents. The command writes Zarr v3 only. | Run `firecube zarr upgrade`. Run the command again. |
| `Coordinate '…' is not in the dataset` (exit 2) | The dataset has no coordinate of that name. The message names the option that sets the name. | Pass `--group` if the dataset sits in a group. Pass the right name with `--lat-name` or `--lon-name`. |
| `Cannot open root dataset` (exit 1) | The root group does not open as one dataset. | Pass `--group`. |
| `No group found in store` (exit 1) | The group that `--group` names does not exist. | Pass the path of an existing group. |
| `active write claim(s) exist` (exit 1) | Another owner holds the exclusive maintenance claim. | Follow [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md). |

## What's Next

- **Next task:** [Take A Snapshot](../snapshots/take.md) records the metadata of the product after the build.
- **Task:** [Validate A Zarr Group](validate.md) validates the group after the build.
- **Concept:** [Multiresolution Layers](../../concepts/zarr-products/multiresolution-layers.md) explains what the layers are and what they cost.

