# Multiresolution Layers

Operators who serve a product to viewers learn here what a multiresolution layer is, when it pays and what it costs. After this page, you can decide whether to add layers to a gridded Zarr product.

A viewer that draws an overview of a latitude and longitude grid reads far more cells than it shows. A layer gives that viewer a smaller copy to read.

## The Layer

A layer is a coarser copy of one dataset of the product. Each layer is a group below `multires/` in the same store. The layer for a resolution of 0.5 degrees sits at `multires/0.5deg`. If the dataset sits in a group, the layer sits at `<group>/multires/0.5deg`. A layer coarsens latitude and longitude only. It keeps every data variable and every time step.

The figure stacks the layers of a grid with 16 by 16 cells and a step of 0.25 degrees. Look at the cell counts: each layer holds fewer cells, and the time axis stays at 4 steps.

<figure markdown="span">
  ![A 16 by 16 grid and two coarser layers, 8 by 8 and 4 by 4. All keep 4 time steps.](../../assets/images/firecube-multires-pyramid-light.svg#only-light){ width="860" }
  ![A 16 by 16 grid and two coarser layers, 8 by 8 and 4 by 4. All keep 4 time steps.](../../assets/images/firecube-multires-pyramid-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Each layer coarsens latitude and longitude. The original arrays stay as they are.</figcaption>
</figure>

The example builds the layers 1.0 and 0.5 of that product. It opens the root and each layer with xarray and prints the shape of `temperature`:

```python
import xarray as xr

path = "out/mr.zarr"
for group in (None, "multires/0.5deg", "multires/1.0deg"):
    ds = xr.open_zarr(path, group=group)
    print(group or "(root)", dict(ds["temperature"].sizes))
```

```text
(root) {'time': 4, 'lat': 16, 'lon': 16}
multires/0.5deg {'time': 4, 'lat': 8, 'lon': 8}
multires/1.0deg {'time': 4, 'lat': 4, 'lon': 4}
```

## How Firecube Coarsens The Data

Firecube sorts the dataset by latitude and longitude. For each axis, the factor is the resolution divided by the mean grid step. Firecube rounds the factor and raises it to 1 if it is lower. It then takes the mean of each block of cells. The mean skips missing values in float data.

Firecube drops a block at the edge that is smaller than the factor. A resolution finer than the grid gives the factor 1. The layer then holds a copy at the grid size and gains nothing.

If you name no resolution, Firecube builds the layers 1.0 and 0.5. The coordinates default to `lat` and `lon`. Each coordinate must be 1-D and lie on its own dimension.

## The Cost Of A Layer

A layer holds the cells of the grid divided by the product of its two factors. The table gives the cost of the example. The factors come from the dry run of the command. The fractions are calculated, not measured on disk:

| Resolution | Factor of each axis | Cells of the grid |
|---|---|---|
| 1.0 | 4 | 1/16 |
| 0.5 | 2 | 1/4 |

Together the two layers add about 31 % of the cells of the grid. Each build also reads the whole dataset, because it coarsens the data as it stands and writes every layer again.

## When To Add Layers

- Add layers if readers draw an overview of the whole grid and the full grid is too slow to read.
- Skip layers if readers always need the full resolution. A layer then costs storage and nobody reads it.
- Skip layers for data that the mean cannot describe, such as class codes or flags.

A layer shows the data of its last build. After an ingest grows the dataset, build the layer again. A real run replaces each layer of the same name. A dataset that grows each day makes a rebuild part of every cycle.

!!! note "Limits"
    The command works on Zarr v3 only. It refuses a store that holds Zarr v2 documents. It reads the claim records once, when it starts, and refuses if another owner holds the exclusive maintenance claim. It takes no claim of its own and records no run.

After it writes, the command rebuilds each consolidated metadata image that exists. It creates none. [Zarr Metadata](zarr-metadata.md) explains the image.

## What's Next

- **Task:** [Build Multiresolution Layers](../../operations/zarr/multires.md) adds the layers to a product.
- **Task:** [Validate A Zarr Group](../../operations/zarr/validate.md) validates a group after the build.
- **Next concept:** [Zarr Metadata](zarr-metadata.md) explains the refresh after the build.
- **Next concept:** [Exclusive Maintenance](../maintenance-runs.md) explains the claim that the command reads.
