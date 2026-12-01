# Multiresolution Layers

Operators who serve a product to viewers read this page to learn what a multiresolution layer is, when it pays and what it costs. After it, you can decide whether to add layers to a gridded Zarr product.

## What A Layer Is

A layer is a coarser copy of one dataset of the product. Each layer is a group below `multires/` in the same store. A viewer can read a small layer instead of the full grid.

The layer for a resolution of 0.5 degrees sits at `multires/0.5deg`. If the dataset sits in a group, the layer sits at `<group>/multires/0.5deg`.

A layer coarsens latitude and longitude only. It holds every data variable and every time step of the dataset.

## When To Add Layers

Add layers if readers draw an overview of the whole grid and the full grid is too slow to read. A map viewer is the typical case. A layer has fewer cells than the grid, so an overview reads less data.

Do not add layers if readers always need the full resolution. A layer then costs storage and nobody reads it.

Do not add layers for data that the mean cannot describe, such as class codes or flags. The mean of two codes is not a code.

Think about growth before you add layers. An ingest never updates a layer. After the dataset grows, a layer shows the old data until you build it again. A dataset that grows each day makes a rebuild part of every cycle.

## How Firecube Coarsens The Data

Firecube sorts the dataset by latitude and longitude. It then coarsens the dataset by the mean of each block of cells. The block size comes from the resolution and the grid step.

For each axis, the factor is the resolution divided by the mean grid step. Firecube rounds the factor and raises it to 1 if it is lower. A resolution finer than the grid gives the factor 1. The layer then holds a copy at the grid size and gains nothing.

Firecube drops a block at the edge that is smaller than the factor. A grid of 6 cells and the factor 4 gives 1 cell. The mean skips missing values in float data.

## The Defaults

If you name no resolution, Firecube builds the layers 1.0 and 0.5. The coordinates default to `lat` and `lon`. Each coordinate must be 1-D and lie on its own dimension.

## What A Layer Costs

Each layer adds storage to the original data. A layer holds the cells of the grid divided by the product of its two factors. The ratio comes from the factors. It is not a measured size on disk.

Example: a grid step of 0.25 degrees and the layers 1.0 and 0.5 give the factors 4 and 2. The layers hold 1/16 and 1/4 of the cells. Together they add about 31 % of the cells of the grid. Calculated from the factors.

Each build also costs a read. The command coarsens the dataset as it stands and writes every layer again. Inferred from the build code: the build reads the whole dataset each time.

## What The Command Does Not Do

The command never changes the original arrays. It writes the layers and refreshes the consolidated metadata image. It builds a layer from the data that the dataset holds when the command runs.

After the dataset grows, run the command again. A real run replaces each layer of the same name.

The command works on Zarr v3 only. It refuses a store that holds Zarr v2 documents. It takes no claim of its own and records no run.

## What The Command Checks

The command checks once, when it starts, that no other owner holds the exclusive maintenance claim. A writer that already runs is not stopped by this check. See [Exclusive Maintenance](../maintenance-runs.md#commands-that-only-check).

The command refreshes the consolidated metadata of the store after it writes. It rebuilds each image that exists and creates none. See [Consolidated Metadata](consolidated-metadata.md).

## Next Steps

- **[Build Multiresolution Layers](../../operations/zarr/multires.md)** — add the layers to a product
- **[Consolidated Metadata](consolidated-metadata.md)** — learn what the refresh after the build does
- **[Validate A Zarr Group](../../operations/zarr/validate.md)** — validate a group after the build
