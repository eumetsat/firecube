# GenericZarrIngestor (Append)

This page is for plugin authors who decide whether `GenericZarrIngestor` fits a product. After it, you understand the append write model and what it requires of each dataset.

`GenericZarrIngestor` uses a dataset-append write model. For each group and
batch, the plugin returns a complete `xarray.Dataset`. Firecube appends that
dataset along the plugin's declared append dimension and records the write.

Before each append, Firecube reads the current group length to find where the
next dataset begins. The group shape, metadata, and trailing chunk are shared
mutable state, so dataset construction and append mutations pass through one
serialized Zarr write section.

Choose this model when complete dataset batches are a natural representation
of the product. The source format is not part of the contract.

## How Sequential Appends Work

Firecube discovers the source items and forms a batch. The plugin reads the batch and returns an `xarray.Dataset` for a Zarr group. Firecube validates the append dimension and appends the dataset to that group. The next dataset continues after the data that Firecube already wrote.

<figure markdown="span">
  ![GenericZarrIngestor converts ordered source items into xarray datasets and appends each batch along the declared dimension of a Zarr group.](../../../assets/images/firecube-generic-zarr-append.svg){ width="820" }
  <figcaption markdown="span">Each returned dataset is appended along the declared dimension. The plugin shapes the dataset. Firecube performs the append.</figcaption>
</figure>

## Data Contract

Each returned dataset must meet three conditions:

- It contains the declared append dimension and is ordered on that dimension.
- Its values are unique and do not overlap another batch.
- Its variables, dimensions, coordinates and data types stay compatible with earlier batches.

Firecube writes the dataset it receives. It does not sort or align the plugin's
product data.

## Parallelism Model

Pipeline workers prepare batches concurrently, but `build_dataset` and the append to one group pass through one writer. Two appends then never read the same cursor or change the shared group state together.

<figure markdown="span">
  ![GenericZarrIngestor parallelism model showing concurrent batch preparation, serialized appends to one group, and separate runs for separate products.](../../../assets/images/firecube-generic-zarr-parallel-groups.svg){ width="820" }
  <figcaption markdown="span">Preparation can run concurrently. Appends to one group are serialized. Separate products are separate runs that can proceed together.</figcaption>
</figure>

[Parallelism](../../parallelism.md) names the safe write domain of each plugin class and the rule that admits a run.

## When To Use Direct Writes

[Zarr](index.md#choose-a-zarr-write-model) compares the write models and states when to leave the append model. [`DirectZarrIngestor`](direct-region.md) replaces the append cursor with absolute indexes that the plugin supplies.

## Next Steps

- **[`GenericZarrIngestor` Guide](../../../guides/plugins/generic-zarr.md)** —
  implement the dataset hook
- **[DirectZarrIngestor (Region)](direct-region.md)** — compare explicit array placement
  with dataset appends
- **[Quickstart](../../../quickstart/index.md)** — run an installed NetCDF-to-Zarr plugin
- **[Firecube 101: NetCDF To Zarr](../../../showcase/netcdf-to-zarr.ipynb)** — inspect
  the example plugin and read its stored values
- **[Parallelism](../../parallelism.md)** — compare write domains across output
  formats
