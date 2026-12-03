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

## Example: The Time Dimension Before And After An Append

The example runs the `e2e_zarr` test plugin twice on one target. The plugin is in `tests/fixtures/firecube_test_plugins`. Each source directory holds one NetCDF file with two time steps. Look at the length of the `timestamp` dimension after each run.

The first run creates the group:

```bash
firecube ingest e2e_zarr \
  --input-data file:///data/products/a \
  --target file:///data/products/p.zarr \
  --product-name e2e_zarr \
  --write-mode staged
```

The second run reads the other directory. The store already holds a run, so the command adds `--option resume_existing=true`. [Re-Running A Product](rerun.md) explains the option.

```bash
firecube ingest e2e_zarr \
  --input-data file:///data/products/b \
  --target file:///data/products/p.zarr \
  --product-name e2e_zarr \
  --write-mode staged \
  --option resume_existing=true
```

This script reads the group after each run:

```python
import xarray as xr

ds = xr.open_zarr("/data/products/p.zarr", group="default", consolidated=False)
print(dict(ds.sizes))
print(ds.timestamp.values.astype("datetime64[h]"))
```

The output after the first run, then after the second run:

```text
{'timestamp': 2, 'y': 2, 'x': 3}
['2024-01-01T00' '2024-01-01T12']
{'timestamp': 4, 'y': 2, 'x': 3}
['2024-01-01T00' '2024-01-01T12' '2024-01-02T00' '2024-01-02T12']
```

The second dataset begins where the first ended. The plugin did not compute an index.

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

- **Task:** [`GenericZarrIngestor` Guide](../../../guides/plugins/generic-zarr.md) shows how to implement the dataset hook.
- **Task:** [Quickstart](../../../quickstart/index.md) runs an installed NetCDF-to-Zarr plugin.
- **Next concept:** [DirectZarrIngestor (Region)](direct-region.md) compares explicit array placement with dataset appends.
- **Next concept:** [Parallelism](../../parallelism.md) compares write domains across output formats.
- **Reference:** [Firecube 101: NetCDF To Zarr](../../../showcase/netcdf-to-zarr.ipynb) shows the example plugin and its stored values.
