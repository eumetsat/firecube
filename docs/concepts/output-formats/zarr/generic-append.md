# GenericZarrIngestor (Append)

Plugin authors who decide whether [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] fits a product learn here its append write model. After this page, you know what the model requires of each dataset.

[`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] uses a dataset-append write model. For each group and batch, the plugin returns a complete `xarray.Dataset`. Firecube appends that dataset along the declared append dimension and records the write.

Before each append, Firecube reads the current group length to find where the next dataset begins. The group shape, metadata and trailing chunk are shared mutable state. Dataset construction and append mutations therefore pass through one serialized Zarr write section.

Choose this model when complete dataset batches are a natural representation of the product. The source format is not part of the contract.

## How Sequential Appends Work

Firecube discovers the source items and forms a batch. The plugin reads the batch and returns an `xarray.Dataset` for a Zarr group. Firecube validates the append dimension and appends the dataset to that group. The next dataset continues after the data that Firecube already wrote.

<figure markdown="span">
  ![GenericZarrIngestor converts ordered source items into xarray datasets and appends each batch along the declared dimension of a Zarr group.](../../../assets/images/firecube-generic-zarr-append-light.svg#only-light){ width="820" }
  ![GenericZarrIngestor converts ordered source items into xarray datasets and appends each batch along the declared dimension of a Zarr group.](../../../assets/images/firecube-generic-zarr-append-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">Each returned dataset is appended along the declared dimension. The plugin shapes the dataset. Firecube performs the append.</figcaption>
</figure>

## The Time Dimension Before And After An Append

The example plugin is a [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor]. Two source directories each hold two of its four sample files. The first ingest reads the first directory and creates the group. The store then holds a run, so the second ingest of the second directory takes `--option resume_existing=true`. [Re-Running A Product](rerun.md) explains the option.

This script reads the group after each ingest:

```python
import pathlib

import xarray as xr

ds = xr.open_zarr(pathlib.Path.cwd() / "out" / "append.zarr", group="default", consolidated=False)
print(dict(ds.sizes))
print(ds.timestamp.values.astype("datetime64[h]"))
```

The output after the first ingest, then after the second ingest:

```text
{'timestamp': 2, 'latitude': 2, 'longitude': 3}
['2024-07-01T00' '2024-07-01T06']
{'timestamp': 4, 'latitude': 2, 'longitude': 3}
['2024-07-01T00' '2024-07-01T06' '2024-07-01T12' '2024-07-01T18']
```

The second dataset begins where the first ended. The plugin did not compute an index.

## Data Contract

Each returned dataset must meet three conditions:

- It contains the declared append dimension and is ordered on that dimension.
- Its values are unique and do not overlap another batch.
- Its variables, dimensions, coordinates and data types stay compatible with earlier batches.

Firecube writes the dataset it receives. It does not sort or align the product data of the plugin.

## Parallelism

Pipeline workers prepare batches at the same time. The call to [`build_dataset`][firecube.plugin_sdk.GenericZarrIngestor.build_dataset] and the append to one group pass through one writer. Two appends then never read the same cursor or change the shared group state together. Separate products are separate runs and can proceed together. [Write Domains](../../parallel-writes/write-domains.md) names the write domain of each plugin class.

## When To Use Direct Writes

[Zarr Overview](index.md#choose-a-zarr-write-model) compares the write models and states when to leave the append model. [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] replaces the append cursor with absolute indexes that the plugin supplies.

## What's Next

- **Task:** [Append Datasets To Zarr](../../../guides/plugins/generic-zarr.md) shows how to implement the dataset hook.
- **Task:** [Run An Ingest And Open The Cube](../../../getting-started/learn/run-an-ingest.md) runs the example plugin and opens its cube.
- **Next concept:** [DirectZarrIngestor (Region)](direct-region.md) compares explicit array placement with dataset appends.
- **Next concept:** [Write Domains](../../parallel-writes/write-domains.md) compares write domains across plugin classes.
- **Next concept:** [Re-Running A Product](rerun.md) explains a second run on one product.
