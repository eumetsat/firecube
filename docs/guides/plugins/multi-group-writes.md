# Choose The Groups Of A Store

## Goal

Choose which groups a Zarr store holds. Write each batch to more than one
group, for example the measurements under `data` and their flags under
`flags`. Or write the cube at the store root.

## Split One Dataset Into Groups

Add `get_batch_groups` to your generated plugin class and replace the
generated `build_dataset` with the one below. Firecube calls
`get_batch_groups` once per batch, then calls `build_dataset` once for each
name it returned, passing the same batch every time. The last three lines keep
only the variables that belong to the group being built:

```python
def get_batch_groups(self, items, ctx):
    return ["data", "flags"]  # sorted, always the same: these become the group paths


def build_dataset(self, group, items, ctx):
    datasets = [read_dataset(ctx.materialize(item)) for item in items]
    dataset = xr.concat(datasets, dim=TIME_DIM, data_vars="minimal", coords="minimal")
    dataset = dataset.sortby(TIME_DIM)
    if group == "flags":
        return dataset[["flag"]]
    return dataset[["value"]]
```

`read_dataset` and `TIME_DIM` are the ones you already set in
[Append Datasets To Zarr](generic-zarr.md).

## Groups From Separate Files

When each group has its own files, for example `data_20240101.nc` and
`flags_20240101.nc` in the same directory, use this `build_dataset` instead.
The first line keeps the files whose name contains the group name, so for
`group="flags"` only the `flags_*.nc` files of the batch are read. A batch is
cut by count, not by product, so it can hold no file for a group at all; then
the list is empty and returning `None` skips that group for this batch:

```python
def build_dataset(self, group, items, ctx):
    group_items = [item for item in items if group in str(item)]
    if not group_items:
        return None  # this batch has no file for this group
    datasets = [read_dataset(ctx.materialize(item)) for item in group_items]
    dataset = xr.concat(datasets, dim=TIME_DIM, data_vars="minimal", coords="minimal")
    return dataset.sortby(TIME_DIM)
```

`DirectZarrIngestor` works differently: it declares its groups in
`zarr_schema` and names the group on each write. See
[Declare The Schema And Index](direct-zarr.md).

## Write The Cube At The Store Root

To write the arrays at the root of the store, use the group `"/"`. The names `"/"` and `""` both name the root group. Declare no other group beside it.

`DirectZarrIngestor` refuses a schema that declares the root group beside a named group. The metadata authority of the root group covers every node of the store.

With `GenericZarrIngestor`, return only `["/"]` from `get_batch_groups`. Firecube then calls `build_dataset` with `group="/"`. Return the whole dataset from that call:

```python
def get_batch_groups(self, items, ctx):
    return ["/"]
```

With `DirectZarrIngestor`, declare one group and use `"/"` as its key in `IndexSpec.groups` and as the `group=` of every write:

```python
def zarr_schema(self, ctx: PluginContext) -> list[ZarrGroupSpec]:
    n_times = self.resolved_index(ctx).size("/")
    return [
        ZarrGroupSpec(
            group="/",
            coord_names=frozenset({"timestamp"}),
            attrs={"title": "My product"},
            arrays=[...],
        )
    ]
```

The root group can carry attributes. Firecube refuses six reserved names, because the root document also holds the index mirror and the maintenance stamp. The [Reserved root attributes](../../reference/control-plane-spec.md#reserved-root-attributes) section lists them.

A DirectZarr ingest can replace the root attributes that an operator changed. The explanation [Attributes After A Metadata Revision](../../concepts/zarr-products/attributes-after-metadata-revision.md) states what each write path does. To keep a changed value, declare it in `ZarrGroupSpec.attrs`.

To verify the layout, open the root and leave out the `group=` argument:

```python
print(xr.open_zarr("/tmp/my_plugin_out.zarr", consolidated=False))
```

## Verify

Run your plugin on a small input, then open one group and confirm it holds
only its own variables. Swap the group name to check the next one:

```python
import xarray as xr

print(xr.open_zarr("/tmp/my_plugin_out.zarr", group="flags", consolidated=False))
```

## Common Mistakes

| Mistake | Fix |
|---|---|
| Every group ends up with every variable | `build_dataset` returned the whole dataset. Return only the group's variables, as in the last three lines above. |
| Groups differ between runs | `get_batch_groups` must return the same sorted list every time. |

## Next Steps

- **[Append Datasets To Zarr](generic-zarr.md)** — the generated plugin these methods go into
- **[Declare The Schema And Index](direct-zarr.md)** — groups on `DirectZarrIngestor`
