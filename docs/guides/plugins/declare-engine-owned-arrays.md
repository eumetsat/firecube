# Declare Engine-Owned Arrays

This guide is for a plugin author who has a working `DirectZarrIngestor` plugin. The plugin needs a per-slot scalar in the store, such as a platform position. After the guide, the plugin declares an engine-owned array and supplies its values from `inspect_item`.

## Prerequisites

Build the plugin of [Declare The Schema And Index](direct-zarr.md) first. This page extends that plugin and uses its `read_product_item` function.

## Declare The Array

An engine-owned array holds one value for each slot, known from the item header. Workers never write it. The command `firecube zarr preallocate` writes it once.

Set `engine_owned=True` on a rank-1, time-indexed array. Do not set it on the time coordinate. The group needs a known time extent.

```python
ZarrArraySpec(
    name="platform_lon",
    shape=(n_times,),
    dtype=np.float64,
    fill_value=float("nan"),
    dimension_names=("timestamp",),
    engine_owned=True,
)
```

Firecube raises `ValueError` when you combine `engine_owned=True` with `time_indexed=False` or with a shape that is not rank 1.

## Return The Scalar From `inspect_item`

Return the scalar of each engine-owned array in `ItemInfo.values` for every item. Each key must name an engine-owned array. The item must supply a key for every engine-owned array of its group. Items that map to the same slot must agree.

```python
def read_platform_longitude(path: Path) -> float:
    with xr.open_dataset(path) as product:
        return float(product.attrs["platform_lon"])


def inspect_item(self, item: object, ctx: PluginContext) -> ItemInfo | None:
    path = ctx.materialize(item)
    timestamp, _ = read_product_item(path)
    return ItemInfo(
        coordinate=timestamp,
        values={"platform_lon": read_platform_longitude(path)},
    )
```

Leave `build_write_intents` as it is. It writes only the arrays that workers write.

## Know What Preallocate Refuses

For an integer array, `firecube zarr preallocate` refuses these values:

- NaN
- infinity
- a fraction
- a number that is out of range

It refuses the value before it creates or writes any array. The message names the array, the item, the value and the reason. Firecube casts a finite float to the dtype of the array.

The [`ItemInfo`](../../reference/index-specification.md#firecube.plugin_sdk.ItemInfo) entry lists all casting rules and refusals.

## Run Preallocate Before Ingest

Run `firecube zarr preallocate` with `--input-data` before the first ingest. Run it once for the whole product, without slot flags. Rerun it after an interruption or when new source slots arrive.

Do not change the ownership of an array in an existing product.

Firecube refuses an ingest into a target where preallocate did not fill the array. Workers do not compare `ItemInfo.values` during ingest. To check an incoming value, emit a slot write intent for the array. Firecube compares that value with the stored value. A mismatch fails the batch with `SchemaDriftError`.

## Common Mistakes

| Mistake | Fix |
|---|---|
| Writing a per-slot scalar from every worker into a shared chunk | Declare the array with `engine_owned=True`. |
| Setting `engine_owned=True` on the time coordinate | Remove it. Firecube already materializes the coordinate. |
| Omitting a key of `ItemInfo.values` for an engine-owned array | Return a key for every engine-owned array of the group. |
| Ingesting before preallocate | Run `firecube zarr preallocate` with `--input-data` first. |

## Next Steps

- **[Run Parallel Zarr Writes](../../operations/parallel-writes/preallocate.md)**: the operator steps for preallocate
- **[`ZarrArraySpec`](../../reference/templates.md#firecube.plugin_sdk.ZarrArraySpec)**: the full field reference
- **[Declare The Schema And Index](direct-zarr.md)**: the plugin that this page extends
