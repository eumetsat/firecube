# Attributes After A Metadata Revision

Plugin authors read this page to learn what an ingest does to an attribute that a Zarr metadata revision changed. Operators who change one attribute of a finished product start at [Change Zarr Metadata](../../operations/zarr/change-metadata.md).

## No Record Of Ownership

Firecube records no ownership of an attribute that a Zarr metadata revision changed. An ingest does not compare the declared value with the metadata revision. The schema rules of the write path still apply, and the paths differ.

The write path of the ingest therefore decides what happens to a changed value.

## What Each Write Path Does

Four write paths handle a changed attribute. They differ in what they keep and what they replace.

### DirectZarr Without A Slot Range

An ingest without a slot range and `firecube zarr preallocate` write the declared group attributes of the plugin into the stored ones. A declared key replaces the stored value. A stored key that the plugin does not declare stays. Both leave a changed array attribute as it is.

### DirectZarr With A Slot Range

An ingest with `--slot-start` and `--slot-end` keeps the stored group attributes if every declared array exists and matches. It refuses a declared array attribute that differs from the stored one.

If the ingest creates a missing array, setup also writes the declared group attributes. A declared key replaces the stored value. A stored key that the plugin does not declare stays.

The refusal of the slot-window ingest has this text:

```text
Error: Schema drift for group_path='data/data' field="attrs['long_name']": existing='patched' spec='test data'. Use the same attrs when declaring the schema.
```

### GenericZarr Append

An append keeps the stored group attributes and logs the warning `Group attributes differ from stored; keeping first-write values`. An append adds no new key of the plugin to the stored attributes.

### GenericZarr First Write

A first write to an existing root group keeps the keys of the plugin and the stored keys. If both hold a key, the value of the plugin wins. A stored key that the plugin does not set stays.

## What This Means For A Changed Value

A value that you set with `zarr metadata set` is lost in two cases. A first write of a GenericZarr plugin to an existing root group replaces it with the value of the plugin. A DirectZarr ingest without a slot range does the same for group attributes.

The plugin keeps the value only if it declares the new value. The change belongs in the plugin, before the next ingest of either kind. The plugin author finds the steps in [Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md#know-what-an-ingest-does-to-changed-attributes).

## Next Steps

- **[Change Zarr Metadata](../../operations/zarr/change-metadata.md)** — change one attribute of a finished product
- **[Apply A Zarr Metadata Revision](../../operations/zarr/apply-a-metadata-revision.md)** — apply a metadata revision that a plugin installs
- **[Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md)** — declare the value in the plugin
- **[Choose The Groups Of A Store](../../guides/plugins/multi-group-writes.md)** — the root attributes that a plugin declares
