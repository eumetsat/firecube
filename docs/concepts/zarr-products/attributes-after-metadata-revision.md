# Attributes After A Metadata Revision

Plugin authors read this page to learn what an ingest does to an attribute that a Zarr metadata revision changed. Operators who change one attribute of a finished product start at [Change Zarr Metadata](../../operations/zarr/change-metadata.md).

A Zarr metadata revision changes an attribute in the metadata documents of a finished product. A later ingest also writes attributes. The two writers can disagree about one value.

## No Record Of Ownership

Firecube records no ownership of an attribute that a Zarr metadata revision changed. An ingest does not compare the declared value with the metadata revision. The schema rules of the write path still apply, and the paths differ.

The write path of the ingest therefore decides what happens to a changed value.

## Write Paths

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

### Example: An Append After `zarr metadata set`

This example uses the plugin `e2e_zarr`, a GenericZarr plugin. A first ingest wrote the group `default` with the attribute `title` set to `Daily temperature`. The dry run shows a change of `title` on that group:

```bash
firecube zarr metadata set title=patched \
  --node default \
  --target file:///data/products/at.zarr \
  --dry-run
```

```text
set default:title
class default:title: descriptive, allowed
write default/zarr.json
write zarr.json
planned outcome: executed
Warning: plugin e2e_zarr produced this store. A rebuild from plugin code does not reproduce this ad-hoc change; firecube zarr metadata list marks it.
```

The real run, with `--yes-i-really-mean-it`, writes the change. A second ingest then appends one more file whose dataset still declares `title` as `Daily temperature`:

```bash
firecube ingest e2e_zarr \
  --input-data file:///data/products/in_b \
  --target file:///data/products/at.zarr \
  --product-name e2e_zarr \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode staged \
  --option resume_existing=true
```

The ingest exits 0 and logs one WARNING JSON line among the progress lines on stderr. The example keeps the fields `name`, `level` and `message` of the WARNING line:

```json
{"name": "firecube.ingestor.e2e_zarr", "level": "WARNING", "message": "Group attributes differ from stored; keeping first-write values"}
```

The stored `title` of the group `default` is still `patched`. The append kept the stored value and did not replace it.

### GenericZarr First Write

A first write to an existing root group keeps the keys of the plugin and the stored keys. If both hold a key, the value of the plugin wins. A stored key that the plugin does not set stays.

## Effect On A Changed Value

A value that you set with `zarr metadata set` is lost in two cases. A first write of a GenericZarr plugin to an existing root group replaces it with the value of the plugin. A DirectZarr ingest without a slot range does the same for group attributes.

The plugin keeps the value only if it declares the new value. The change belongs in the plugin, before the next ingest of either kind. The plugin author finds the steps in [Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md#know-what-an-ingest-does-to-changed-attributes).

## Next Steps

- **Task:** [Change Zarr Metadata](../../operations/zarr/change-metadata.md) — change one attribute of a finished product
- **Task:** [Apply A Zarr Metadata Revision](../../operations/zarr/apply-a-metadata-revision.md) — apply a metadata revision that a plugin installs
- **Task:** [Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md) — declare the value in the plugin
- **Task:** [Choose The Groups Of A Store](../../guides/plugins/multi-group-writes.md) — the root attributes that a plugin declares
