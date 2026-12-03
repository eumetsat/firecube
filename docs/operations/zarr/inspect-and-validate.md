# Inspect And Validate

This page is for operators who inspect a Zarr store. After it, you can compare two Zarr stores or validate one group of a Zarr product. Every command reads only.

## The Commands

The table lists the commands in the order that a reader meets them.

| Task | Command | Page |
|---|---|---|
| Show that two stores hold equivalent data | `firecube zarr compare` | [Compare Zarr Stores](compare.md) |
| Prove that a copy holds the same bits as its source | `firecube zarr compare --strict` | [Compare Two Zarr Stores Bit For Bit](compare-strict.md) |
| Validate one group of a product | `firecube zarr validate` | [Validate A Zarr Group](validate.md) |
| Compare two snapshots of the metadata | `firecube snapshot diff` | [Compare Two Snapshots](../snapshots/compare.md) |
| Compare a restored archive with its source | `firecube zarr compare` | [Compare A Store With Its Restored Archive](../archive/restore.md#compare-a-store-with-its-restored-archive) |

## Shared Behaviour

None of these commands writes to a store. `firecube zarr compare` and `firecube zarr validate` need no product label. `firecube snapshot diff` needs one. On a store with no label, it exits 2 and asks you to run `firecube adopt`. If a writer is active, the result describes a store that still changes. Stop the writers first when you need a stable result.

`firecube zarr compare` takes two store URIs as arguments. It has no `-t/--target` option. `firecube zarr validate` takes the product URI with `-t/--target`.

## Choose Between The Two Comparisons

The default comparison treats two NaN values as equal and ignores the runtime attributes of Firecube. Use it as a gate in a pipeline. The strict comparison compares bits. Use it after a migration, a rechunk, an export or a restore.

## Next Steps

- **Task:** [Compare Zarr Stores](compare.md) runs the default comparison.
- **Task:** [Compare Two Zarr Stores Bit For Bit](compare-strict.md) proves that two stores are identical.
- **Task:** [Validate A Zarr Group](validate.md) reads the shape, the chunks and the markers of a group.
- **Task:** [Zarr Products](index.md) helps you choose a command for a finished product.
