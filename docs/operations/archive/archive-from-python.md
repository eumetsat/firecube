# Archive And Restore From Python

Use this page when a script archives a Firecube product and restores the archive. After it, you hold a `.zip` archive of the product and a restored copy that records its own run.

The commands `firecube archive create` and `firecube archive restore` do the same work. See [Archive Operations](index.md).

## Prerequisites

- Firecube installed.
- A Zarr product on a local path that records a product label. An ingestion writes the label.
- A directory for the archive that you can write to.

## Steps

1. Open the product. Pass the archive once, as a `file://` URI. The suffix `.zip` or `.tgm` selects the format.

    ```python
    import firecube

    with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as p:
        p.archive.create("file:///data/archives/MY_PRODUCT.zip")
    ```

    A plain path raises `ValueError`. A host in the URI, as in `file://host/archive.zip`, also raises `ValueError`.

2. Restore the archive. Call the function `firecube.restore_archive`. It takes the archive and the target.

    ```python
    firecube.restore_archive(
        "file:///data/archives/MY_PRODUCT.zip", "file:///data/restored/MY_PRODUCT.zarr"
    )
    ```

    The target opens under the label that the archive records. If the archive records no label, pass `product_name=`. The call raises `ConfigurationError` when neither names a label.

3. Pass `format="zip"` or `format="tensogram"` when the suffix names no format. If the suffix is `.zip` or `.tgm`, a `format` that contradicts it raises `ValueError`. Both calls apply this rule.

    Creating a Tensogram archive emits a `DeprecationWarning`. Create zip archives.

    `p.archive.create` discards its warning lines unless you pass `warn=`. It has no `report=` keyword. `firecube.restore_archive` discards its progress lines and its warning lines unless you pass `report=` or `warn=`.

To preview an archive before you write it, pass `dry_run=True` to either call. The call reads only and returns the plan.

## Verify

List the runs of the restored product. The restore appears as one run with the status `complete`.

```python
with firecube.open_product("file:///data/restored/MY_PRODUCT.zarr", format="zarr") as p:
    for run in p.records.list_runs():
        print(run.run_id, run.status)
```

Expected result: one line with a `run_id` that starts with `archive-restore-` and the status `complete`.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ValueError` on an archive | The archive is a plain path, names a host, or has a suffix that names no format. Or `format=` contradicts the suffix. | Pass a `file://` URI without a host. End it in `.zip` or `.tgm`, or pass `format=` for another suffix. |
| `ConfigurationError` that names `product_name` | The archive records no label, and the call has no `product_name=`. | Pass `product_name=` to `firecube.restore_archive`. |
| `FileNotFoundError` | The zip archive does not exist. | Fix the path of the archive. |

## Next Steps

- **[Restore Archives](restore.md)**: the rules of a restore from the command line.
- **[Create Archives](create.md)**: full and incremental archives from the command line.
- **[`ProductArchive`](../../reference/python-api.md#firecube.ProductArchive)** and **[`restore_archive`](../../reference/python-api.md#firecube.restore_archive)**: every keyword and every exception.
- **[Ingest A Product From Python](../ingest-from-python.md)**: write the product that you archive.
