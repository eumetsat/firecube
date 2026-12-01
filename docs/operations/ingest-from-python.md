# Ingest A Product From Python

Run a plugin into a product from a Python script, and read back the record of the run.

## When To Use This

Use this page when a script or a pipeline starts the ingestion. The call does what
`firecube ingest` does. It returns the result to your code. For the command line, see
[Run Ingestion](../quickstart/ingestion.md).

## Prerequisites

- Firecube installed.
- A plugin that writes Zarr, as a class or as a registered name. See
  [Append Datasets To Zarr](../guides/plugins/generic-zarr.md).
- Source data that exists on a local path, or on `s3://` or `stac://`.

## Steps

1. Open the product as a context manager. A new store records no label, so pass
    `require_label=False`. The plugin supplies its `PRODUCT_NAME` as the label.

    ```python
    import firecube

    with firecube.open_product(
        "file:///data/products/MY_PRODUCT.zarr", format="zarr", require_label=False
    ) as p:
        ...
    ```

    Use `p` inside the block only. After the block ends, `p.ingest`, `p.adopt`,
    `p.records` and every family raise `RuntimeError`. The properties `p.identity`
    and `p.label` stay readable.

2. Call `p.ingest` inside the block. Pass the plugin as a class or as a registered
    name. Do not pass an instance. Pass `write_mode` as `"direct"` or `"staged"`.

    ```python
    result = p.ingest(
        MyPlugin,
        sources="file:///data/incoming/2024-07",
        write_mode="direct",
    )
    ```

    The call raises `TypeError` when you omit `write_mode`. The library never picks
    a write mode for you.

    Do not set `run_id` in `options`. The engine assigns the id. The call raises
    `ValueError` and writes no run.

3. Read `result.run_id`. The id names the run record of the store. Read the record
    with `p.records.read_run`.

    ```python
    run = p.records.read_run(result.run_id)
    print(run.status, run.timestamps_skipped)
    ```

4. If the store already holds a run, choose what the next call does. A call that
    would write time steps of a finished run raises `ResumeConflictError`. Import it
    with `from firecube.errors import ResumeConflictError`. Add one of
    two keywords to the call:

    - `resume_existing=True` skips the time steps that the store holds. The record of
      the run counts them in `timestamps_skipped`.
    - `force_reingest=True` processes the time steps again and records the
      replacement.

    ```python
    result = p.ingest(
        MyPlugin,
        sources="file:///data/incoming/2024-07",
        write_mode="direct",
        resume_existing=True,
    )
    print(p.records.read_run(result.run_id).timestamps_skipped)
    ```

    The call above repeats the delivery of step 2. It prints the number of time steps
    that the first run wrote.

5. To ingest one window of a plan, preallocate the store and ask for the plan.
    Pass one range of the plan to `ingest`, with the name and the slot size of the
    plan. This works for a plugin that writes Zarr in parallel.

    ```python
    p.zarr.preallocate(MyDirectPlugin, write_mode="direct")
    plan = p.zarr.slots(MyDirectPlugin, write_mode="direct", slot_size=100)[0]
    start, end = next(iter(plan.ranges()))
    p.ingest(
        MyDirectPlugin,
        sources=(),
        write_mode="direct",
        slot_window=(start, end),
        slot_group=plan.name,
        slot_size=plan.slot_size,
    )
    ```

6. To archive the product, pass the archive once, as a `file://` URI. The suffix
    `.zip` or `.tgm` selects the format. A plain path raises `ValueError`. A host in the
    URI, as in `file://host/archive.zip`, also raises `ValueError`.

    ```python
    p.archive.create("file:///data/archives/MY_PRODUCT.zip")
    ```

    To restore the archive, call the function `firecube.restore_archive`. It takes the
    archive and the target.

    ```python
    firecube.restore_archive(
        "file:///data/archives/MY_PRODUCT.zip", "file:///data/restored/MY_PRODUCT.zarr"
    )
    ```

    Pass `format="zip"` or `format="tensogram"` when the suffix names no format. If the
    suffix is `.zip` or `.tgm`, a `format` that contradicts it raises `ValueError`. The
    function `firecube.restore_archive` applies the same rules.

    Creating a Tensogram archive emits a `DeprecationWarning`. Create zip archives.

    `p.archive.create` discards its warning lines unless you pass `warn=`. It has no
    `report=` keyword. `firecube.restore_archive` discards its progress lines and its
    warning lines unless you pass `report=` or `warn=`.

7. To use a product on S3, build the storage settings with
    [`StorageDriverConfig.from_options`](../reference/python-api.md#firecube.StorageDriverConfig.from_options).
    Pass the result as `driver=` to `open_product`. Give the endpoint, the keys and the
    region of the store.

    ```python
    from firecube import StorageDriverConfig

    driver = StorageDriverConfig.from_options(
        endpoint_url="https://s3.example.com",
        access_key="MY_ACCESS_KEY",
        secret_key="MY_SECRET_KEY",
        region="eu-west-1",
    )
    with firecube.open_product("s3://my-bucket/MY_PRODUCT.zarr", format="zarr", driver=driver) as p:
        ...
    ```

    The function `from_options` selects the `fsspec` driver by default. Pass
    `driver="obstore"` to it to select the other driver.

    A setting that you give in `driver=` is never overridden by the environment. With the
    `fsspec` driver, a setting that you leave out can still come from the `AWS_*`
    environment variables. Give every setting in `driver=`.

## Verify

List the runs of the product. The run of your call has the status `complete`.

```python
with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as p:
    for run in p.records.list_runs():
        print(run.run_id, run.status)
```

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `TypeError` that names `write_mode` | The call has no `write_mode`. | Pass `"direct"` or `"staged"`. |
| `TypeError` about the plugin | You passed an instance. | Pass the class or its registered name. |
| `ValueError` that names the plugin | No plugin has that registered name. | Install the plugin, or pass its class. |
| `FileNotFoundError` | A local source does not exist. | Fix the path in `sources`. |
| `ProductLabelMissingError` | The store records no label. | Pass `require_label=False` to `open_product`. |
| `ResumeConflictError` | The call would write time steps that a finished run wrote. | Add `resume_existing=True` or `force_reingest=True`. |
| `RuntimeError` on `p.ingest`, `p.records` or a family | The `with` block of `open_product` ended. | Open the product again, and call inside the block. |
| `ValueError` that names `run_id` | `options` holds `run_id`. | Remove `run_id` from `options`. |
| `ValueError` on an archive | The archive is a plain path, names a host, or has a suffix that names no format. Or `format=` contradicts the suffix. | Pass a `file://` URI without a host. End it in `.zip` or `.tgm`, or pass `format=` for another suffix. |

## Next Steps

- **[`Product.ingest`](../reference/python-api.md#firecube.Product.ingest)**: every
  keyword, every exception and the bounds that apply to a library caller
- **[`ProductRecords`](../reference/python-api.md#firecube.ProductRecords)**: the other
  records you can read
- **[Run Parallel Zarr Writes](parallel-zarr-writes.md)**: run the slot windows of a plan
  on several workers
- **[Firecube 101: NetCDF To Zarr](../showcase/netcdf-to-zarr.ipynb)** and
  **[Ingest From Python](../showcase/ingest-from-python.ipynb)**: run the calls in a
  notebook
