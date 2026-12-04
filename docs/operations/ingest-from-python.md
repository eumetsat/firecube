# Ingest From Python

Developers use this task to run a plugin into a product from a Python script. After it, the product holds the run, and you can read the run back.

## Before You Begin

- Install Firecube and the example plugin. See [Install The Example Plugin](../getting-started/learn/install-the-example-plugin.md).
- Make sure that the source data exists as a local path, as an `s3://` URI or as a `stac://` URI. For a `stac://` source, see [Ingest From A STAC Catalog](ingest-from-a-stac-catalog.md).
- Choose a target that does not exist. The first run records the `PRODUCT_NAME` of the plugin as the label of the product.
- Activate the virtual environment of the learning path.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The source data is `sample_data/`, and the product is `out/python_ingest.zarr`. On S3, substitute your target URI.

## Step 1: Run The Ingest

[`open_product`][firecube.open_product] opens the product as a context manager. [`Product.ingest`][firecube.Product.ingest] runs the plugin and does what `firecube ingest` does. Pass the plugin as a class or as a registered name. Pass `write_mode` as `"direct"` or `"staged"`. Pass `require_label=False` to open a new store.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/python_ingest.zarr" \
      --write-mode direct
    ```

    The summary begins with these lines:

    ```text
    {
      "plugin": "quickstart_plugin",
      "output_format": "zarr",
      "stored_at": "/tmp/firecube-docs/out/python_ingest.zarr",
      "files": null,
      "bytes": null,
      "duration_s": null,
      "schema_version": "v1",
    ```

=== "Python"

    {{ python_example("Product.ingest", "ingest") }}

The `run_id` names the run record of the product. Use the [`Product`][firecube.Product] handle inside the block only. After the block ends, every call on the handle raises `RuntimeError`. To plan a run without writing, see [Preview An Ingest Run](preview-an-ingest-run.md).

## Step 2: Repeat The Delivery With Resume

A call that would write the time steps of a finished run raises [`ResumeConflictError`][firecube.errors.ResumeConflictError]. Set `resume_existing` to continue. The engine skips the time steps that the product holds, and the command prints how many it skipped. To process the time steps again, set `force_reingest` instead.

=== "CLI"

    The command hides the log lines of `stderr` and prints the line of the summary that counts the skipped time steps:

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/python_ingest.zarr" \
      --write-mode direct \
      --option resume_existing=true 2>/dev/null | grep timestamps_skipped
    ```

    ```text
          "timestamps_skipped": 4,
    ```

=== "Python"

    {{ python_example("Product.ingest", "resume") }}

## Step 3: Verify The Runs

List the runs of the product. Each run has the status `complete`. The Python list starts with the oldest run.

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/python_ingest.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Skipped
    ---------------------------------------------------------------------------------------
    quickstart_plugin-host-a03a0150188043c18405dbc0f150238b complete   active   2     3      0      
    quickstart_plugin-host-faa8777e28184caba8bc8d90be38876a complete   active   2     3      4      
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-runs") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `TypeError` that names `write_mode` | The call has no `write_mode`. | Pass `"direct"` or `"staged"`. |
| `ValueError: write_mode must be 'staged' or 'direct'` | The call names another write mode. | Pass `"direct"` or `"staged"`. |
| `TypeError: Pass the plugin as its class or its registered name` | The call passes an instance. | Pass the class or its registered name. |
| `ValueError: Unknown plugin '...'` | No installed plugin has that name. | Install the plugin, or pass its class. |
| `Input data not found: ...` | A local source does not exist. | Fix the path in `sources`. |
| `ValueError: options must not hold keys that ingest sets itself` | `options` holds `run_id`. | Remove `run_id`. The engine assigns the id. |
| [`ProductLabelMissingError`][firecube.errors.ProductLabelMissingError] | The store records no label. | Open the store with `require_label=False`. |
| [`ResumeConflictError`][firecube.errors.ResumeConflictError] | The call would write time steps that a finished run wrote. | Set `resume_existing=True` or `force_reingest=True`. |
| `RuntimeError: the product at ... is closed` | The `with` block of [`open_product`][firecube.open_product] ended. | Open the product again. Call inside the block. |
| [`ManifestError`][firecube.errors.ManifestError] | The call runs on a thread other than the main thread. | Call [`Product.ingest`][firecube.Product.ingest] on the main thread. |

## What's Next

- **Next task:** [Run Parallel Zarr Writes](parallel-writes/run.md) passes one slot window of a plan to the ingest call.
- **Task:** [Create A Full Archive](archive/create-a-full-archive.md) archives the product from the CLI or from Python.
- **Task:** [Configure S3 Access](s3-access.md) opens an S3 product from Python.
- **Concept:** [Re-Running A Product](../concepts/output-formats/zarr/rerun.md) states what a re-run keeps, writes and refuses.
- **Reference:** [`Product.ingest`][firecube.Product.ingest] lists every keyword and every exception.
