# Apply A Plugin Metadata Revision

Operators use this task to apply a Zarr metadata revision that a plugin installs to a finished Zarr product. After it, the product records the metadata revision as applied.

## Before You Begin

- Meet the prerequisites of [Change Zarr Metadata](change-metadata.md#before-you-begin).
- Install the plugin that provides the metadata revision.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The metadata revision is `my_plugin:set-attr`. Use the metadata revision that your plugin installs. The output comes from an example run. On S3, substitute your target URI.

## Step 1: Find The Metadata Revision

List the installed Zarr metadata revisions. Each line shows the id, the distribution that provides it and its version. The command needs no product.

```bash
firecube zarr metadata revisions
```

```text
my_plugin:set-attr  my_plugin  0.1.0
```

## Step 2: Preview The Metadata Revision

Add `--dry-run` to see the plan. A dry run takes no claim and leaves the store unchanged. It exits 1 if a claim, an unfinished run or a damaged run exists.

Pass each option of the metadata revision with `--option KEY=VALUE`. A key that you give once is a string. A key that you give more than once is a list in the order given. Quote an id that holds `>`, because the shell reads it as a redirect.

=== "CLI"

    ```bash
    firecube zarr metadata apply my_plugin:set-attr \
      --option key=title \
      --option value="Daily temperature" \
      --target "file://${PWD}/out/cube.zarr" \
      --dry-run
    ```

    ```text
    set /:title
    class /:title: descriptive, allowed
    write zarr.json
    planned outcome: executed
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.apply", "preview") }}

Each `set` line names the node and the attribute. Each `class` line names the class and the verdict. Each `write` line names a document that the run rewrites. If a class line reads `refused`, see [Allow A Refused Metadata Change](allow-a-refused-metadata-change.md).

## Step 3: Apply The Metadata Revision

!!! warning "A writer outside Firecube ignores the maintenance claim"
    Stop every writer of the product before this step.

Run the command without `--dry-run`. On a terminal, the command asks for confirmation. Off a terminal, it exits 2 until you add `--yes-i-really-mean-it`.

=== "CLI"

    ```bash
    firecube zarr metadata apply my_plugin:set-attr \
      --option key=title \
      --option value="Daily temperature" \
      --target "file://${PWD}/out/cube.zarr" \
      --yes-i-really-mean-it
    ```

    ```text
    set /:title
    class /:title: descriptive, allowed
    write zarr.json
    outcome: executed
    before snapshot 11d2139f2b2fa3f4c21e6269d1011d04dd86b734f333ae92685f4d3cd0e48215
    wrote 1 of 1 planned documents
    step my_plugin:set-attr executed in run zarr-metadata-revision-37b6286e-0f79-49c4-9681-0938d3405fa0
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.apply", "run") }}

The run takes the snapshot on the line `before snapshot` and takes none after the change. It sets the root attribute `firecube_last_modifier`.

## Step 4: Verify The Result

List the recorded metadata revisions. The row names the id, the distribution and version, the outcome and the status.

=== "CLI"

    ```bash
    firecube zarr metadata list --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    2026-12-04T10:50:32+00:00  zarr-metadata-revision-37b6286e-0f79-49c4-9681-0938d3405fa0  my_plugin:set-attr  my_plugin 0.1.0  executed  complete
    ```

=== "Python"

    {{ python_example("ProductRecords.list_applied_metadata_revisions", "list-applied") }}

To compare the documents before and after the run, see Step 4 of [Change Zarr Metadata](change-metadata.md#step-4-compare-the-snapshots).

## Failure Recovery

The refusals for the product label, the confirmation and the claim are in [Failure Recovery](change-metadata.md#failure-recovery) of Change Zarr Metadata.

| Symptom | Meaning | Recovery |
|---|---|---|
| `no installed Zarr metadata revision has the id '…'` (exit 1) | No installed package provides that id. | Run `firecube zarr metadata revisions`. Install the plugin that provides the id. |
| `step '…' needs … applied first` (exit 1) | The metadata revision lists a `depends_on` metadata revision that the store has not applied. | Apply the required metadata revision first. |
| `step … already applied by run …` (exit 0) | The latest completed run used the same options. The command wrote nothing. | Give other options to apply again. |
| The list marks the row `undone` | A snapshot restore rewrote a key that the metadata revision set. | Run the same command again. It applies the metadata revision as a new run. |
| `stopped part way with other step options` (exit 1) | A run stopped, and the call gives other options. | Run the command with the options of the stopped run. Or abandon that run with the command in the message. |
| `ran as … in run …, and the installed step is …` | The id ran at another version of its distribution. | Ask the plugin author for a metadata revision with a new id. |
| `hold bytes that are neither the planned before nor after state` | A later writer changed the documents of an earlier run. | Stop that writer. Restore a snapshot that holds the documents as the earlier run left them. |
| `failed to plan: attribute '…' is not JSON` (exit 1) | The plan holds a value that JSON cannot carry. The run wrote no document. | Ask the plugin author for plain JSON values. |
| `Aborted!` (exit 130) | Ctrl-C stopped the run. The run is `failed` and holds no claim. | Run the command again. It prints `resuming the plan of run …` and applies the same plan. |
| `Cannot run zarr_metadata_revision for product …: active write claim(s) exist` (exit 1) | A run holds the claim, or a kill left it. | See [Recover An Interrupted Metadata Change](recover-an-interrupted-metadata-change.md). |

## What's Next

- **Task:** [Change Zarr Metadata](change-metadata.md) changes one attribute without a plugin.
- **Task:** [Allow A Refused Metadata Change](allow-a-refused-metadata-change.md) passes `--allow` for an interpretation or unknown attribute.
- **Task:** [Recover An Interrupted Metadata Change](recover-an-interrupted-metadata-change.md) frees a product after a kill.
- **Task:** [Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md) shows the side of the plugin author.
- **Concept:** [Zarr Metadata](../../concepts/zarr-products/zarr-metadata.md#attributes-after-a-metadata-change) explains what a later ingest does to a changed attribute.

## Clean Up

Restore the snapshot on the line `before snapshot` of step 3 to undo the change. The command is in [Clean Up](change-metadata.md#clean-up) of Change Zarr Metadata.

