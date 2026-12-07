# Change Zarr Metadata

Operators use this task to set or remove an attribute of a finished Zarr product. After it, the metadata documents hold the new value. The change writes metadata documents only and moves no chunk.

## Before You Begin

- Stop every writer of the product. The change takes the exclusive maintenance claim. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Make sure that the store records a product label and has a control plane. If it has none, see [Adopt A Foreign Store](adopt-a-foreign-store.md).
- If the attribute is not descriptive, read [Allow A Refused Metadata Change](allow-a-refused-metadata-change.md) first.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

## Step 1: Preview The Change

Add `--dry-run` to see the plan. A dry run takes no claim and leaves the store unchanged. It exits 1 if a claim, an unfinished run or a damaged run exists.

The command reads the text after the first `=` of `KEY=JSON` as JSON. A value that is not valid JSON is a string. Quote a value that holds a space or a bracket.

=== "CLI"

    ```bash
    firecube zarr metadata set title="Daily temperature" \
      --target "file://${PWD}/out/cube.zarr" \
      --dry-run
    ```

    ```text
    set /:title
    class /:title: descriptive, allowed
    write zarr.json
    planned outcome: executed
    Warning: plugin quickstart_plugin produced this store. A rebuild from plugin code does not reproduce this ad-hoc change; firecube zarr metadata list marks it.
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.set", "preview") }}

Each `set` line names the node and the attribute. Each `class` line names the class of the attribute and the verdict. Each `write` line names a document that the run rewrites. The last line begins with `planned outcome:`.

To change another node, add `--node <path>`. To remove an attribute, add `--remove <key>`.

## Step 2: Run The Change

!!! warning "A writer outside Firecube ignores the maintenance claim"
    Stop every writer of the product before this step.

Run the command without `--dry-run`. On a terminal, the command asks for confirmation. Off a terminal, it exits 2 until you add `--yes-i-really-mean-it`. The option `--note` keeps a note in the record.

=== "CLI"

    ```bash
    firecube zarr metadata set title="Daily temperature" \
      --target "file://${PWD}/out/cube.zarr" \
      --note "add the title" \
      --yes-i-really-mean-it
    ```

    ```text
    set /:title
    class /:title: descriptive, allowed
    write zarr.json
    outcome: executed
    before snapshot 3fed65a67396a2840fc0043426eba9c599bae5514fe947055b97b40a95ee8f3d
    wrote 1 of 1 planned documents
    step firecube:ad-hoc-a1bd3341-f63d-4393-9f91-c15c388d407e executed in run zarr-metadata-revision-f9090df7-ac4f-4ee7-89f4-b07125ffca80
    Warning: plugin quickstart_plugin produced this store. A rebuild from plugin code does not reproduce this ad-hoc change; firecube zarr metadata list marks it.
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.set", "run") }}

The run takes the snapshot on the line `before snapshot` and takes none after the change. It sets the root attribute `firecube_last_modifier`. Each call is a new ad-hoc metadata revision with a generated id.

## Step 3: Read The Record

List the recorded metadata revisions. The row of an ad-hoc change ends with `ad-hoc` and the note.

=== "CLI"

    ```bash
    firecube zarr metadata list --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    2026-12-04T10:32:54+00:00  zarr-metadata-revision-f9090df7-ac4f-4ee7-89f4-b07125ffca80  firecube:ad-hoc-a1bd3341-f63d-4393-9f91-c15c388d407e  firecube ad-hoc  executed  complete  ad-hoc  note="add the title"
    ```

=== "Python"

    {{ python_example("ProductRecords.list_applied_metadata_revisions", "list") }}

The columns are the time, the run, the metadata revision, the distribution and version, the outcome and the status. The list has one row for each recorded run. A failed or abandoned run appears with its status.

With `--format json`, each row adds the keys `ad_hoc`, `note` and `changed_keys`.

## Step 4: Compare The Snapshots

Take a snapshot of the changed store. The run took none after the change.

=== "CLI"

    ```bash
    firecube snapshot take --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    Snapshot:     9b81853c2256b83f8c4ee78f17460d3d1f7f1c943e39534799a044ddca0cd0f9
    Parent:       3fed65a67396a2840fc0043426eba9c599bae5514fe947055b97b40a95ee8f3d
    Manifest:     9a0e93d406cca5cf1837114b02888c9b9136e22c4e33b4ffac5f51762ca34349
    Taken:        2026-12-04T10:32:56+00:00
    Consistency:  observation
    Trigger:      cli
    Run:          -
    Inventory:    none
    ```

=== "Python"

    {{ python_example("ProductSnapshot.take", "take-after-a-change") }}

Compare the snapshot of step 2 with the new snapshot. Use the id on the line `before snapshot`.

=== "CLI"

    ```bash
    firecube snapshot diff 3fed65a67396a2840fc0043426eba9c599bae5514fe947055b97b40a95ee8f3d latest \
      --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    Before:  3fed65a67396a2840fc0043426eba9c599bae5514fe947055b97b40a95ee8f3d
    After:   9b81853c2256b83f8c4ee78f17460d3d1f7f1c943e39534799a044ddca0cd0f9
    ~ zarr.json
    Nodes:
      Node: (root)
        attribute added: firecube_last_modifier = {"at": "2026-12-04T10:32:54.992547+00:00", "distribution": "firecube", "operation": "zarr_metadata_revision", "run_id...
        attribute added: title = "Daily temperature"
    ```

=== "Python"

    {{ python_example("ProductSnapshot.diff", "diff-after-a-change") }}

The comparison lists your attribute and `firecube_last_modifier`. It lists no other change.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. The command wrote nothing. | Run `firecube adopt`. See [Adopt A Foreign Store](adopt-a-foreign-store.md). |
| `Confirmation required: zarr metadata set changes the store` (exit 2) | The command ran off a terminal without `--yes-i-really-mean-it`. | Preview with `--dry-run`. Then add the option. |
| `the store has no node at '…'` (exit 1) | `--node` names a node that does not exist. | Read the node paths in the output of `firecube snapshot show latest`. |
| `holds its own consolidated metadata` (exit 1) | A child group holds a consolidated image. | Remove that image. Keep the image of the root group only. |
| `changes attributes it may not change: … (interpretation)` (exit 1) | The attribute needs `--allow`. | See [Allow A Refused Metadata Change](allow-a-refused-metadata-change.md). |
| `Cannot run zarr_metadata_revision for product …: active write claim(s) exist` (exit 1) | A run holds the claim, or a kill left it. A dry run refuses alike. | See [Recover An Interrupted Metadata Change](recover-an-interrupted-metadata-change.md). |
| `Aborted!` (exit 130) | Ctrl-C stopped the run. The run is `failed` and holds no claim. | Run the command again. It is a new run. |

## What's Next

- **Next task:** [Allow A Refused Metadata Change](allow-a-refused-metadata-change.md) changes an interpretation or unknown attribute.
- **Next task:** [Refresh The Consolidated Metadata](consolidate-metadata.md) refreshes the image after an ingest grew an array.
- **Task:** [Apply A Plugin Metadata Revision](apply-a-metadata-revision.md) applies a metadata revision that a plugin installs.
- **Task:** [Recover An Interrupted Metadata Change](recover-an-interrupted-metadata-change.md) frees a product after a kill.
- **Concept:** [Zarr Metadata](../../concepts/zarr-products/zarr-metadata.md#attributes-after-a-metadata-change) explains what a later ingest does to a changed attribute.

## Clean Up

Restore the snapshot of step 2 to undo the change. The restore is a second maintenance run.

=== "CLI"

    ```bash
    firecube snapshot restore 3fed65a67396a2840fc0043426eba9c599bae5514fe947055b97b40a95ee8f3d \
      --target "file://${PWD}/out/cube.zarr" \
      --yes-i-really-mean-it
    ```

    ```text
    before snapshot 7d1af5fdf5282080e3622e2c003072eabef66ff5746060e26c1b1c53d317e4df
    will write zarr.json
    restored snapshot 3fed65a67396a2840fc0043426eba9c599bae5514fe947055b97b40a95ee8f3d: 1 documents changed in run snapshot-restore-5c469670-febb-491a-8c81-d46d4b237aa7
    ```

=== "Python"

    {{ python_example("ProductSnapshot.restore", "undo-a-change") }}

After the restore, `firecube zarr metadata list` marks the row `undone` and names the key `/:title`. See [Restore A Snapshot](../snapshots/restore.md).

