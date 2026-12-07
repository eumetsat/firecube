# Allow A Refused Metadata Change

Operators use this task when `firecube zarr metadata set` or `firecube zarr metadata apply` refuses an attribute. After it, the run changes an interpretation or unknown attribute, or you know that the attribute is never changed.

## Before You Begin

- Meet the prerequisites of [Change Zarr Metadata](change-metadata.md#before-you-begin).
- Find the class of the attribute. [Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md#choose-the-attributes-a-metadata-revision-changes) lists every name of each class.
- If the class is `interpretation`, make sure that the stored values match the new attribute. An interpretation attribute changes how a reader decodes the values.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. They set `valid_range` on the array `default/temperature_c`. On S3, substitute your target URI.

## Step 1: Preview The Refusal

Run the change with `--dry-run`. The command prints the plan and the class of the attribute. Then it exits 1 with the refusal.

=== "CLI"

    ```bash
    firecube zarr metadata set 'valid_range=[0, 400]' \
      --node default/temperature_c \
      --target "file://${PWD}/out/cube.zarr" \
      --dry-run
    ```

    ```text
    set default/temperature_c:valid_range
    class default/temperature_c:valid_range: interpretation, refused
    write default/temperature_c/zarr.json
    write zarr.json
    planned outcome: executed
    Error: Step firecube:ad-hoc-09865b04-159b-45bd-84b5-cb208d760522 changes attributes it may not change: default/temperature_c:valid_range (interpretation). Pass --allow interpretation to change them.
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.set", "refused") }}

## Step 2: Preview The Override

Add `--allow` with the class that the refusal names. The class line now reads `allowed`.

=== "CLI"

    ```bash
    firecube zarr metadata set 'valid_range=[0, 400]' \
      --node default/temperature_c \
      --allow interpretation \
      --target "file://${PWD}/out/cube.zarr" \
      --dry-run
    ```

    ```text
    set default/temperature_c:valid_range
    class default/temperature_c:valid_range: interpretation, allowed
    write default/temperature_c/zarr.json
    write zarr.json
    planned outcome: executed
    Warning: plugin quickstart_plugin produced this store. A rebuild from plugin code does not reproduce this ad-hoc change; firecube zarr metadata list marks it.
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.set", "allow-preview") }}

## Step 3: Run The Override

!!! warning "A writer outside Firecube ignores the maintenance claim"
    Stop every writer of the product before this step.

Run the command without `--dry-run`. Off a terminal, add `--yes-i-really-mean-it`.

=== "CLI"

    ```bash
    firecube zarr metadata set 'valid_range=[0, 400]' \
      --node default/temperature_c \
      --allow interpretation \
      --note "set the valid range" \
      --target "file://${PWD}/out/cube.zarr" \
      --yes-i-really-mean-it
    ```

    ```text
    set default/temperature_c:valid_range
    class default/temperature_c:valid_range: interpretation, allowed
    write default/temperature_c/zarr.json
    write zarr.json
    outcome: executed
    before snapshot d37b6abb4ffee4d7d1f834ebb3e8bb78a96478984639de1309570a468c0a4566
    wrote 2 of 2 planned documents
    step firecube:ad-hoc-0357e946-b8aa-45a7-8fa5-60f619973741 executed in run zarr-metadata-revision-95c04b3a-a98e-4230-87d3-b3f04567cf00
    Warning: plugin quickstart_plugin produced this store. A rebuild from plugin code does not reproduce this ad-hoc change; firecube zarr metadata list marks it.
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.set", "allow-run") }}

## Step 4: Verify The Change

List the recorded metadata revisions as JSON. The key `changed_keys` names the node and the attribute that the run changed.

=== "CLI"

    ```bash
    firecube zarr metadata list \
      --target "file://${PWD}/out/cube.zarr" \
      --format json
    ```

    ```text
    [
      {
        "ad_hoc": true,
        "changed_keys": [
          {
            "key": "valid_range",
            "node_path": "default/temperature_c"
          }
        ],
        "distribution": "firecube",
        "note": "set the valid range",
        "outcome": "executed",
        "rewritten_keys": [],
        "run_id": "zarr-metadata-revision-95c04b3a-a98e-4230-87d3-b3f04567cf00",
        "started_at": 1796380386.46069,
        "state": null,
        "status": "complete",
        "step_id": "firecube:ad-hoc-0357e946-b8aa-45a7-8fa5-60f619973741",
        "version": "ad-hoc"
      }
    ]
    ```

=== "Python"

    {{ python_example("ProductRecords.list_applied_metadata_revisions", "changed-keys") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `changes attributes it may not change: … (interpretation)` (exit 1) | The attribute changes how a reader decodes the values. | Pass `--allow interpretation`. |
| `changes attributes it may not change: … (unknown)` (exit 1) | The name is in no class. | Pass `--allow unknown`, or use a descriptive name. |
| `changes attributes it may not change: … (physical)` (exit 1) | Firecube reserves the name, or the name has the prefix `firecube_`. | Remove the attribute from the call. No option overrides this. |

The same refusals apply to `firecube zarr metadata apply`. The command takes the same `--allow` option.

## What's Next

- **Task:** [Change Zarr Metadata](change-metadata.md) changes a descriptive attribute without an override.
- **Task:** [Apply A Plugin Metadata Revision](apply-a-metadata-revision.md) applies a metadata revision that a plugin installs.
- **Task:** [Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md) lists the names of each class for a plugin author.

## Clean Up

Restore the snapshot on the line `before snapshot` of step 3 to undo the change. The command is in [Clean Up](change-metadata.md#clean-up) of Change Zarr Metadata.

