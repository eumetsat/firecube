# Recover A Missing Record With A Root Hash

Operators use this task when the root attributes of a Zarr product hold a resolved-index hash and the record file is gone. After it, the product holds its record again, with the same identity hash.

The task needs a backup of the file `.firecube/index/current.json`. If no backup exists, see [Rebuild A Record Without A Backup](rebuild-a-record-without-a-backup.md). The message of `firecube zarr index verify` suggests another path. Follow this page or the page without a backup.

## Before You Begin

- Stop every writer of the product. See [Before You Run A Maintenance Command](../../maintenance/index.md).
- Keep a backup copy of `.firecube/index/current.json`.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or in any directory built the same way. They recover `out/indexed.zarr`. The backup is `backup/current.json`. On S3, substitute your target URI and copy the file through your S3 client.

## Step 1: Read The Verdict

=== "CLI"

    ```bash
    firecube zarr index verify --target "file://${PWD}/out/indexed.zarr"
    ```

    ```text
    attrs drift — root attr has resolved-index identity hash but no on-disk record; `firecube zarr index rebuild --target file:///tmp/firecube-docs/out/indexed.zarr --plugin <plugin> --product-name indexed` refuses this state. Restore `.firecube/index/current.json`, or remove the root attrs `firecube_resolved_index_identity_hash` and `firecube_resolved_index` and run `firecube zarr index rebuild --target file:///tmp/firecube-docs/out/indexed.zarr --plugin <plugin> --product-name indexed` with the plugin that wrote the data.
    ```

    The command exits 1.

=== "Python"

    {{ python_example("ProductZarrIndex.verify", "verify-attrs-without-record") }}

## Step 2: Restore The Record

Copy the backup to `.firecube/index/current.json`. The command prints nothing.

```bash
cp backup/current.json out/indexed.zarr/.firecube/index/current.json
```

## Step 3: Verify The Record

=== "CLI"

    ```bash
    firecube zarr index verify --target "file://${PWD}/out/indexed.zarr"
    ```

    ```text
    VERIFIED resolved index e005a8267701c3fe
    ```

=== "Python"

    {{ python_example("ProductZarrIndex.verify", "verify") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `zarr root attrs have resolved-index identity hash but no control-plane record` (exit 1) | The command `firecube zarr index rebuild` refuses a store in this state. | Restore the record with step 2. |
| `resolved-index record is not valid JSON` (exit 1) | The backup is corrupt. | Use another backup. See [Recover A Corrupted Record](recover-a-corrupted-record.md). |
| No backup of the record exists. | Only the plugin can declare the index again. | See [Rebuild A Record Without A Backup](rebuild-a-record-without-a-backup.md). |

## What's Next

- **Next task:** [Show The Resolved Index](show.md) prints the restored record.
- **Task:** [Rebuild A Record Without A Backup](rebuild-a-record-without-a-backup.md) declares the index again from the plugin.
- **Concept:** [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md) explains the record and its mirror.
- **Reference:** [`ProductZarrIndex.verify`][firecube.ProductZarrIndex.verify] lists the verdicts of [`IndexVerification`][firecube.IndexVerification].
