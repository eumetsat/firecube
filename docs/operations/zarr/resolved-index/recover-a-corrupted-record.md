# Recover A Corrupted Record

Operators use this task when the resolved-index record of a Zarr product is not valid JSON. After it, the product holds a sound record again, with the same identity hash.

The task needs a backup of the file `.firecube/index/current.json`. If no backup exists, see [Rebuild A Record Without A Backup](rebuild-a-record-without-a-backup.md).

## Before You Begin

- Stop every writer of the product. See [Before You Run A Maintenance Command](../../maintenance/index.md).
- Keep a backup copy of `.firecube/index/current.json`.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or in any directory built the same way. They recover `out/indexed.zarr`. The backup is `backup/current.json`. On S3, substitute your target URI and copy the file through your S3 client.

## Step 1: Read The Verdict

The commands `show`, `verify` and `rebuild` exit 1 on a corrupt record.

=== "CLI"

    ```bash
    firecube zarr index verify --target "file://${PWD}/out/indexed.zarr"
    ```

    ```text
    resolved-index record is not valid JSON: Expecting value: line 2 column 1 (char 19)
    ```

    The command exits 1.

=== "Python"

    {{ python_example("ProductZarrIndex.verify", "verify-unreadable-record") }}

## Step 2: Restore The Record

Copy the backup over the corrupt file. The command prints nothing.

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
| `Error: resolved-index record is not valid JSON` (exit 1, from `firecube zarr index rebuild`) | The command refuses a store with a corrupt record. | Restore the record with step 2. |
| `attrs drift — root attr diverges from on-disk record` (exit 1) | The backup holds another hash than the root attribute. | See [Recover From Attrs Drift](recover-from-attrs-drift.md). |
| No backup of the record exists. | Only the plugin can declare the index again. | See [Rebuild A Record Without A Backup](rebuild-a-record-without-a-backup.md). |

## What's Next

- **Next task:** [Show The Resolved Index](show.md) prints the restored record.
- **Task:** [Rebuild A Record Without A Backup](rebuild-a-record-without-a-backup.md) declares the index again from the plugin.
- **Concept:** [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md) explains the record and its mirror.
- **Reference:** [`ProductZarrIndex.verify`][firecube.ProductZarrIndex.verify] lists the verdicts of [`IndexVerification`][firecube.IndexVerification].
