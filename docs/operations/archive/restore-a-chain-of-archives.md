# Restore A Chain Of Archives

Operators use this task to restore the newest state of a product from an incremental archive. After it, the target holds every object of the chain, written once from the newest archive that has it.

## Before You Begin

- Name the newest archive of the chain. Do not name the full archive.
- Keep every archive of the chain at the location that its marker records. The restore follows the markers down to the full archive.
- Choose a target that does not exist. To replace a store, see [Overwrite An Existing Archive Or Restore Target](overwrite-an-existing-archive-or-restore-target.md).
- Make sure that every archive of the chain records the same product label.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The newest archive is `archives/quickstart_plugin-since-1.0.0.zip`. Its predecessor is the copied release `releases/quickstart_plugin-1.0.0.zip`. [Create An Incremental Archive](create-an-incremental-archive.md) writes both. The target is `restored/quickstart_plugin-chain.zarr`.

## Step 1: Preview The Restore

Add `--dry-run` to test the whole chain. The preview refuses a broken chain, a missing predecessor and a target that holds a symlink. It leaves the filesystem unchanged.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/quickstart_plugin-since-1.0.0.zip" \
      --target "file://${PWD}/restored/quickstart_plugin-chain.zarr" \
      --dry-run
    ```

    ```text
    [dry-run] Would restore: /tmp/firecube-docs/archives/quickstart_plugin-since-1.0.0.zip -> file:///tmp/firecube-docs/restored/quickstart_plugin-chain.zarr
    ```

=== "Python"

    {{ python_example("restore_archive", "preview-restore-chain") }}

## Step 2: Restore The Chain

Run the command without `--dry-run`. Firecube tests the whole chain again before it writes. Then it deletes the keys that the chain lists as deleted and writes each key once.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/quickstart_plugin-since-1.0.0.zip" \
      --target "file://${PWD}/restored/quickstart_plugin-chain.zarr"
    ```

    ```text
    Zarr restored: /tmp/firecube-docs/restored/quickstart_plugin-chain.zarr
      Groups: default
      Variables: default/firecube_timestamp_state, default/humidity_pct, default/temperature_c
      Coordinates: default/latitude, default/longitude, default/timestamp
      Control-plane: restored
    ```

=== "Python"

    {{ python_example("restore_archive", "restore-chain") }}

## Step 3: Compare The Store With Its Source

Compare the restored store with the live product. The command prints nothing and exits 0 when it finds no difference.

```bash
firecube zarr compare \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/restored/quickstart_plugin-chain.zarr"
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Cannot restore the backup chain of …: it breaks at …: the archive file does not exist` (exit 1) | An earlier archive of the chain is missing. The preview refuses it too. | Put the file back at the path that the message names. |
| `Cannot restore the backup chain of …: it breaks at …: the file has digest … its incremental backup records` (exit 1) | An earlier archive changed after the incremental archive recorded it. | Put the original file back. If you have none, write a full archive of the product. |
| `Target Zarr already exists: …` (exit 1) | The target holds a store. | Choose a new target, or see [Overwrite An Existing Archive Or Restore Target](overwrite-an-existing-archive-or-restore-target.md). |
| The restore stops with an error before it ends | The target holds a partial restore. | See [Recover From An Interrupted Restore](recover-from-an-interrupted-restore.md). |

## What's Next

- **Next task:** [Read An Archive With Xarray](read-a-release-with-xarray.md) opens the restored data.
- **Task:** [Back Up A Product With Incremental Backups](incremental-backups.md) chains full and incremental archives from the first backup to the restore.
- **Concept:** [Archives](../../concepts/versioning/archives.md) explains the chain and the restore order.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `archive restore`.
