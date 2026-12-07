# Restore An Archive

Operators use this task to write one archive back to a Zarr store. After it, the target holds the data and the control plane of the archive, and it records the restore as a run.

## Before You Begin

- Hold the archive as a local file. A zip restore writes to a local target only.
- Choose a target that does not exist. To replace a store, see [Overwrite An Existing Archive Or Restore Target](overwrite-an-existing-archive-or-restore-target.md).
- Make sure that the archive records a product label. The restored product takes that label. For an archive without a label, add `--product-name <label>`.
- To restore a Tensogram archive, install the extra with `uv pip install 'firecube[tensogram]'`.
- For an incremental archive, see [Restore A Chain Of Archives](restore-a-chain-of-archives.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The archive is `archives/quickstart_plugin.zip`, and the target is `restored/quickstart_plugin.zarr`.

## Step 1: Preview The Restore

Add `--dry-run` to see the source and the target. The preview makes the refusals of the real command and leaves the filesystem unchanged. It does not read the data of the entries, so a damaged chunk entry passes the preview.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/quickstart_plugin.zip" \
      --target "file://${PWD}/restored/quickstart_plugin.zarr" \
      --dry-run
    ```

    ```text
    [dry-run] Would restore: /tmp/firecube-docs/archives/quickstart_plugin.zip -> file:///tmp/firecube-docs/restored/quickstart_plugin.zarr
    ```

=== "Python"

    {{ python_example("restore_archive", "preview-restore") }}

## Step 2: Restore The Archive

Run the command without `--dry-run`. The restore takes the exclusive maintenance claim of the target and records its run before it writes. The restored control plane keeps the runs, the snapshots and the release records of the archive. It leaves the claims out.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/quickstart_plugin.zip" \
      --target "file://${PWD}/restored/quickstart_plugin.zarr"
    ```

    ```text
    Zarr restored: /tmp/firecube-docs/restored/quickstart_plugin.zarr
      Groups: default
      Variables: default/firecube_timestamp_state, default/humidity_pct, default/temperature_c
      Coordinates: default/latitude, default/longitude, default/timestamp
      Control-plane: restored
    ```

=== "Python"

    {{ python_example("restore_archive", "restore") }}

### Restore A Tensogram Archive

Name the `.tgm` file. The command decodes each group and writes the arrays into the target. The target can be an S3 URI. A Tensogram restore brings back the runs but no snapshot and no release record.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/quickstart_plugin.tgm" \
      --target "file://${PWD}/restored/quickstart_plugin-tgm.zarr"
    ```

    ```text
    restored group: default
    Zarr restored: file:///tmp/firecube-docs/restored/quickstart_plugin-tgm.zarr
      Groups: default
      Variables: firecube_timestamp_state, humidity_pct, temperature_c
      Coordinates: latitude, longitude, timestamp
      Control-plane: restored
    ```

=== "Python"

    {{ python_example("restore_archive", "restore-tensogram") }}

## Step 3: List The Runs

List the runs of the restored product. The restore appears as a run with the status `complete`.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/restored/quickstart_plugin.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Skipped
    ---------------------------------------------------------------------------------------
    quickstart_plugin-host-af31cafc89d64fb6af308634d96aa2b8 complete   active   2     3      3      
    archive-restore-f8bd0777-f6bf-4f61-954c-3fafe4b06908 complete   active   3     3      0      
    quickstart_plugin-host-99e2fa88cd9e4402861b4d17045c26b2 complete   active   2     3      0      
    release-580766bb-feac-4e8b-9c51-4a55b3d6971f complete   active   2     2      0      
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-restore-run") }}

## Step 4: Compare The Store With Its Source

Compare the restored store with the product that the archive came from. A zip restore returns the store file for file, so the command prints nothing and exits 0.

```bash
firecube zarr compare \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/restored/quickstart_plugin.zarr"
```

The command does not compare the consolidated metadata. Add `--strict` to compare it. A Tensogram restore re-encodes the arrays, so `zarr compare` reports differences for it.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Target Zarr already exists: …` (exit 1) | The target holds a store. | Choose a new target, or see [Overwrite An Existing Archive Or Restore Target](overwrite-an-existing-archive-or-restore-target.md). |
| `Archive not found: …` (exit 1) | The archive path is wrong. | Correct `--archive`. |
| `Restoring a .zip archive to a remote target is not yet supported` (exit 1) | A zip restore writes locally only. | Restore to a local target, then copy it to S3. |
| `The archive … records no product label. Name the restored product with --product-name <label>.` (exit 2) | The archive records no label. | Add `--product-name <label>`. |
| `Product label '…' is refused: the archive … records the label '…'.` (exit 2) | `--product-name` differs from the recorded label. | Omit `--product-name`, or pass the recorded label. |
| `Cannot run archive_restore for product …: active write claim(s) exist` (exit 1) | A claim of another owner, an unfinished run or a damaged run blocks the target. | Run the command that the message prints. |
| `Corrupt entry … in archive` (exit 1) | The archive holds a damaged chunk entry. The preview did not find it. | Create the archive again from the source product. Then see [Recover From An Interrupted Restore](recover-from-an-interrupted-restore.md). |
| `Cannot restore the backup chain of …` (exit 1) | The archive is incremental, and its chain is broken. | See [Restore A Chain Of Archives](restore-a-chain-of-archives.md). |
| `Aborted!` (exit 130) or a kill | The restore stopped. | See [Recover From An Interrupted Restore](recover-from-an-interrupted-restore.md). |

## What's Next

- **Next task:** [Restore A Chain Of Archives](restore-a-chain-of-archives.md) restores the newest state of an incremental chain.
- **Next task:** [Read An Archive With Xarray](read-a-release-with-xarray.md) opens the restored data.
- **Task:** [Inspect An Archive](inspect.md) validates an archive before you restore it.
- **Concept:** [Archives](../../concepts/versioning/archives.md) explains what a restore brings back.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `archive restore`.
