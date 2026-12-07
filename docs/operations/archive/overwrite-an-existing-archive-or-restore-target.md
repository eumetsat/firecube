# Overwrite An Existing Archive Or Restore Target

Operators use this task to replace an archive file or a restored store with a fresh one. After it, the path holds the new content, and the old content is gone.

## Before You Begin

- Make sure that nothing needs the old content. The overwrite of a store deletes its data and its run history.
- Stop every writer of the store that you replace. A restore takes the exclusive maintenance claim of the target.
- Use `--yes-i-really-mean-it` with `--overwrite` off a terminal. A dry run needs it too, and the preview exits 2 without it.

!!! warning "A later archive can name the old archive as its predecessor"
    Do not overwrite an archive that an incremental archive names as its predecessor. A restore of the chain refuses the new bytes.

An incremental archive never overwrites a file. Choose a new path for it. See [Create An Incremental Archive](create-an-incremental-archive.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The archive `archives/quickstart_plugin.zip` and the store `restored/quickstart_plugin.zarr` exist. [Create A Full Archive](create-a-full-archive.md) and [Restore An Archive](restore-an-archive.md) write them.

## Step 1: Preview The New Archive

Add `--overwrite` and `--dry-run`. The preview leaves the filesystem unchanged.

=== "CLI"

    ```bash
    firecube archive create \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --archive "file://${PWD}/archives/quickstart_plugin.zip" \
      --overwrite \
      --dry-run \
      --yes-i-really-mean-it
    ```

    ```text
    [dry-run] Would archive: file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr -> /tmp/firecube-docs/archives/quickstart_plugin.zip
      Compression: zstd
    ```

=== "Python"

    {{ python_example("ProductArchive.create", "preview-overwrite-archive") }}

## Step 2: Replace The Archive

Run the command without `--dry-run`. Firecube builds the new file under a temporary name, tests it and then publishes it.

=== "CLI"

    ```bash
    firecube archive create \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --archive "file://${PWD}/archives/quickstart_plugin.zip" \
      --overwrite \
      --yes-i-really-mean-it
    ```

    ```text
    Archive created: /tmp/firecube-docs/archives/quickstart_plugin.zip
      Snapshot: 2d2be2dd63caf2e9c43de264a7d7a5766d1ea85fb408f3e5e343ae199af2d214
      Size: 0.10 MB
    ```

=== "Python"

    {{ python_example("ProductArchive.create", "overwrite-archive") }}

## Step 3: Validate The New Archive

```bash
firecube archive validate \
  --archive "file://${PWD}/archives/quickstart_plugin.zip"
```

```text
VALID: /tmp/firecube-docs/archives/quickstart_plugin.zip (no issues)
```

## Step 4: Preview The New Restore

Add `--overwrite` and `--dry-run`. The output names the overwrite. The preview deletes nothing.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/quickstart_plugin.zip" \
      --target "file://${PWD}/restored/quickstart_plugin.zarr" \
      --overwrite \
      --dry-run \
      --yes-i-really-mean-it
    ```

    ```text
    [dry-run] Would restore: /tmp/firecube-docs/archives/quickstart_plugin.zip -> file:///tmp/firecube-docs/restored/quickstart_plugin.zarr
      Overwrite: yes
    ```

=== "Python"

    {{ python_example("restore_archive", "preview-overwrite-target") }}

## Step 5: Replace The Target

Run the command without `--dry-run`. Firecube deletes the old data, the old ledger and the old runs. It keeps the claims, `schema.json`, `product.json` and the records of the new restore.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/quickstart_plugin.zip" \
      --target "file://${PWD}/restored/quickstart_plugin.zarr" \
      --overwrite \
      --yes-i-really-mean-it
    ```

    ```text
    Zarr restored: /tmp/firecube-docs/restored/quickstart_plugin.zarr
      Groups: default
      Variables: default/firecube_timestamp_state, default/humidity_pct, default/temperature_c
      Coordinates: default/latitude, default/longitude, default/timestamp
      Control-plane: restored
    ```

=== "Python"

    {{ python_example("restore_archive", "overwrite-target") }}

## Step 6: List The Runs

List the runs of the replaced store. The previous restore run is gone, and the new restore run has the status `complete`.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/restored/quickstart_plugin.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Skipped
    ---------------------------------------------------------------------------------------
    archive-create-27ec0321-4805-4015-a26b-6e7b64ed9121 complete   active   2     2      0      
    archive-restore-1b74f715-18ef-40db-a3e3-05596a50f9a0 complete   active   3     3      0      
    quickstart_plugin-host-af31cafc89d64fb6af308634d96aa2b8 complete   active   2     3      3      
    archive-create-713cc49c-e2d9-440c-99fe-fa85249140c1 complete   active   2     2      0      
    quickstart_plugin-host-99e2fa88cd9e4402861b4d17045c26b2 complete   active   2     3      0      
    release-580766bb-feac-4e8b-9c51-4a55b3d6971f complete   active   2     2      0      
    archive-create-1f594874-ee71-47be-8930-a90ebebb9a25 complete   active   2     2      0      
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-replaced-run") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `OverwriteWithoutConfirmation: --overwrite requires --yes-i-really-mean-it in non-TTY` (exit 2) | The command runs off a terminal without the flag. | Add `--yes-i-really-mean-it`. |
| `Target file already exists: …` (exit 1) | The command has no `--overwrite`, or it is an incremental archive. | Add `--overwrite` for a full archive. Choose a new path for an incremental archive. |
| `Target Zarr already exists: …` (exit 1) | The restore has no `--overwrite`. | Add `--overwrite` and `--yes-i-really-mean-it`. |
| `Restore target … holds a symlink at …` | The target or a kept path is a symlink. Firecube deleted nothing. | Replace the symlink with a directory, or choose another target. |
| The restore stops before it ends | The target holds a partial restore. | See [Recover From An Interrupted Restore](recover-from-an-interrupted-restore.md). |

## What's Next

- **Next task:** [Recover From An Interrupted Restore](recover-from-an-interrupted-restore.md) frees a target that a killed restore left.
- **Task:** [Inspect An Archive](inspect.md) validates the new file.
- **Concept:** [Exclusive Maintenance](../../concepts/maintenance-runs.md) explains the claim of a restore.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `archive create` and `archive restore`.
