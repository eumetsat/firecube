# Create A Full Archive

Operators use this task to write a zip archive of a finished Zarr product. After it, one local file holds the whole product, and a restore can bring the product back.

## Before You Begin

- Choose an archive path that does not exist. A zip archive path ends in `.zip`. To replace a file, see [Overwrite An Existing Archive Or Restore Target](overwrite-an-existing-archive-or-restore-target.md).
- Stop every writer of the product. The command takes the claim `<label>:maintenance:archive_create`, and this claim does not stop a writer.
- Use credentials that can write to the product. The command records a run in the control plane of the product.
- To write a Tensogram archive, install the extra with `uv pip install 'firecube[tensogram]'`.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `out/quickstart_plugin_out.zarr`, and the archives go to `archives/`. On S3, substitute your target URI. The archive stays a local file.

## Step 1: Preview The Archive

Add `--dry-run` to see the path of the archive. The preview makes the refusals of the real command and leaves the filesystem unchanged.

=== "CLI"

    ```bash
    firecube archive create \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --archive "file://${PWD}/archives/quickstart_plugin.zip" \
      --dry-run
    ```

    ```text
    [dry-run] Would archive: file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr -> /tmp/firecube-docs/archives/quickstart_plugin.zip
      Compression: zstd
    ```

=== "Python"

    {{ python_example("ProductArchive.create", "preview-full") }}

## Step 2: Create The Archive

Run the command without `--dry-run`. Firecube takes a snapshot and writes an inventory of the product first. The archive holds exactly the objects of that inventory. A store without a control plane gets no snapshot and no run.

=== "CLI"

    ```bash
    firecube archive create \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --archive "file://${PWD}/archives/quickstart_plugin.zip"
    ```

    ```text
    Archive created: /tmp/firecube-docs/archives/quickstart_plugin.zip
      Snapshot: 4b684f39de6481c70b661a2173c455a30e839826a8cc170052b5117317c29704
      Size: 0.04 MB
    ```

=== "Python"

    {{ python_example("ProductArchive.create", "create-full") }}

### Write A Tensogram Archive

To write a Tensogram archive, pass `--archive-format tensogram` and a path that ends in `.tgm`. A Tensogram archive is always a full archive. The output lists its groups, variables and time range.

=== "CLI"

    ```bash
    firecube archive create \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --archive "file://${PWD}/archives/quickstart_plugin.tgm" \
      --archive-format tensogram
    ```

    ```text
    Archive created: /tmp/firecube-docs/archives/quickstart_plugin.tgm
      Snapshot: b916c8eef5e3c30f83229b6aea9fe395959655af05f702c38ef70ba9798cfd71
      Groups: default
      Variables: firecube_timestamp_state, humidity_pct, temperature_c
      Time range: 2024-07-01T00:00:00 → 2024-07-01T18:00:00 (4 steps)
      Size: 0.01 MB
    ```

=== "Python"

    {{ python_example("ProductArchive.create", "create-tensogram") }}

Only a Tensogram archive takes these options:

- `--group`, `--start-date` and `--end-date` select a part of the product.
- `--variables` names the variables to keep.
- `--compression` sets the codec. The default is `zstd`.

## Step 3: Validate The Archive

Validate the zip archive. The command tests the CRC of every entry and that the archive opens as Zarr.

```bash
firecube archive validate \
  --archive "file://${PWD}/archives/quickstart_plugin.zip"
```

```text
VALID: /tmp/firecube-docs/archives/quickstart_plugin.zip (no issues)
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Target file already exists: …` (exit 1) | A file exists at `--archive`. | Choose a new path, or see [Overwrite An Existing Archive Or Restore Target](overwrite-an-existing-archive-or-restore-target.md). |
| `Remote artifacts not yet supported` (exit 1) | `--archive` names a remote URI. | Name a local path. |
| `Cannot run archive_create for product …: active write claim(s) exist` (exit 1) | A claim of another owner, an unfinished run or a damaged run blocks the command. | Run the command that the message prints. After a kill, see [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md). |
| `archive create writes a record into the product's control plane and needs write access; anonymous storage access is not supported.` (exit 2) | The command has `--storage-anonymous`. | Remove the option. Use credentials that can write to the product. |
| `Zip archive does not support --group, --start-date, --end-date, or --variables` (exit 2) | The command has a Tensogram option and the zip format. | Drop the option, or add `--archive-format tensogram`. |
| `--archive names a .tgm file, but the archive format is zip` (exit 2) | The path ends in `.tgm` and the format is zip. | Name a `.zip` file, or add `--archive-format tensogram`. |
| `--archive names a .zip file, but the archive format is tensogram` (exit 2) | The path ends in `.zip` and the format is Tensogram. | Name a `.tgm` file. |
| `Archive written to <path>, but recording it in the control plane of <product> failed` | The file exists, and the run can stay `started`. | Fix the cause. Then follow [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md). |
| `requires the tensogram extras` | The environment lacks the extra. | Install `firecube[tensogram]`. |
| `Aborted!` (exit 130) | You pressed Ctrl-C. Firecube recorded the run as `failed` and released the claim. | Run the command again. |

## What's Next

- **Next task:** [Create An Incremental Archive](create-an-incremental-archive.md) writes only the changes since a release or an earlier archive.
- **Next task:** [Inspect An Archive](inspect.md) reads the metadata and the contents of the file.
- **Task:** [Restore An Archive](restore-an-archive.md) writes the archive back to a Zarr store.
- **Concept:** [Archives](../../concepts/versioning/archives.md) explains what a zip archive holds.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `archive create`.
