# Create An Incremental Archive

Operators use this task to write a zip archive that holds only the changes since an earlier state. After it, the archive names its predecessor, and a restore can follow the chain.

## Before You Begin

- Hold an earlier state to chain from. This is a copied release in a local zip file, or the snapshot id that an earlier zip archive printed. See [Create A Copied Release](../releases/create-a-copied-release.md) and [Create A Full Archive](create-a-full-archive.md).
- Keep the zip file of the predecessor in place. A restore needs every archive of the chain.
- Choose an archive path that does not exist. An incremental archive never overwrites a file.
- Stop every writer of the product. The command takes the claim `<label>:maintenance:archive_create`, and this claim does not stop a writer.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `out/quickstart_plugin_out.zarr`. Release `1.0.0` is a copied release at `releases/quickstart_plugin-1.0.0.zip`, and the product changed after it. On S3, substitute your target URI.

## Step 1: Preview The Archive

Add `--dry-run` to name the predecessor. The preview makes the refusals of the real command, except the refusal for a deleted key, and leaves the filesystem unchanged.

=== "CLI"

    ```bash
    firecube archive create \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --archive "file://${PWD}/archives/quickstart_plugin-since-1.0.0.zip" \
      --since 1.0.0 \
      --dry-run
    ```

    ```text
    [dry-run] Would archive: file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr -> /tmp/firecube-docs/archives/quickstart_plugin-since-1.0.0.zip
      Since: 1.0.0 (predecessor file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip)
      Compression: zstd
    ```

=== "Python"

    {{ python_example("ProductArchive.create", "preview-since") }}

The `--since` value is a release version or a snapshot id. Firecube tries the release versions first.

## Step 2: Create The Archive

Run the command without `--dry-run`. The archive holds the objects that are new or changed since the base. It also holds every Zarr metadata document.

=== "CLI"

    ```bash
    firecube archive create \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --archive "file://${PWD}/archives/quickstart_plugin-since-1.0.0.zip" \
      --since 1.0.0
    ```

    ```text
    Archive created: /tmp/firecube-docs/archives/quickstart_plugin-since-1.0.0.zip
      Since: 1.0.0 (predecessor file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip)
      Snapshot: ef97b7e81777a81ef4df8061862fea19491b759ab2cb496551537ef28ad9323f
      Size: 0.06 MB
    ```

=== "Python"

    {{ python_example("ProductArchive.create", "create-since") }}

## Step 3: Read The Marker

Read the archive. The output begins with these lines. The line `Mode` reads `incremental`, and the line `Previous backup URI` names the predecessor.

```bash
firecube archive info \
  --archive "file://${PWD}/archives/quickstart_plugin-since-1.0.0.zip"
```

```text
Path:           /tmp/firecube-docs/archives/quickstart_plugin-since-1.0.0.zip
Format:         zip
Size:           0.06 MB
Entries:        43
Mode:           incremental
Version:        archive-create-713cc49c-e2d9-440c-99fe-fa85249140c1
Previous release: 1.0.0
Previous backup URI: file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
Deleted keys:   0
```

## Failure Recovery

Each refusal exits 1, except the row that names another code.

| Symptom | Meaning | Recovery |
|---|---|---|
| `'<ref>' names no release and no snapshot of product …` | `--since` matches no release version and no snapshot id. | List them with `firecube release list` and `firecube snapshot list`. |
| `Snapshot <id> has no digest inventory and no archive recorded one with it` | The snapshot has no inventory. | Write a full archive. Use the snapshot id that it prints. |
| `No archive records the inventory … of <base>` | No zip archive of this product recorded the inventory of the base. | Write a full archive. Use the snapshot id that it prints. |
| `Release '<version>' pins object versions and records no digest inventory` | The release copies no bytes. | Write a full archive. |
| `The artifact … of release '<version>' is not a local file:// URI` | The release copy is not a local zip file. | Write a full archive. |
| `Target file already exists: …` | A file exists at `--archive`. | Choose a new path. `--overwrite` does not apply. |
| `The key '<key>' was deleted since …` | The product lost a key that a chain restore refuses. The preview exits 0. | Write a full archive. The failed run leaves a snapshot behind. |
| `--since writes an incremental zip archive, and a tensogram archive is never incremental` (exit 2) | The command has `--since` and the Tensogram format. | Drop `--since`, or write a zip archive. |

## What's Next

- **Next task:** [Restore A Chain Of Archives](restore-a-chain-of-archives.md) writes the newest state back to a Zarr store.
- **Task:** [Inspect An Archive](inspect.md) validates the archive before you move it.
- **Task:** [Back Up A Product With Incremental Backups](incremental-backups.md) chains full and incremental archives.
- **Concept:** [Archives](../../concepts/versioning/archives.md) explains the marker and the chain.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `archive create`.
