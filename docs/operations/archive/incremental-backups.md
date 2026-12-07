# Back Up A Product With Incremental Backups

Operators use this tutorial to write a full backup and an incremental backup of a product, then restore the newest state. The full backup is a zip archive of the whole product. The incremental backup holds only what changed since the earlier backup.

A backup captures the product at the moment of the archive. It does not protect the live product between backups. [Archives](../../concepts/versioning/archives.md) explains the chain.

## Before You Begin

- Install `quickstart_plugin` and create the sample files. See [Install The Example Plugin](../../getting-started/learn/install-the-example-plugin.md) and [Prepare Source Data](../../getting-started/learn/prepare-source-data.md).
- Install `jq`.
- Stop every writer of the product. The archive command takes the exclusive maintenance claim. See [Before You Run A Maintenance Command](../maintenance/index.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. The tutorial writes the product `out/backup.zarr`, the archives in `archives/` and the restored product `out/restored.zarr`.

Create a source directory with the first two files:

```bash
mkdir backup_source archives
cp sample_data/sample01.nc sample_data/sample02.nc backup_source/
```

## Step 1: Ingest The First Files

Ingest the two files into a new product. The summary shows the files that the run processed.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/backup_source" \
      --target "file://${PWD}/out/backup.zarr" \
      --write-mode direct 2>/dev/null | jq -c '{files_processed: .metrics.pipeline.files_processed}'
    ```

    ```text
    {"files_processed":2}
    ```

=== "Python"

    {{ python_example("Product.ingest", "backup-first-files") }}

## Step 2: Write The Full Backup

Write a full zip archive. The output names the snapshot that the archive holds.

=== "CLI"

    ```bash
    firecube archive create \
      --target "file://${PWD}/out/backup.zarr" \
      --archive "file://${PWD}/archives/backup-full.zip"
    ```

    ```text
    Archive created: /tmp/firecube-docs/archives/backup-full.zip
      Snapshot: b2efe45497bfe785afa1655243604707951e384ad11b2c2f0c0895389dfd14ca
      Size: 0.02 MB
    ```

=== "Python"

    {{ python_example("ProductArchive.create", "backup-full") }}

## Step 3: Ingest The Next Files

Add the two remaining files to the source directory. Ingest the directory again with `resume_existing`. The run skips the two time steps that the product holds.

```bash
cp sample_data/sample03.nc sample_data/sample04.nc backup_source/
```

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/backup_source" \
      --target "file://${PWD}/out/backup.zarr" \
      --write-mode direct \
      --option resume_existing=true 2>/dev/null | jq -c '{files_processed: .metrics.pipeline.files_processed, timestamps_skipped: .metrics.pipeline.timestamps_skipped}'
    ```

    ```text
    {"files_processed":4,"timestamps_skipped":2}
    ```

=== "Python"

    {{ python_example("Product.ingest", "backup-more-files") }}

## Step 4: Write The Incremental Backup

!!! warning "A chain breaks when an archive moves"
    Keep every archive of the chain at the path that you wrote it to.

Name the full backup with `--since`. The snapshot list gives the id of its snapshot. The new archive holds the objects that are new or changed.

=== "CLI"

    ```bash
    BASE=$(firecube snapshot list --target "file://${PWD}/out/backup.zarr" -f json | jq -r '.[-1].snapshot_id')
    firecube archive create \
      --target "file://${PWD}/out/backup.zarr" \
      --archive "file://${PWD}/archives/backup-2.zip" \
      --since "$BASE"
    ```

    ```text
    Archive created: /tmp/firecube-docs/archives/backup-2.zip
      Since: b2efe45497bfe785afa1655243604707951e384ad11b2c2f0c0895389dfd14ca (predecessor file:///tmp/firecube-docs/archives/backup-full.zip)
      Snapshot: e94b582483370f5db001c4c51efe1c3566e47050a3396f30a223736506a5c926
      Size: 0.03 MB
    ```

=== "Python"

    {{ python_example("ProductArchive.create", "backup-incremental") }}

The line `Since` names the snapshot and the archive that this archive chains to. For each later backup, use the newest snapshot as `--since`.

## Step 5: Inspect And Validate The Newest Backup

Read the marker of the archive:

```bash
firecube archive info --archive "file://${PWD}/archives/backup-2.zip"
```

```text
Path:           /tmp/firecube-docs/archives/backup-2.zip
Format:         zip
Size:           0.03 MB
Entries:        29
Mode:           incremental
Version:        archive-create-bb9437b2-7f18-45bb-8a16-09893ca9ec4a
Previous release: archive-create-87a56cd6-2cd7-407e-98eb-319c4aca50ca
Previous backup URI: file:///tmp/firecube-docs/archives/backup-full.zip
Deleted keys:   0
Groups:         (root), default
Control-plane:  present

Group: default
  Variables:
    firecube_timestamp_state: shape=[4] dtype=uint8 chunks=[2] codec=zstd
    humidity_pct: shape=[4, 2, 3] dtype=float64 chunks=[2, 2, 3] codec=zstd
    latitude: shape=[2] dtype=float64 chunks=[2] codec=zstd
    longitude: shape=[3] dtype=float64 chunks=[3] codec=zstd
    temperature_c: shape=[4, 2, 3] dtype=float64 chunks=[2, 2, 3] codec=zstd
    timestamp: shape=[4] dtype=int64 chunks=[2] codec=zstd
```

The line `Mode` reads `incremental`. The line `Previous backup URI` names the link before it. Validate the file:

```bash
firecube archive validate --archive "file://${PWD}/archives/backup-2.zip"
```

```text
VALID: /tmp/firecube-docs/archives/backup-2.zip (no issues)
```

The command validates one file. A restore validates the whole chain.

## Step 6: Restore From The Newest Backup

Name the newest backup. Firecube follows the markers down to the full backup and validates every link before it writes.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/backup-2.zip" \
      --target "file://${PWD}/out/restored.zarr"
    ```

    ```text
    Zarr restored: /tmp/firecube-docs/out/restored.zarr
      Groups: default
      Variables: default/firecube_timestamp_state, default/humidity_pct, default/temperature_c
      Coordinates: default/latitude, default/longitude, default/timestamp
      Control-plane: restored
    ```

=== "Python"

    {{ python_example("restore_archive", "backup-restore") }}

## Step 7: Compare The Restored Product

Compare the restored product with the live product bit for bit. The command prints nothing when the stores are equal.

```bash
firecube zarr compare --strict \
  "file://${PWD}/out/backup.zarr" \
  "file://${PWD}/out/restored.zarr"
echo $?
```

```text
0
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Target file already exists: …` (exit 1) | A file exists at the `--archive` path. | Choose a new path for the archive. |
| `'…' names no release and no snapshot of product …` (exit 1) | The value of `--since` matches no snapshot. | Pass an id from `firecube snapshot list`. |
| `Cannot restore the backup chain of …: it breaks at …` (exit 1) | An earlier archive is missing or changed. The target stays unchanged. | Put the archive back at the path that the error names. |
| `Target Zarr already exists: …` (exit 1) | The restore target exists. | Choose a new target. |

## What's Next

- **Next task:** [Create An Incremental Archive](create-an-incremental-archive.md) lists every refusal of `--since`.
- **Task:** [Restore A Chain Of Archives](restore-a-chain-of-archives.md) restores a chain of archives.
- **Task:** [Read An Archive With Xarray](read-a-release-with-xarray.md) opens the data of a backup.
- **Task:** [Inspect An Archive](inspect.md) reads and validates an archive file.
- **Concept:** [Archives](../../concepts/versioning/archives.md) explains the full backup, the incremental backup and the chain.

## Clean Up

Remove the scratch products, the archives and the source directory:

```bash
rm -r backup_source archives out/backup.zarr out/restored.zarr
```
