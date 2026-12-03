# Back Up A Product With Incremental Backups

This guide is for the operator who keeps a product safe with backups. After it, you can write a chain of zip archives, check each link and restore the newest state. The first archive is a full backup. Each later archive is an incremental backup that holds only what changed.

You run the backup by hand, once for each state that you want to keep. A backup captures the product at the moment of the archive. It does not protect the live product between backups.

## Prerequisites

- Stop every writer of the product. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- Use a Zarr v3 product that has a control plane.
- Pick a local disk with room for the archives. Each archive needs its own path.

```bash
TARGET="file:///data/products/MY_PRODUCT.zarr"
```

## Write The First Backup

Write a full zip archive:

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "file:///data/archives/MY_PRODUCT-full.zip"
```

Expected output, shortened:

```text
Archive created: /data/archives/MY_PRODUCT-full.zip
  Snapshot: 68078d1b568a1eae334a3bb621c468a91c52633981bdae4bf019a2282cdbacf7
  Size: 0.01 MB
```

Note the snapshot id. It names this backup in the next step.

A release copied to a local `.zip` file is also a full backup. Create it with `firecube release create <version> --output <file>.zip`. The version then names the backup. See [Create A Release](../releases/create.md).

## Write The Next Backup

Ingest more data. Then write an incremental backup. Name the earlier backup with `--since`, and give the new archive a new path:

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "file:///data/archives/MY_PRODUCT-2.zip" \
  --since 68078d1b568a1eae334a3bb621c468a91c52633981bdae4bf019a2282cdbacf7
```

Expected output, shortened:

```text
Archive created: /data/archives/MY_PRODUCT-2.zip
  Since: 68078d1b568a1eae334a3bb621c468a91c52633981bdae4bf019a2282cdbacf7 (predecessor file:///data/archives/MY_PRODUCT-full.zip)
  Snapshot: c7c8b8c28499f0d87fe988c91458c9874c6041112debbffb2b3e91eb21c30f7d
  Size: 0.01 MB
```

The backup holds the objects that are new or changed. It also holds every Zarr metadata document. The marker lists the keys that the product lost since the previous backup.

Repeat this step for each backup. Use the `Snapshot:` id of the newest backup as the next `--since`. Each backup is one link in the chain.

If the command refuses `--since`, it writes no archive. The deleted-key refusal also leaves a snapshot and a `failed` run in the product. The causes and the recovery are in [When The Command Refuses `--since`](create.md#when-the-command-refuses-since).

## Inspect And Validate A Backup

Read the marker of the newest backup:

```bash
firecube archive info --archive "file:///data/archives/MY_PRODUCT-3.zip"
```

Expected output, shortened:

```text
Path:           /data/archives/MY_PRODUCT-3.zip
Format:         zip
Size:           0.02 MB
Entries:        10
Mode:           incremental
Version:        archive-create-4b1df5d8-3a09-4533-8f55-17518aa91ddc
Previous release: archive-create-b4efca62-3fb1-48b8-8e8b-18c962588a3a
Previous backup URI: file:///data/archives/MY_PRODUCT-2.zip
Deleted keys:   0
```

For a backup whose predecessor is not a release, `Previous release:` shows the run id of the predecessor. The marker fields are in [Archive Marker Contents](create.md#archive-marker-contents).

Validate the file:

```bash
firecube archive validate --archive "file:///data/archives/MY_PRODUCT-3.zip"
```

The command prints `VALID:` and exits 0 for a good file. See [Validate Integrity](inspect.md#validate-integrity). `archive validate` tests one file. A restore tests the whole chain before it writes.

## Restore From The Newest Backup

Name the newest incremental backup. Do not name the full backup:

```bash
firecube archive restore \
  --archive "file:///data/archives/MY_PRODUCT-3.zip" \
  --target "file:///data/restored/MY_PRODUCT.zarr"
```

Expected output:

```text
Zarr restored: /data/restored/MY_PRODUCT.zarr
  Variables: temp
  Coordinates:
  Control-plane: restored
```

The marker of an incremental backup names the previous backup by absolute path and by digest. Firecube follows the markers down to the full backup and tests every link before it writes.

If a link is missing, has another digest or cannot be read, the command exits 1. It leaves the target unchanged and writes no run record:

```text
Error: Cannot restore the backup chain of /data/archives/MY_PRODUCT-3.zip: it breaks at /data/archives/MY_PRODUCT-full.zip: the archive file does not exist
```

Firecube then works out the final state of the chain. It deletes the keys that the markers list as `deleted_keys`. It deletes exactly those keys and expands no wildcard. It then writes each object from the newest backup that holds it. A Zarr array that changed its rank between two backups therefore restores.

The restored product holds the state of the inventory that the newest backup records. It does not equal the live product at the end of the archive. The records of the control plane that the chain holds come back with the data. They are the snapshots, the inventories, the runs and the release record of a release copy.

### Target Rules

The restore uses the target rules of a zip restore:

- Firecube refuses a target that exists, unless you pass `--overwrite`.
- Firecube refuses a local target that holds a symlink on the path of a key that the chain puts or deletes. The symlink can point inside or outside the product. The refusal comes before the command writes anything.
- Firecube does not refuse a symlink on a path that the chain does not touch.
- If the restore fails after it starts to write, the target stays partly restored. Firecube does not roll it back. Delete the target and run the command again.

## Start A New Chain

A long chain needs many files and a long restore. To start a new chain, write a full backup. Run `archive create` without `--since`:

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "file:///data/archives/MY_PRODUCT-full-2.zip"
```

The marker of the new archive shows `Mode: full`. A restore of this backup needs this file only.

## Keep The Chain Safe

!!! warning "Copy every archive of a chain"
    Copy each archive to storage that you back up. If one archive is lost or changed, Firecube cannot restore the newer ones.

Do not move an archive. Each marker names the previous archive by its absolute path.

Do not overwrite an archive that a later archive names as its predecessor. A restore of that chain then refuses the changed file.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Something exists at …, the path given as --archive` | A file exists at the archive path. An incremental backup never overwrites a file. | Pick another path, or delete the old file. Run the command again. |
| `Cannot restore the backup chain of …: it breaks at …: the archive file does not exist` | A previous archive is not at the path that the marker names. | Put the archive back at that path. If no copy exists, restore an older backup of the chain. The target stays unchanged. |
| `Cannot restore the backup chain of …: it breaks at …: the file has digest …` | A previous archive changed after Firecube wrote it. | Put back the good copy. The error names the file and both digests. The target stays unchanged. |
| `Cannot restore the backup chain of …: it breaks at …: the target holds a symlink at …` | A local target has a symlink on the path of a key that the chain puts or deletes. | Delete the symlink, or restore to another target. The target stays unchanged. |
| A restore of the chain stops with an error after it started to write | The target is partly restored. Firecube does not roll it back. | Delete the target. Run the command again. |
| `No archive records the inventory … of …` | The `--since` value has no zip archive of this product. | Write a full backup without `--since`. |
| `Target Zarr already exists` | The restore target exists. | Restore to a new path, or see [Overwrite An Existing Restore Target](restore.md#overwrite-an-existing-restore-target). |

## Next Steps

- **Task:** [Create Archives](create.md#create-an-incremental-archive). The rules and refusals of `--since`.
- **Task:** [Restore Archives](restore.md). The options of `archive restore` and the restore of one archive.
- **Task:** [Inspect And Validate Archives](inspect.md). The other archive commands.
- **Next task:** [Read A Release With Xarray](../releases/read-a-release-with-xarray.md). Open the data of a backup with xarray.
- **Task:** [Create A Release](../releases/create.md). Copy a release to a full zip backup.
