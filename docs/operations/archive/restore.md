# Restore Archives

Use `firecube archive restore` to restore a `.zip` or `.tgm` archive back into
a Zarr store. Restore of an existing `.tgm` archive stays after v0.2.0 removes
the creation of `.tgm` archives.

```bash
ARCHIVE_URI="file:///data/archives/MY_PRODUCT.tgm"
RESTORED_URI="file:///data/restored/MY_PRODUCT.zarr"
```

## Restore To Zarr

```bash
firecube archive restore \
  --archive "$ARCHIVE_URI" \
  --target "$RESTORED_URI"
```

Expected output resembles:

```text
restored group: data
Zarr restored: file:///data/restored/MY_PRODUCT.zarr
  Groups: data
  Variables: data
  Coordinates:
  Control-plane: restored
```

The restored product takes the product label that the archive records. An
archive that records no label needs `--product-name <label>`:

```text
Error: The archive file:///data/archives/MY_PRODUCT.zarr.zip records no product label. Name the restored product with --product-name <label>.
```

A name that differs from the recorded label exits 2:

```text
Error: Product label 'WRONG' is refused: the archive file:///data/archives/MY_PRODUCT.tgm records the label 'MY_PRODUCT'.
```

Add `--dry-run` to preview the restore. The command writes nothing:

```text
[dry-run] Would restore: /data/archives/MY_PRODUCT.tgm -> file:///data/restored/MY_PRODUCT.zarr
```

The dry run makes the same refusals as the restore for every check that comes
before the restore starts. These checks refuse a label that differs from the
recorded label, a broken backup chain, an unsafe entry name and a missing root
`zarr.json`. They refuse an existing target without `--overwrite`. They refuse
a claim that another owner holds and an unfinished or damaged run in the target.
A label mismatch exits 2. The other refusals exit 1. A claim or a run refusal
names the claim or the run, with the command that clears it.

A restore that fails one of these checks writes nothing into the target and
records no run. The target is as it was before the command.

The dry run does not read the data of the archive entries. A zip archive with a
damaged chunk entry passes the dry run and exits 0. The real restore finds the
damage after it starts. It exits 1 with `Corrupt entry`, records its run as
`failed` and can leave a partly restored target.

A `.tgm` archive carries the spans, the runs and the claims of the product. A
restore replays the spans and the runs that own them. It writes a record of the
restore itself and a `schema.json`. It does not restore the claims, the metadata
snapshots or the release records. A product restored from a `.tgm` has no
release. To keep a release, copy it to a zip file with
`release create <version> --output <file>.zip`. See
[Create A Copied Release](../maintenance/create-a-release.md#create-a-copied-release).

## Restore A Zip Archive

```bash
firecube archive restore \
  --archive "file:///data/archives/MY_PRODUCT.zarr.zip" \
  --target "$RESTORED_URI"
```

The target must be local. The output is the same as for `.tgm`, without the
`restored group:` lines.

Firecube refuses a zip entry that leaves the target. Such an entry has an
absolute name, a backslash, or an empty, `.` or `..` segment. The check runs
before Firecube deletes the target or restores any entry.

Firecube also refuses a corrupt entry, an archive without a root `zarr.json`,
and a `zarr.json` entry that is not valid Zarr v3 metadata. If a check fails,
Firecube deletes and replaces no existing data. A corrupt entry is found after
the restore has started. The restore then records its run as `failed` in the
target.

A zip archive keeps the control plane of the product, except the claims. The
metadata snapshots and the release records come back with the data.

## Restore An Incremental Backup Chain

A full zip archive, or a release copied to a zip file, starts a chain. Each
`archive create --since` writes an incremental backup on top of it. The full
backup and the incremental backups above it form a backup chain. See
[Create An Incremental Archive](create.md#create-an-incremental-archive). To
restore the newest state, restore the newest backup. Name the newest incremental
backup, not the full backup:

```bash
firecube archive restore \
  --archive "file:///data/archives/MY_PRODUCT-3.zip" \
  --target "file:///data/restored/MY_PRODUCT.zarr"
```

Expected output resembles:

```text
Zarr restored: /data/restored/MY_PRODUCT.zarr
  Variables: pressure, temperature
  Coordinates:
  Control-plane: restored
```

The command reads the backup chain from the markers of the backups. The marker
of an incremental backup names the previous backup by absolute path and by
digest. The command follows the markers down to a full backup. It restores the
full backup first, then each incremental backup in order. An incremental backup
puts its objects and deletes the keys that its marker lists as `deleted_keys`.
The command deletes exactly the listed keys and expands no wildcard.

Firecube checks the whole backup chain before it writes anything. If a previous
backup is missing, has another digest, or cannot be read, the command exits 1. It
leaves the target unchanged and writes no run record:

```text
Error: Cannot restore the backup chain of /data/archives/MY_PRODUCT-1.2.0.zip: it breaks at /data/archives/MY_PRODUCT-1.1.0.zip: the archive file does not exist
```

Keep every backup of a chain at the path that the marker names. A moved backup
breaks the chain. To inspect a marker, run
`firecube archive info --archive "<uri>"`.

The restored product equals the state of the inventory that the newest backup
records. It does not equal the live product at the end of the archive. The
records of the control plane that the chain holds come back with the data. They
are the snapshots, the inventories, the runs and the release record of a release
copy.

The restore uses the target rules of a zip restore. A target that exists is
refused without `--overwrite`. Firecube refuses a local target that holds a
symlink on the path of a key that the chain puts or deletes. The symlink can
point inside or outside the product. The refusal comes before the command writes
anything. A symlink on a path that the chain does not touch is not refused. If
the restore fails after it starts to write, the target stays partly restored and
Firecube does not roll it back. Delete the target and run the command again.

Each incremental backup applies its deletions before its objects. A Zarr array
that changed its rank between two releases therefore restores.

## Verify The Restored Product

Inspect the restored product's run history:

```bash
firecube chunks runs list --target "$RESTORED_URI"
```

Expected output resembles:

```text
Run ID                               Status    State   Parts Events
------------------------------------------------------------------------
archive-restore-3e67c307-...         complete  active  4     4
direct_zarr_capable_test_plugin-...  complete  active  1     7
```

Inspect restored ChunkManager records:

```bash
firecube chunks list --target "$RESTORED_URI"
```

## Overwrite An Existing Restore Target

`--overwrite` replaces the whole target. Data and run history written to the
target after the archive was created are lost.

If the archive fails its checks, Firecube refuses it. It deletes and replaces
no existing data. A refusal before the restore starts writes nothing. If the
refusal comes after the start, as for a corrupt entry, the target holds the
control-plane records of the restore. These are its claim, its run under
`.firecube/runs/archive-restore-*/`, and `.firecube/schema.json` if that file
was absent. The run has the status `failed`.

On a local target, the overwrite keeps these paths under `.firecube/`:

- `claims/`, which holds the claim of the restore
- `schema.json`
- `runs/<run-id>/`, which holds the records of the restore itself

Firecube deletes the rest of the old control plane and all old data. The
restore releases its claim when it ends. If the target or a kept path is a
symlink, Firecube refuses the overwrite and deletes nothing. Firecube treats a
remote `.tgm` target as before.

Preview:

```bash
firecube archive restore \
  --archive "$ARCHIVE_URI" \
  --target "$RESTORED_URI" \
  --overwrite \
  --dry-run \
  --yes-i-really-mean-it
```

In a non-interactive shell, the preview needs `--yes-i-really-mean-it` too. The
preview changes nothing.

Overwrite in a non-interactive shell:

```bash
firecube archive restore \
  --archive "$ARCHIVE_URI" \
  --target "$RESTORED_URI" \
  --overwrite \
  --yes-i-really-mean-it
```

## Recover From An Interrupted Overwrite

If you press Ctrl-C while the restore works, the command records the run as
`failed`, releases the claim and exits 130. The target can hold a partial
restore. An interrupt during the final release can leave the run `complete`
with exit 130. After an interrupted restore, read the status of the run with
`chunks runs list` and the claims with `chunks claims list`. If the run is
`failed`, run the restore again.

If the process dies without a chance to record, a kill with SIGKILL for example,
the run stays `started` and its claim stays. If Firecube cannot record a failure,
the restore prints `Warning: the failure of run <run-id> is not recorded` and
the run can stay `started`. A remote `.tgm` root restore replaces the whole store
as before, so it need not leave a run to find. In each case, take these steps:

1. List the runs and read the status of the restore run:

   ```bash
   firecube chunks runs list --target "$RESTORED_URI"
   ```

2. If the restore run is still `started`, abandon it. Its ID starts with
   `archive-restore-`. Do not abandon a run in another status.

   ```bash
   firecube chunks runs abandon \
     --target "$RESTORED_URI" \
     --run-id "<run-id>" \
     --reason "interrupted restore" \
     --yes-i-really-mean-it
   ```

3. Run the restore again:

   ```bash
   firecube archive restore \
     --archive "$ARCHIVE_URI" \
     --target "$RESTORED_URI" \
     --overwrite \
     --yes-i-really-mean-it
   ```

The target can hold a partial restore until step 3 ends.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Invalid Tensogram archive <path>` | The archive failed its structural check. Firecube deleted and replaced no existing data. | Do not restore this archive. Create a new archive from the source product. |
| `holds a symlink at` | The target or a kept path under `.firecube/` is a symlink. Firecube deleted nothing. | Replace the symlink with a real directory, or restore to another target. |
| `Warning: the failure of run <run-id> is not recorded` | The restore failed and Firecube could not record the failure. | Follow the steps in "Recover From An Interrupted Overwrite". |
| `Cannot run archive_restore for product …: active write claim(s) exist` or `non-terminal or unreadable run(s) exist` (exit 1) | A claim of another owner, an unfinished run or a damaged run blocks the restore. The restore wrote nothing and recorded no run. | Follow the command that the message prints. Run the restore again. |
| `Warning: run <run-id> is complete, but its maintenance record is not written: <error>` (exit 0) | The restore is complete and the run is `complete`. Firecube freed the claims. Only the maintenance record failed to write. | Do nothing. The restored target holds the whole restore. Firecube does not write the record again. |
| A storage error, such as a full disk (exit 4) | The storage failed a read or a write before the run was complete. The restore recorded its run `failed` if it had started. | Fix the storage. Delete the partly restored target. Run the restore again. |
| `Aborted!` (exit 130) | You interrupted the restore. During the work, the command records the run `failed`. An interrupt during the final release can leave the run `complete`. | Read the status of the run and the claims. If the run is `failed`, run the restore again. |
| `Warning: claim <domain> at <path> not released` | The restore ended and Firecube could not release its claim. | Clear the claim: `firecube chunks claims clear --target "$RESTORED_URI" --domain "<domain>" --yes-i-really-mean-it`. |
| `records no product label. Name the restored product with --product-name <label>` (exit 2) | The archive records no label. | Add `--product-name <label>`. |
| `Product label '…' is refused` (exit 2) | `--product-name` differs from the label that the archive records. | Omit `--product-name`, or pass the recorded label. |
| `--overwrite requires --yes-i-really-mean-it in non-TTY` (exit 2) | The run is off a terminal. | Add `--yes-i-really-mean-it`. |
| Restore target exists | Firecube will not replace it by default. | Use `--overwrite` with `--yes-i-really-mean-it`. |
| `requires the tensogram extras` | Archive support is not installed. | Install `firecube[tensogram]` in the active environment. |
| `Restoring a .zip archive to a remote target is not yet supported` | Zip restores write locally only. | Restore to a local target, then copy it to S3. |
| `Unsafe entry '<name>' in archive <path>` | The zip holds an entry that leaves the target. Firecube refused it before it restored any entry. | Do not restore this archive. Create a new archive from the source product. |
| `Cannot restore the backup chain of …: it breaks at …: the archive file does not exist` | A previous backup is not at the path that the marker names. | Put the backup back at that path. If no copy exists, restore an older backup of the chain. |
| `Cannot restore the backup chain of …: … the file has digest …, not the … its incremental backup records` | A previous backup changed after Firecube wrote it. | Replace it with the good copy. The error names the file and both digests. |
| `Cannot restore the backup chain of …: it breaks at …: the target holds a symlink at …` | A local target has a symlink on the path of a key that the chain puts or deletes. | Delete the symlink or restore to another target. |
| Restore of an incremental backup stops with an error after it started | The target is partly restored. | Delete the target. Run the command again. |
| Restored product has no expected variables | The archive is missing expected content. | Run `archive info` and `archive list`. |

## Next Steps

- **[Inspect And Validate Archives](inspect.md)** — confirm archive contents before restoring
- **[Read A Release With Xarray](read-a-release-with-xarray.md)** — open the data of a release from its archive or from a restored copy
- **[Verify A Release](../maintenance/verify-a-release.md)** — check the archives of a release before you need them
- **[ChunkManager Operations](../chunk-manager/index.md)** — inspect or operate the restored product state
