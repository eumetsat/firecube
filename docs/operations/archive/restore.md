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

To restore the newest state, name the newest incremental backup. Do not name
the full backup. Firecube follows the markers of the backups down to the full
backup and checks the whole chain before it writes anything:

```bash
firecube archive restore \
  --archive "file:///data/archives/MY_PRODUCT-3.zip" \
  --target "file:///data/restored/MY_PRODUCT.zarr"
```

The target rules of a zip restore apply. The chain, its output, the refusals of a
broken chain and the rules for a target are in
[Back Up A Product With Incremental Backups](incremental-backups.md#restore-from-the-newest-backup).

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

## Compare A Store With Its Restored Archive

Use `firecube zarr compare` to check that a restore returned the source store.
A zip archive restores the store file for file. Compare the source with the
restored store:

```bash
firecube zarr compare \
   file:///data/products/MY_PRODUCT.zarr \
   file:///data/restored/MY_PRODUCT.zarr
```

If the consolidated metadata of the source is valid, the command prints nothing
for a zip archive and exits 0. A source with stale consolidated metadata fails
the `--strict` comparison with a `consolidated_image` difference. The exit codes
and the other differences are in [Compare Zarr Stores](../zarr-compare.md).

A Tensogram archive stores the arrays in its own encoding. A restore decodes
them into a Zarr store that is not identical to the source. The command exits 1
and lists the differences. The restored store differs in these ways:

- The names of the coordinate arrays and the dimension names.
- The dtype of the time coordinate.
- The attributes of an array. The restore nests the user attributes inside one
  attribute named `attrs`. The restored array gains the keys `name`,
  `zarr_chunks`, `zarr_compressor` and `zarr_fill_value`.
- The attributes of the time coordinate. The restored coordinate does not keep
  its own attributes, for example `axis` and `standard_name`.

A source array with `units='K'` and `long_name='test data'` gives these lines:

```text
array temp: attrs[attrs] <missing> != {'units': 'K', 'long_name': 'test data'}
array temp: attrs[long_name] 'test data' != <missing>
array temp: attrs[units] 'K' != <missing>
```

A time coordinate also changes its dtype. The first dtype depends on how the
source encodes time. This line comes from a source that stores native
`datetime64[ns]` values:

```text
array data/timestamp: dtype datetime64[ns] != float64
```

Do not use `zarr compare` to gate a Tensogram restore. To check the archive
itself, run `firecube archive validate --archive "$ARCHIVE_URI"`.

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
- `schema.json` and `product.json`
- `runs/<run-id>/`, which holds the records of the restore itself
- The attempt markers of that run in `attempts/`

Firecube deletes the rest of the old control plane and all old data. The
restore releases its claim when it ends. If the target or a kept path is a
symlink, Firecube refuses the overwrite and deletes nothing. A remote `.tgm`
target keeps the same paths.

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

A kill, with SIGKILL for example, leaves a `started` run `archive-restore-…`, its
claim and its attempt marker. A kill after the completion record leaves a
`complete` run and its claim. If Firecube cannot record a failure, the restore
prints `Warning: the failure of run <run-id> is not recorded`. The run then stays
`started` as after a kill.

1. Follow the row for `archive restore` in
   [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run).
2. If the run is readable, do not abandon it with `--run-id` first. The abandon
   leaves the attempt marker. The restore refuses until the sweep deletes the
   marker. The sweep skips a damaged run. Abandon a damaged run with `--run-id`,
   and then run the sweep.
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
| `Cannot restore the backup chain of …` | A previous backup is missing or changed, or the target holds a symlink on the path of a key of the chain. | See [Failure Recovery](incremental-backups.md#failure-recovery). |
| Restore of an incremental backup stops with an error after it started | The target is partly restored. | Delete the target. Run the command again. |
| Restored product has no expected variables | The archive is missing expected content. | Run `archive info` and `archive list`. |

## Next Steps

- **[Inspect And Validate Archives](inspect.md)** — confirm archive contents before restoring
- **[Read A Release With Xarray](read-a-release-with-xarray.md)** — open the data of a release from its archive or from a restored copy
- **[Verify A Release](../maintenance/verify-a-release.md)** — check the archives of a release before you need them
- **[ChunkManager Operations](../chunk-manager/index.md)** — inspect or operate the restored product state
