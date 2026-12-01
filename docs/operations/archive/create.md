# Create Archives

Use `firecube archive create` to convert an existing Zarr product into a portable
`.zip` archive. The command writes a zip archive unless you ask for another format.

```bash
TARGET="file:///data/products/MY_PRODUCT.zarr"
ARCHIVE_URI="file:///data/archives/MY_PRODUCT.zip"
```

## Create A Full Archive

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "$ARCHIVE_URI"
```

Expected output resembles:

```text
Archive created: /data/archives/MY_PRODUCT.zip
  Snapshot: 68078d1b568a1eae334a3bb621c468a91c52633981bdae4bf019a2282cdbacf7
  Size: 0.01 MB
```

The zip archive holds the whole product. The archive must be a local file.

If the product has a control plane, the command takes a snapshot and a digest
inventory of the product first. The archive holds exactly the objects of that
inventory. See [What The Archive Records](#what-the-archive-records).

If the product has no control plane, the command writes the zip archive without
a snapshot, an inventory or a marker. The output has no `Snapshot:` line.

## Create An Incremental Archive

An incremental archive holds only what changed since an earlier archive. Name the
earlier state with `--since`. Give the archive a new path:

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "file:///data/archives/MY_PRODUCT-since-1.0.0.zip" \
  --since 1.0.0
```

Expected output resembles:

```text
Archive created: /data/archives/MY_PRODUCT-since-1.0.0.zip
  Since: 1.0.0 (predecessor file:///data/releases/MY_PRODUCT-1.0.0.zip)
  Snapshot: a3f8c6705246a5fbb5b3fc55ae6541fe52ae54131e9786a8f1344979f7076803
  Size: 0.01 MB
```

`--since` takes one of two values:

- A release version of the product. The release must be a copy of the product
  in a local `.zip` file. The zip file is the predecessor.
- A snapshot id. The snapshot must have a digest inventory, and an earlier zip
  archive of the product must have recorded that inventory. That zip archive is
  the predecessor.

Firecube tries the release versions first, then the snapshot ids.

The new archive holds the objects that are new or changed since the base. It also
holds every Zarr metadata document. The marker lists the objects that the product
lost since the base. The whole chain, from the first backup to the restore, is in
[Back Up A Product With Incremental Backups](incremental-backups.md).

Add `--dry-run` to preview the archive. The preview writes nothing. It makes the
refusals in the table below, except the refusal for a deleted key. It also
makes the refusals of [Access And Claims](#access-and-claims). The output
names the predecessor:

```text
[dry-run] Would archive: file:///data/products/MY_PRODUCT.zarr -> /data/archives/MY_PRODUCT-since-1.0.0.zip
  Since: 1.0.0 (predecessor file:///data/releases/MY_PRODUCT-1.0.0.zip)
  Compression: zstd
```

### When The Command Refuses `--since`

The command exits 1 when the base is not a usable predecessor. A refusal in this
table comes before the command writes anything. Each refusal names its cause.

| Message starts with | Cause | Recovery |
|---|---|---|
| `'<ref>' names no release and no snapshot of product …` | `--since` matches no release version and no snapshot id. | List the releases with `firecube release list`. List the snapshots with `firecube snapshot list`. |
| `Snapshot <id> has no digest inventory and no archive recorded one with it` | The snapshot has no inventory. | Write a full archive without `--since`. Use its snapshot id. |
| `No archive records the inventory … of <base>` | The base has an inventory, but no zip archive of this product recorded it. | Write a full archive without `--since`. |
| `No archive records the inventory … of release '<version>'` | The release copy is a directory store, not a `.zip` file. Firecube does not use it as a predecessor. | Write a full archive without `--since`. |
| `Release '<version>' pins object versions and records no digest inventory` | The release pins object versions instead of copying bytes. | Write a full archive without `--since`. |
| `The artifact … of release '<version>' is not a local file:// URI` | The release copy is not a local zip file. | Write a full archive without `--since`. |
| `The artifact … of release '<version>' differs from its inventory, first at …` | The release copy changed after Firecube wrote it. | Restore the good copy, or write a full archive without `--since`. |
| `Something exists at <path>, the path given as --archive` | A file or directory exists at the new archive path. | Delete it, or pick another path. `--overwrite` does not change this. |
| `The archive path … is the predecessor of …` | The new path is the predecessor file. | Pick another path. |
| `The store … is not a product, so no release or snapshot of it names the base` | The product has no control plane. | Write a full archive without `--since`. |

One refusal comes later, after the command takes a new snapshot. The message
starts with `The key '<key>' was deleted since …`. It means that the product lost
a key that a chain restore refuses, for example a key with a control character.
The preview does not make this refusal and exits 0. The real command exits 1 and
writes no archive. It leaves a snapshot, a run with the status `failed`, and a
changed `.firecube/metadata/refs/latest.json` in the control plane of the
product. To recover, write a full archive without `--since`.

An incremental archive always needs a new path. A full archive keeps its
`--overwrite` rules. See [Overwrite An Existing Archive](#overwrite-an-existing-archive).

## What The Archive Records

A zip archive of a product that has a control plane holds the objects of the
product and one extra entry, `firecube-archive.json`, the marker. The marker holds
eight fields:

- `version`: the id of the `archive-create-…` run, or the release version for a
  release copy.
- `mode`: `full` or `incremental`.
- `previous_release`, `previous_backup_uri` and `previous_backup_digest`: the
  predecessor by version, path and `sha256:` digest. All three are `null` in a
  full archive.
- `inventory` and `metadata_manifest`: the id of the digest inventory and the
  manifest id of the metadata snapshot that the archive matches. The manifest id
  is not the snapshot id. `snapshot show` refuses it with `no metadata snapshot`.
  Use the `Snapshot:` id that `archive create` prints.
- `deleted_keys`: the keys that the product lost since the base. A full archive
  lists none.

Read the marker with `firecube archive info`. See
[Inspect And Validate Archives](inspect.md).

The run `archive-create-…` also records the snapshot, the inventory, the archive
path, the archive digest, the mode and the chain length in its journal. A later
`--since` finds the predecessor from that journal.

## Archive One Group, A Time Range Or Variables

Only the Tensogram format takes `--group`, `--start-date`, `--end-date` and
`--variables`. A zip archive holds the whole product, and the command exits 2
if you pass one of these options with it. See
[Create A Tensogram Archive](#create-a-tensogram-archive-deprecated).

## Overwrite An Existing Archive

Preview the command when replacing an existing file:

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "$ARCHIVE_URI" \
  --overwrite \
  --dry-run \
  --yes-i-really-mean-it
```

In a non-interactive shell, the preview needs `--yes-i-really-mean-it` too. The
preview writes nothing. Expected output resembles:

```text
[dry-run] Would archive: file:///data/products/MY_PRODUCT.zarr -> /data/archives/MY_PRODUCT.zip
  Compression: zstd
```

If the file exists and you omit `--overwrite`, the command exits 1 with the
message `Target file already exists`.

Overwrite in a non-interactive shell:

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "$ARCHIVE_URI" \
  --overwrite \
  --yes-i-really-mean-it
```

## Create A Tensogram Archive (Deprecated)

!!! warning "Tensogram creation ends in v0.2.0"
    Do not start new work on `--archive-format tensogram`. Version v0.2.0
    drops the creation of `.tgm` archives. Use the zip format.

Restore of an existing `.tgm` archive stays. See [Restore Archives](restore.md).

Pass `--archive-format tensogram` and a path that ends in `.tgm`:

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "file:///data/archives/MY_PRODUCT.tgm" \
  --archive-format tensogram \
  --compression zstd
```

The command prints this warning on stderr, then creates the archive:

```text
Warning: --archive-format tensogram is deprecated. v0.2.0 removes creation of .tgm archives; restore of existing .tgm files stays. Use zip.
```

Expected output resembles:

```text
Archive created: /data/archives/MY_PRODUCT.tgm
  Snapshot: 81405763170d0b54ee049416d594e8f21afa9601cdee167bfaa4df6029dae494
  Groups: (root)
  Variables: temp
  Size: 0.00 MB
```

Install Firecube with the tensogram extra first. See
[Archive Operations](index.md#prerequisites).

Only a Tensogram archive takes `--group`, `--start-date`, `--end-date`,
`--variables` and `--compression`. A zip archive ignores `--compression`.

```bash
firecube archive create \
  --target "$TARGET" \
  --archive "file:///data/archives/MY_PRODUCT.tgm" \
  --archive-format tensogram \
  --group F024 \
  --start-date 2024-01-01 \
  --end-date 2024-02-01 \
  --variables FWI,lat,lon
```

The command exits 2 in these cases:

- You name a `.tgm` path with the zip format. A zip file at a `.tgm` path never
  restores, because restore picks the reader by the suffix.
- You pass `--since` with `--archive-format tensogram`. A Tensogram archive is
  never incremental.

## Verify

```bash
firecube archive validate --archive "$ARCHIVE_URI"
```

Expected output:

```text
VALID: /data/archives/MY_PRODUCT.zip (no issues)
```

Each create is recorded as an `archive-create-…` run in the source product,
with status `complete` or `failed`:

```bash
firecube chunks runs list --target "$TARGET"
```

The command records the run after it writes the archive. If a kill ends the
command before the record, no run exists. If Firecube cannot write the record,
the run can stay `started`. See [Access And Claims](#access-and-claims).

Products without a `.firecube/schema.json` file are archived without a record
and are not modified.

## Access And Claims

If the source has a `.firecube/schema.json` file, `archive create` writes to
the control plane of the source. Use credentials with write access to the
source.

- The command takes the maintenance claim of the product for the whole create.
  If another claim is active on the product, the command stops and names it.
- The command refuses a product that holds an unfinished run or a damaged run.
  The refusal names the run and the `chunks runs abandon` command. The dry run
  makes the same refusals, exits 1 and writes nothing.
- The command refuses anonymous storage access (`--storage-anonymous`) and
  exits with code 2. Use credentials that can write to the source.
- If you press Ctrl-C while the command works, it records the run `failed`,
  releases the claim and exits 130. An interrupt during the final release can
  leave the run `complete` with exit 130. After an interrupt, read the status
  of the run with `chunks runs list` and the claims with `chunks claims list`.
- If the storage fails the record with a storage error, such as a full disk, the
  command exits 4. Any other record failure exits 1.
- If the command cannot write the record, the archive file stays in place. The
  message starts with `Archive written to <path>, but recording it in the control
  plane of <product> failed` and names the record error. The run of the failed
  create can stay `started`. Recover with these steps:
  1. Fix the cause of the record error.
  2. Follow the sweep in
     [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run).
     If the run is readable, do not abandon it with `--run-id`. The abandon leaves
      the attempt marker of the run. The next create refuses until the sweep deletes
      the marker. The sweep skips a damaged run. Abandon a damaged run with
      `--run-id`, as in [Post-Crash Recovery](../chunk-manager/post-crash-recovery.md),
      and then run the sweep.
  3. Run the create again with `--overwrite --yes-i-really-mean-it`. For an
     incremental archive, give a new `--archive` path instead. An incremental
     create refuses an existing path.

A source without a `.firecube/schema.json` file gets no claim and no record.

### Recover From A Kill

A kill is a SIGKILL or a pod eviction. It leaves the claim
`<product>:maintenance:archive_create` in place. The next create and its dry run
refuse and name the claim. The command records its run after it writes the
archive, so a kill during the work leaves no run. A kill after the completion
record leaves a `complete` run, its journal and the claim.

1. Follow the row for `archive create` in
   [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run).
   A clear of the claim alone is enough when the kill left no run.
2. Read the status of the runs with `chunks runs list`.
3. If a `complete` `archive-create` run exists, keep the archive. Clear the claim
   and stop. Do not create the archive again. An overwrite replaces bytes that the
   journal of the run identifies by digest. It can invalidate a chain that is
   based on that archive.
4. If no such run exists, delete the file `<archive>.<id>.partial` at the archive
   path, if one exists.
5. If the kill left a whole archive, run `firecube archive validate --archive "$ARCHIVE_URI"`.
   Delete an archive that is not valid.
6. Run the create again. A full create over an existing archive needs `--overwrite`.
   An incremental create needs a new `--archive` path.

If no run records it, a valid archive that the kill left is a plain copy. A later
`--since` cannot use it as a predecessor.

## Next Steps

- **[Back Up A Product With Incremental Backups](incremental-backups.md)** — keep a chain of zip archives
- **[Inspect And Validate Archives](inspect.md)** — inspect metadata or contents
- **[Restore Archives](restore.md)** — restore the archive to Zarr
- **[Tensogram Output Format](../../concepts/output-formats/archive.md)** — format overview
