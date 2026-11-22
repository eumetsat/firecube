# Create A Release

Use `firecube release create` to build a release of a product and verify it.

A release names one state of the cube. It binds a version name to the snapshot of
the metadata and to the metadata revisions that the cube applied up to then.
Every release also has an inventory. The inventory lists every object of the cube
with its size and with its digest or its version identifier.

A release is copied or pinned. You choose the kind with one of two options.

| | Copied release | Pinned release |
|---|---|---|
| Option | `--output <uri>` | `--retain-versions` |
| What Firecube keeps | The objects, in one zip file or in a Zarr store | The version identifier of each object |
| Bytes copied | All of them | None |
| Where the cube lives | Local disk or S3 | A versioned S3 bucket, with the `fsspec` driver |
| Status | Supported | Experimental |

Give exactly one of the two options. A release with neither does not exist. To pin the metadata and an inventory without a release, see
[Snapshot Metadata](snapshot.md#take-a-snapshot-with-an-inventory).

A release record never changes after Firecube writes it. The cube can take new
data after a release. The release keeps its own snapshot and inventory.

## What A Release Writes

`release create` adds files under `.firecube/` in the cube. It changes no Zarr
document and no chunk. The files are:

- the snapshot of the metadata documents
- the inventory
- the release record
- the pointer to the current release, `releases/refs/current.json`
- the record of the run
- the claim guard file, `claims/.firecube-claims.lock`

A copied release also writes the artifact at the destination that you name. The
artifact holds the objects of the inventory, the release record, the inventory
file and a pointer that names the release as current. When you open or restore the
artifact, it shows its own release as current.

## Prerequisites

- Stop every writer of the product. The run takes the exclusive maintenance
  claim. The claim does not stop a process outside Firecube. See
  [Maintenance Operations](index.md#prerequisites).
- Make sure that the store records a product label and has a control plane. If it
  records no label, the command exits 2. Run `firecube adopt` first. See
  [Adopt A Foreign Store](adopt-a-foreign-store.md).
- Choose a destination that does not exist, for a copied release.
- If the plugin that produced the product names a version attribute, write the
  version into that attribute first. See
  [Match The Version Attribute](#match-the-version-attribute).

## Match The Version Attribute

A plugin can name the root attribute that holds the dataset version. It declares
the name in the class variable `VERSION_ATTRIBUTE`. For example, a plugin can
declare `VERSION_ATTRIBUTE = "dataset_version"`.

Firecube finds the plugin from the latest run that recorded a producer. It looks
for that plugin among the installed plugins. The release never writes the
attribute. A metadata revision writes it. This keeps one source for the version
that readers see in the data.

If the plugin declares an attribute, `release create <version>` reads the root
attribute. The command refuses when the attribute is missing or holds another
value than `<version>`. The value must be the same string. The refusal names the
command to run first:

```text
Error: The root attribute 'dataset_version' holds '1.9', not the release version '2.0.0'. Write the version with firecube zarr metadata apply first. Nothing is written.
```

Write the version with `firecube zarr metadata apply`, or with
`firecube zarr metadata set` for a change that no plugin ships. A name that no
class knows needs `--allow unknown`. See [Change Zarr Metadata](zarr-metadata.md).

Two cases skip the match:

- The plugin declares no `VERSION_ATTRIBUTE`.
- No plugin resolves. This happens for an adopted store, for a plugin that is not
  installed, and for a store with no recorded producer.

If no plugin resolves, the command prints one line and goes on:

```text
no plugin resolved, version attribute not checked
```

## Preview A Release

Add `--dry-run` to see what the command would write and what the product does not
meet. A dry run makes its refusals from reads only. It writes nothing and asks no
confirmation. A dry run of a new release hashes no object. A dry run that resumes
a copied release verifies the artifact against the inventory, which reads its
entries. It goes through the same admission as the real run. A held claim, an unfinished run or a damaged run refuses it with exit 1.

```bash
firecube release create 2.0.0 \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --output "file:///data/releases/MY_PRODUCT-2.0.0.zip" \
  --dry-run
```

Expected output for a product whose version attribute is not yet written:

```text
would record release '2.0.0' and make it current; nothing is written
Dry run: nothing is written.
Release:      2.0.0
Would:        record the release and make it current
Kind:         copied
Artifact:     file:///data/releases/MY_PRODUCT-2.0.0.zip
Note:         -
Version attr: dataset_version
Writes:
  .firecube/metadata/
  .firecube/releases/inventories/
  file:///data/releases/MY_PRODUCT-2.0.0.zip
  .firecube/releases/2.0.0.json
  .firecube/releases/refs/current.json
Unmet:
  The root group holds no attribute 'dataset_version', which records the dataset version '2.0.0'. Write it with firecube zarr metadata apply first.
```

The command exits 1 when the list of unmet conditions is not empty. It exits 0
otherwise. With `-f json`, the keys are `dry_run`, `outcome`, `version`, `kind`,
`artifact`, `note`, `version_attribute`, `writes` and `unmet`.

A dry run lists these unmet conditions. Each message names the command to run
first:

- The store keeps its product label but lacks its control plane, for example after
  someone removed the files under `.firecube/` except `product.json`. The message is
  `The store of product MY_PRODUCT has no control plane. Run firecube adopt first.`
  Run `firecube adopt`.
- The store holds Zarr v3 and Zarr v2 metadata together. Finish the interrupted
  `firecube zarr upgrade`.
- The root attribute differs from the version. See
  [Match The Version Attribute](#match-the-version-attribute).

Other problems stop the dry run with an error and no list. Examples are a
destination that exists, a claim that another process holds, and a version that
the storage cannot hold.

A zip artifact for a Zarr v2 product also stops the dry run with an error:

```text
Error: No Zarr v3 root metadata found at file:///data/products/MY_PRODUCT.zarr
```

A zip artifact holds a Zarr v3 store only. Run `firecube zarr upgrade` on the
product. Or name a directory in `--output`, which accepts a Zarr v2 product. A run
without `--dry-run` names both remedies in its refusal.

## Create A Copied Release

`release create` changes the store. On a terminal, the command asks for
confirmation. Off a terminal, the command exits 2 and writes nothing until you add
`--yes-i-really-mean-it`.

`--output` takes one of two forms:

- A `file://` URI that ends in `.zip` writes one zip file. A zip file is always
  local. A remote URI that ends in `.zip` is refused with exit 2.
- Any other `file://` or `s3://` URI writes a plain Zarr store. Name a directory
  or a prefix.

Choose a destination where nothing exists. Do not overlap the product. A zip
artifact needs a Zarr v3 product.

```bash
firecube release create 2.0.0 \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --output "file:///data/releases/MY_PRODUCT-2.0.0.zip" \
  --note "units fixed" \
  --yes-i-really-mean-it
```

To write a Zarr store to S3, name a prefix:

```bash
firecube release create 2.1.0 \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --output "s3://my-bucket/releases/MY_PRODUCT/2.1.0/" \
  --yes-i-really-mean-it
```

The run takes the exclusive maintenance claim. It records itself as started, and
the record names `--output` as `artifact`. It takes a snapshot and an inventory,
writes the artifact and verifies it against the inventory. Only then does it write
the release record and make the release current. Expected output:

```text
snapshot 6071b204800edd1a…
inventory 32ffcef45cf65a7c… lists 49 objects
artifact file:///data/releases/MY_PRODUCT-2.0.0.zip holds 52 objects, checked; 65661 bytes
recorded release '2.0.0' at snapshot 6071b204800edd1a…
release '2.0.0' is current
release '2.0.0' created in run release-b07646db-…
Release:      2.0.0
Created:      2026-11-11T16:23:36+00:00
Kind:         copied
Snapshot:     6071b204800edd1a…
Inventory:    32ffcef45cf65a7c…
Artifact:     file:///data/releases/MY_PRODUCT-2.0.0.zip
Run:          release-b07646db-…
Note:         units fixed
Metadata revisions: 0
```

With `-f json`, the progress lines go to stderr. Stdout holds the keys `outcome`,
`run_id` and `release`. The outcome is `created`, `resumed` or
`already-current`.

The zip writer stores each entry uncompressed. It reads each object whole, so the
memory use equals the size of the largest object. The zip file is a full backup.
For an incremental backup, see [Create Archives](../archive/create.md).

Firecube does not make an artifact immutable. It sets no marker and refuses no
writer. A changed artifact no longer equals its inventory, and `release verify`
reports the change.

## Retain As Object Versions

This option is experimental. Firecube tested it against a mock S3 server only.
Run `release verify` on your store after the first release.

`--retain-versions` records the version identifier of every object of the cube
and copies no bytes. The release then names the exact bytes of that moment, as
long as the bucket keeps those versions.

```bash
firecube release create 3.0.0 \
  --target "s3://my-bucket/products/MY_PRODUCT.zarr" \
  --storage-driver fsspec \
  --retain-versions \
  --yes-i-really-mean-it
```

The option has these requirements. Firecube verifies them before it writes
anything:

- The product is on S3 and you use `--storage-driver fsspec`. The `obstore` driver
  cannot list object versions, so it is refused.
- The bucket has versioning enabled. A bucket with versioning `suspended` or
  `absent` is refused.
- No enabled lifecycle rule of the bucket has `NoncurrentVersionExpiration` and a
  prefix that overlaps the product prefix. A rule with a tag filter or a size
  filter and no prefix overlaps. The refusal names the id of the rule. Disable the
  rule or limit it to another prefix.
- Firecube can read the lifecycle of the bucket. If it cannot, the refusal names
  the permission `s3:GetLifecycleConfiguration`. Grant it, then run the command
  again.
- Every current object has a version identifier. An object that was written before
  you enabled versioning has none. The refusal names the count and the first key.
  Copy each such object over itself, then run the command again.

Expected output ends with these lines:

```text
inventory 467f223e232b3325… pins 12 object versions and 0 delete markers
recorded release '3.0.0' at snapshot 3ca4d63c0d636f82…
release '3.0.0' is current
```

A refusal for a lifecycle rule resembles:

```text
Error: The lifecycle rule 'expire-noncurrent-rule-7' of the bucket of s3://my-bucket/products/MY_PRODUCT.zarr expires noncurrent versions, so the versions --retain-versions pins would be deleted. Disable the rule or limit it to another prefix, then run again.
```

A refusal for a lifecycle that Firecube cannot read resembles:

```text
Error: The lifecycle of the bucket of s3://my-bucket/products/MY_PRODUCT.zarr cannot be read, so --retain-versions cannot tell whether it expires the pinned versions. Grant s3:GetLifecycleConfiguration on the bucket, then run again.
```

The release records the versioning state of the bucket and its lifecycle
configuration. Keep versioning enabled for as long as you rely on the release.
Do not add a rule that expires noncurrent versions of the product. Such a rule
destroys the bytes that the release pins. `release verify` reports the versioning
as `changed` when it differs from the record. It reports the lifecycle as
`changed` only when it cannot read the lifecycle, or when a rule now expires
noncurrent versions of the product.

The lifecycle test looks at the expiry of noncurrent versions only. It does not
detect a rule that moves versions to an archive storage class such as `GLACIER`.
Do not add such a rule for the prefix of the product.

The listing of versions is not atomic on any backend. The inventory is coherent
only while every writer of the product is stopped.

## Repeat Or Resume A Release

A version names one release and is used once. Firecube keeps the version as you
give it. These rules apply when the version already has a record:

- If the record names the same artifact and the metadata still equals its
  snapshot, the command prints `release '2.0.0' is current already`. It exits 0
  and writes nothing.
- If the record is the newest one but the release is not current, the command
  makes it current. It first verifies the artifact against the inventory. For a
  pinned release, it first verifies every pin and the bucket versioning against
  the record. It also verifies that no rule of the lifecycle expires the pinned
  versions.
- If a newer release exists, the command is refused. The current release never
  moves back.
- If the record is copied and the command names another artifact or none, the
  command is refused. Repeat the same `--output`.
- If the record is pinned, repeat `--retain-versions` and give no `--output`. The
  command then prints `release '3.0.0' is current already`.
- If the live metadata differs from the snapshot of the record, the command is
  refused and names the first differing paths.

In each refusal that names a changed artifact, a changed snapshot, a lost pin or
a newer release, choose another version. If the refusal says that no pinned
version is lost, the bucket settings changed. Restore the recorded versioning and
lifecycle of the bucket. Then run the release again. The refusal reads:

```text
Error: Release '2.0' is recorded, and no pinned version is lost, but the bucket changed: versioning unchanged, lifecycle changed. Restore the recorded versioning and lifecycle of the bucket, then run the release again.
```

If a pinned version is lost, the refusal reads:

```text
Error: Release '2.0' is recorded, and its version pins do not hold: 3 of 25 pinned versions lost, bucket versioning unchanged, lifecycle unchanged. A record is never rewritten, so it is not made current; choose another version.
```

If a run fails after it wrote the artifact and before it wrote the record, the run
removes the artifact. It does so only when a fresh read shows that no record of
the version exists. Otherwise it keeps the artifact and warns. Run the same
command again to finish the release.

### Recover A Killed Run

If you press Ctrl-C while the command works, it exits 130. Firecube records the
run as `failed` and releases the claim. An interrupt during the final release
can leave the run `complete` with exit 130. Read the status of the run with
`chunks runs list` and the claims with `chunks claims list`. If the run is
`failed`, run the command again. The rerun needs no abandon.

A process that is killed outright leaves the claim in place. The run recorded
itself as started before its first write, so `chunks runs abandon` releases the
claim. The next `release create` is refused and names the run:

```text
Error: Cannot run release_create for product MY_PRODUCT: active write claim(s) exist: MY_PRODUCT:maintenance:exclusive (owner=release-…); non-terminal or unreadable run(s) exist: release-… (status=started).
If no process of release-… is running, clear the claim MY_PRODUCT:maintenance:exclusive:
  firecube chunks claims clear --target file:///data/products/MY_PRODUCT.zarr --domain MY_PRODUCT:maintenance:exclusive --force
or abandon run release-… (status: started), which releases the claims it alone owns:
  firecube chunks runs abandon --target file:///data/products/MY_PRODUCT.zarr --run-id release-… --reason "<reason>"
```

To recover:

1. Make sure that no process of the run still runs.
2. List the runs. The killed run has the status `started`. A run with the status
   `damaged` is a different case. The filter `--status started` does not list it.
   See [Abandon A Damaged Run](../chunk-manager/abandon-damaged-run.md).

   ```bash
   firecube chunks runs list --target "file:///data/products/MY_PRODUCT.zarr"
   ```

3. Abandon the run:

   ```bash
   firecube chunks runs abandon \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --run-id release-… \
     --reason "killed" \
     --yes-i-really-mean-it
   ```

4. Find out whether the killed version has a release record:

   ```bash
   firecube release show 1.0 \
     --target "file:///data/products/MY_PRODUCT.zarr"
   ```

   The command exits 0 and prints the record, or it exits 1 with
   `product … has no release '1.0'`. `release list` shows the same fact.
5. If the version has no record, remove the partial artifact. Read the key
   `artifact` in the file `.firecube/runs/<run id>/events-00000.jsonl` of the
   product. Remove what exists at that path. For a zip artifact, look for the
   files `<zip path>.*.release-partial` and the directories
   `<zip path>.*.export-partial` beside it. Before you remove any of them, verify
   that no process writes to that destination now. For example, no `release create`
   and no `release export` to that output path runs. The pattern names a
   destination, not the killed run. A live writer loses its staging entry and
   fails. Then run `release create` again with the same `--output` or with a new
   one.
6. If the version has a record, keep the artifact. Do not remove it. Run
   `release create` again with the `--output` that the record names in `Artifact:`.
   The command resumes and makes the release current. A new `--output` is refused.
7. Run `release verify`. The command reports `intact`.

A kill before the current pointer is published leaves a record and a complete
artifact. `release list` then shows the release without the `*` mark. After the
rerun, it shows the mark. A rerun to another `--output` is refused:

```text
Error: Release '1.0' exists and records file:///data/releases/MY_PRODUCT-1.0.zip, not file:///data/releases/other.zip. A record is never rewritten, so choose another version.
```

Firecube never removes a partial artifact after a kill. A rerun to a path that
holds objects is refused, and nothing is written. For a store artifact, the
refusal resembles:

```text
Error: the destination file:///data/releases/MY_PRODUCT-2.0.0 is not empty: it holds 'zarr.json'
```

For a zip artifact, the refusal resembles:

```text
Error: Target file already exists: /data/releases/MY_PRODUCT-2.0.0.zip
```

A kill in the short window between the claim and the record of the start leaves a
claim that no run record names. `chunks runs abandon` cannot release it, and it
exits 1 with `Run '…' not found`. The next `release create` refuses with the line
`Cannot run release_create for product MY_PRODUCT: active write claim(s) exist.`
The refusal prints only the command that clears the claim, and no abandon
command. Add `--yes-i-really-mean-it` to that command when you run it
off a terminal:

```bash
firecube chunks claims clear \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --domain MY_PRODUCT:maintenance:exclusive \
  --force \
  --yes-i-really-mean-it
```

The sweep `chunks runs abandon --all-stale` skips a release run while the claim of
that run is fresh. A fresh claim has a recent heartbeat. The process of the run
may still be alive, or it may have died moments ago.
`chunks runs list` can still mark that run `stale`. To abandon it, wait until the
claim is stale. Or verify that the process is gone, and name the run with
`--run-id`.

If another process abandons a run while `release create` still works, the command
exits 1 and prints this message:

```text
Error: Run release-… of MY_PRODUCT was abandoned by another process, so this process records no outcome for it.
```

If the work of the command failed, its own exit code stands. The command then
warns `release run … failure not recorded`.

See [Recover Runs And Claims](../chunk-manager/recover.md).

## List And Show Releases

```bash
firecube release list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

The command prints one line per release, oldest first. A `*` marks the current
release:

```text
* 2.0.0  2026-11-11T16:23:36+00:00  kind=copied  snapshot=6071b204800edd1a…
```

A product with no release prints `No releases` and exits 0.

Show one release with its note and its metadata revisions:

```bash
firecube release show 2.0.0 \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Without a version, the command shows the current release. It exits 1 when the
release does not exist.

## Verify A Release

`release verify` verifies the artifact or the version pins of a release against its
inventory. It never reads the live cube. A change of the live metadata or of a
live chunk does not change the result.

```bash
firecube release verify 2.0.0 \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Without a version, the command verifies the current release. The command takes no
claim and writes nothing. It exits 0 when the release holds. It exits 1 when the
artifact is missing or differs, a pinned version is lost, a bucket setting
changed, or the release does not exist.

For a zip artifact, the output resembles:

```text
Release 2.0.0: intact
archive: present
checked: 52 objects
```

The `archive:` line is `present`, `missing` or `changed`. For a Zarr store
artifact, the line `artifact: intact` or `artifact: changed` replaces it. Below
the line, the command lists each key as `changed`, `lost` or `added`. A foreign
object in a store artifact appears as `added`.

For a pinned release, the output resembles:

```text
Release 3.0.0: intact
versioning: unchanged
lifecycle: unchanged
inventory: intact
checked: all
```

The `versioning:` line compares the versioning state of the bucket. The
`lifecycle:` line is `changed` only when the lifecycle cannot be read or a rule
now expires noncurrent versions of the product. The line `inventory: lost
N` lists the pinned versions that are gone or no longer objects. To test a random
subset of the versions, add `--sample N`. The option applies to a pinned release
only.

With `-f json`, the keys are `version`, `holds` and `objects`. The `objects`
object always holds `kind` and `holds`. The other keys appear when the
verification reports them: `archive`, `versioning`, `lifecycle`, `inventory`,
`lost`, `checked`, `checked_count`, `lost_keys`, `changed_keys` and `added_keys`.
The value of `kind` is `zip`, `store` or `s3-versions`.

For more cases, see [Verify A Release](verify-a-release.md).

## Compare Releases

`release diff` shows what differs between a release and the live cube, or between
two releases. It reads only. It takes no claim and hashes no data.

```bash
firecube release diff 2.0.0 \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

With a second version, the later side is that release:

```bash
firecube release diff 2.0.0 2.1.0 \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

The command exits 0 whether or not the sides differ. It exits 1 when a named
release does not exist. The output has four sections: the metadata documents, the
metadata revisions, the data extent and the data objects. Add `-f json` for these
keys:

- `before` and `after`. The value of `after` is `null` for the live cube.
- `metadata`, with `added`, `removed`, `changed`, `nodes`, `unparsed`, `before` and
  `after`.
- `metadata_revisions`, with the lists `added` and `removed`.
- `extent`, a list of arrays whose shape differs, with `path`, `before` and `after`.
- `objects`, with `added`, `removed` and `changed`, or `null`.
- `objects_not_compared`, the reason that `objects` is `null`, or `null`.

Firecube compares the data objects only when both sides carry an inventory of the
same kind. Two cases are not compared:

- The later side is the live cube. The text reads `the live cube has no inventory`.
- One release is copied and the other is pinned. The text reads `the two
  inventories record different kinds of object identity`.

Read these limits of the diff:

- The list of data objects includes keys under `.firecube/`.
- Between two pinned releases, an object that was rewritten with the same bytes
  reads as changed, because its version identifier is new.
- An array document that Firecube cannot parse counts as absent in the extent.

## Export A Pinned Release

`release export` copies the objects of a pinned release to a new artifact. It reads
each object at the version identifier that the release pins. An object that was
removed or overwritten since the release still exports its released bytes.

```bash
firecube release export 3.0.0 \
  --target "s3://my-bucket/products/MY_PRODUCT.zarr" \
  --output "file:///data/releases/MY_PRODUCT-3.0.0.zip"
```

`--output` takes the same two forms as `release create`. Expected output:

```text
release '3.0.0' pins its objects in inventory 467f223e232b3325…
artifact file:///data/releases/MY_PRODUCT-3.0.0.zip holds 15 objects, checked; 3268 bytes copied
Release:      3.0.0
Artifact:     file:///data/releases/MY_PRODUCT-3.0.0.zip
Objects:      15, checked
Bytes copied: 3268
```

With `-f json`, the keys are `version`, `artifact`, `objects` and `bytes_copied`.

The command hashes every object as it reads it. It verifies the artifact against
those digests before it exits 0. It writes nothing into the cube, takes no claim
and does not change the release record.

The command is refused in these cases:

- The release is copied. The refusal names its artifact, which holds the bytes
  already.
- Something exists at the destination.
- The driver cannot read an object by version.

If a pinned version is gone from the bucket, the export fails and removes the
objects that it wrote. A zip export copies the objects to a sibling directory
first, so it needs their space twice.

A product that you restore from the exported artifact is not an independent copy.
Its release still pins the version identifiers of the source. `release verify`
there reports the pins as lost, or refuses the driver.

## Read A Pinned Release From Python

`open_release_store(product, version)` in `firecube.operations` returns a read-only
Zarr store. Every read names the version identifier that the release pins. Take
the `Product` from `open_product`.

```python
import zarr
from firecube.operations import open_product, open_release_store

with open_product("s3://my-bucket/products/MY_PRODUCT.zarr", format="zarr") as product:
    store = open_release_store(product, "3.0.0")
    group = zarr.open_group(store=store, mode="r")
```

The store lists the payload objects of the release only. It does not list the
objects under `.firecube/`. A key that the release lacks reads as absent. A write
raises `PermissionError`. The store holds no claim, so you close nothing.

The function raises these errors:

- `ReleaseNotFoundError`: no such release.
- `ReleaseNotPinnedError`: the release is copied. The error has the attributes
  `version`, `kind` and `artifact`.
- `ReleaseRefusedError`: the storage driver cannot read an object by version.

To read a copied release, open its artifact. See
[Read A Release With Xarray](../archive/read-a-release-with-xarray.md).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Give exactly one of --output and --retain-versions.` (exit 2) | The command has both options or neither. | Give one option. |
| `Confirmation required: release create changes the store` (exit 2) | The run is off a terminal and has no `--yes-i-really-mean-it`. | Preview with `--dry-run`. Then add the flag. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. | Run `firecube adopt`. |
| `a zip artifact is a local file:// URI` (exit 2) | A remote URI ends in `.zip`. | Name a local file, or name a prefix for a Zarr store. |
| `the destination … is not empty` (store artifact) or `Target file already exists: …` (zip artifact) | Something exists at `--output`. | Choose a new path, or remove the old artifact. |
| `The root attribute … holds …, not the release version …` | The version attribute differs. | Write the version. See [Match The Version Attribute](#match-the-version-attribute). |
| `No Zarr v3 root metadata found at …` (dry run) or `is stored in Zarr v2, and a zip artifact holds a Zarr v3 store only` | A zip artifact is requested for a Zarr v2 product. | Run `firecube zarr upgrade`, or name a directory in `--output`. |
| `The store of product … has no control plane. Run firecube adopt first.` (exit 1) | The store keeps its product label but lacks its control plane. | Run `firecube adopt`. Run the command again. |
| `holds both Zarr v3 and v2 metadata` | An upgrade did not finish. | Run `firecube zarr upgrade` again. |
| `Release '…' exists and records …, not …` | The record names another artifact. | Choose another version. |
| `… was recorded after it` | A newer release exists. | Choose another version. |
| `exists and names snapshot …, and the store's metadata no longer matches it` | The metadata changed after the release. | Choose another version. |
| `Cannot run release_create for product …: active write claim(s) exist`, also on a dry run | Another run, or a killed run, holds the claim. | Follow [Recover A Killed Run](#recover-a-killed-run). |
| `--retain-versions needs an s3 product on the fsspec storage driver` | The product is not on S3, or the driver is `obstore`. | Use `--storage-driver fsspec` on an S3 product. |
| `has versioning absent` (or `suspended`) | The bucket does not keep versions. | Enable versioning. Run the command again. |
| `The lifecycle rule '…' of the bucket … expires noncurrent versions` | An enabled rule would remove the versions that the release pins. | Disable the rule or limit it to another prefix. Run the command again. |
| `The lifecycle of the bucket … cannot be read` | The credentials lack `s3:GetLifecycleConfiguration`. | Grant the permission. Run the command again. |
| `Release '…' is recorded, and its version pins do not hold` | A pinned version is lost. | Choose another version. |
| `Release '…' is recorded, and no pinned version is lost, but the bucket changed` | The versioning or the lifecycle of the bucket differs from the record. | Restore the recorded versioning and lifecycle. Run the command again. |
| `… current objects of … have no usable version id` | Objects were written before versioning. | Copy each object over itself. Run the command again. |
| `Release '…' is copied` (from `release export`) | The release has no pins. | Use its artifact. |
| `… is gone, so the object it pins is lost` | A pinned version no longer exists. | Restore the version, or use another release. |
| `release verify` exits 1 | The artifact or the pins differ from the inventory. | Read the listed keys. Restore the artifact from a copy. |
| A storage error, such as a full disk or a read-only store (exit 4) | The storage failed a read or a write. The command records a started run as `failed`. | Fix the storage. Run the command again. |
| `Aborted!` (exit 130) | You pressed Ctrl-C. During the work, the command records the run as `failed` and releases the claim. An interrupt during the final release can leave the run `complete`. | Read the status with `chunks runs list` and the claims with `chunks claims list`. If the run is `failed`, run the command again. See [Recover A Killed Run](#recover-a-killed-run). |

A version string has storage limits. Do not use a control character. On a local
file system, keep the record name within the name limit of the file system minus
21 bytes. On S3, keep the whole object key within 1024 bytes.

## Known Limits

- A process that is killed after the artifact is written and before the record is
  written leaves the artifact. Firecube removes nothing after a kill. A rerun
  refuses the occupied destination. Remove the artifact, or choose another path. See
  [Recover A Killed Run](#recover-a-killed-run).
- A process that is killed while it writes a zip artifact can leave the staging
  file `<zip path>.*.release-partial`. A killed `release export` to a zip file can
  also leave the staging directory `<zip path>.*.export-partial`. Firecube does not
  remove either one. Before you remove them by hand, verify that no process
  writes to that destination now. The pattern names a destination, not the killed
  run. A failed store artifact on local storage can leave empty directories.
- Do not run two exports to one store destination at the same time. They can
  remove keys of each other.
- A dry run of a new release hashes no object. It does not prove that the
  artifact will equal the inventory.
- A pinned release needs the bucket to keep the pinned versions. Firecube cannot
  prevent a deletion of a version.

## Next Steps

- **[Verify A Release](verify-a-release.md)**: verify a release against its inventory
- **[Snapshot Metadata](snapshot.md)**: pin the metadata, with or without an inventory
- **[Create Archives](../archive/create.md)**: write an incremental backup that starts from a release
- **[Restore Archives](../archive/restore.md)**: rebuild a product from an archive
- **[Rechunk A Zarr Product](../zarr-rechunk.md)**: a pinned release can pin the source of a rechunk
- **[Change Zarr Metadata](zarr-metadata.md)**: write the version attribute before a release
- **[Maintenance Operations](index.md)**: overview of the command groups
