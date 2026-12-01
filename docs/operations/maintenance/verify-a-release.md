# Verify A Release

Use `firecube release verify` to find out whether the artifact or the version pins
of a release still equal the inventory of the release.

The command reads the artifact of a copied release, or the bucket versions of a
pinned release. It never reads the live cube. A change of the live metadata or of
a live chunk does not change the result. To see what changed in the live cube
since a release, see
[Compare Releases](create-a-release.md#compare-releases).

## Prerequisites

- Make sure that the release exists. Run `firecube release list`. See
  [List And Show Releases](create-a-release.md#list-and-show-releases).
- Make sure that you can read the artifact. For a pinned release, use an S3
  product and `--storage-driver fsspec`.

## Verify The Release

```bash
firecube release verify 1.0.0 \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Without a version, the command verifies the current release. The command takes no
claim and writes nothing.

For a copied release, the command hashes every object of the artifact. The run
time follows the size of the artifact. For a pinned release, the command sends
one HEAD request for each pinned version.

The command exits 0 when the release holds. It exits 1 when the artifact is
missing or differs, a pinned version is lost, or a bucket setting changed. It also
exits 1 when the release does not exist. It exits 2 when the store records no
product label.

## Read The Result

The first line names the release and says `intact` or `does not hold`. The other
lines depend on the kind of the release.

### A Zip Artifact

```text
Release 1.0.0: intact
archive: present
checked: 23 objects
```

The `archive:` line has one of three values:

- `present`: the file exists and holds what the inventory records.
- `missing`: no file exists at the path that the release records.
- `changed`: the file exists, and an object differs, is absent or is extra. The
  value also appears when the marker entry `firecube-archive.json` differs from
  the one that the release expects. It also appears for a file that is not a
  readable zip file.

Below `archive: changed`, the command lists each key as `changed`, `lost` or
`added`:

```text
Release 1.0.0: does not hold
archive: changed
  changed: t/c/0/0
checked: 23 objects
```

A missing file prints no key lines and no `checked:` line. A file that is not a
readable zip file prints `archive: changed` with no key lines and no `checked:`
line.

### A Zarr Store Artifact

```text
Release 1.1.0: intact
artifact: intact
checked: 29 objects
```

The `artifact:` line is `intact` or `changed`. The command lists the whole store,
also the objects that Firecube hides from a normal listing. An object that the
inventory does not list is a foreign object. The command reports it as `added`
and sets the line to `changed`:

```text
Release 1.1.0: does not hold
artifact: changed
  changed: t/c/0/0
  added: foreign.bin
  lost: x/c/0
checked: 29 objects
```

### A Pinned Release

```text
Release 3.0.0: intact
versioning: unchanged
lifecycle: unchanged
inventory: intact
checked: all
```

- `versioning:` is `changed` when the versioning state of the bucket differs from
  the state that the release recorded.
- `lifecycle:` is `changed` only when the command cannot read the lifecycle of the
  bucket, or when a rule now expires noncurrent versions of the product. The
  command does not compare the lifecycle with the recorded one. It does not detect
  a rule that moves versions to an archive storage class such as `GLACIER`.
- `inventory:` is `lost N` when N pinned versions are gone, are delete markers,
  have another size or cannot be reached. The command lists each lost key as
  `  lost: <key>`.
- `checked:` is `all` or `sample N`.

## Test A Sample

On a large pinned release, the HEAD requests take time and cost requests. Add
`--sample` to test a random subset of the versions:

```bash
firecube release verify 3.0.0 \
  --target "s3://my-bucket/products/MY_PRODUCT.zarr" \
  --storage-driver fsspec \
  --sample 100
```

The line `checked: sample 100` shows that the command tested a subset. A sample
that is not smaller than the number of versions tests all of them and prints
`checked: all`. A sample does not prove that every version exists. The option
applies to a pinned release only. For a copied release, the command ignores it.

## Read The Result As JSON

Add `-f json` for a machine-readable result. The top-level keys are `version`,
`holds` and `objects`. The `objects` object always holds `kind` and `holds`.
The `kind` is `zip`, `store` or `s3-versions`.

```json
{
  "holds": false,
  "objects": {
    "archive": "changed",
    "changed_keys": ["t/c/0/0"],
    "checked": "all",
    "checked_count": 23,
    "holds": false,
    "kind": "zip",
    "lost": 0
  },
  "version": "1.0.0"
}
```

The other keys of `objects` appear when the verification reports them: `archive`,
`versioning`, `lifecycle`, `inventory`, `lost`, `checked`, `checked_count`,
`lost_keys`, `changed_keys` and `added_keys`. The key lists appear only when they
are not empty. For a missing zip file, the object holds `archive`, `kind` and
`holds`. The keys `versioning` and `lifecycle` appear for a pinned release only.
Each holds `changed` or `unchanged`. The key `versioning` is `changed` when the
versioning of the bucket differs from the recorded state. The key `lifecycle` is
`changed` under the rule of the `lifecycle:` line. The key `inventory`
holds `intact` or `lost` for a pinned release, and `intact` or `changed` for a store
artifact.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `archive: missing` and exit 1 | No file exists at the path of the zip artifact. | Put the file back at the path in `Artifact:` of `release show`. If you lost the file, create a new release. |
| `archive: changed` and exit 1 | The zip file differs from the inventory. | Read the listed keys. Replace the file with a good copy. Do not restore from the changed file. |
| `artifact: changed` and exit 1 | An object of the store artifact differs, is absent or is extra. | Read the listed keys. Restore the store from a good copy, or delete the foreign object. |
| `versioning: changed` and exit 1 | The versioning state of the bucket is not the recorded one. | Enable versioning again. If the change is intended, create a new release. |
| `lifecycle: changed` and exit 1 | The lifecycle of the bucket cannot be read, or a rule now expires noncurrent versions of the product. | Grant `s3:GetLifecycleConfiguration`, or delete the rule that expires the pinned versions. Do not keep such a rule: the pinned versions are at risk. |
| `inventory: lost N` and exit 1, and the version exists | The request for a pinned version failed, for example for lack of access or a network fault. | Read the `lost:` keys. Restore the access. Run the command again. |
| `inventory: lost N` and exit 1, and the version is deleted | A person or a lifecycle rule deleted the pinned version for good. | Follow [Replace A Deleted Version](#replace-a-deleted-version). |
| `A pinned release needs an s3 product on the fsspec storage driver` (exit 1) | The release pins object versions, and the command used the `obstore` driver. | Run the command with `--storage-driver fsspec`. |
| `product … has no release '…'` or `has no current release` | The version does not exist, or the product has no release. | Run `firecube release list`. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no product label. | Run `firecube adopt`. See [Adopt A Foreign Store](adopt-a-foreign-store.md). |

## Replace A Deleted Version

Copying the bytes of a deleted version back into the bucket does not repair the
release. The bucket gives the copy a new version identifier. The release pins the
old identifier, so `release verify` still prints `inventory: lost N`.

The release no longer holds those bytes. To keep the data, recover the bytes from
a copy and write them to the same key. Then create a new release over the
recovered objects. Give the new release a new version:

```bash
firecube release create 3.1.0 \
  --target "s3://my-bucket/products/MY_PRODUCT.zarr" \
  --storage-driver fsspec \
  --retain-versions \
  --yes-i-really-mean-it
```

Verify the new release:

```bash
firecube release verify 3.1.0 \
  --target "s3://my-bucket/products/MY_PRODUCT.zarr" \
  --storage-driver fsspec
```

The old release stays in the record and keeps failing. See
[Retain As Object Versions](create-a-release.md#retain-as-object-versions) for the
requirements of the command. To stop the loss in future, delete any lifecycle rule
that expires old versions, or run `release export` before the rule acts. See
[Export A Pinned Release](create-a-release.md#export-a-pinned-release).

## Next Steps

- **[Create A Release](create-a-release.md)**: build a release and read its limits
- **[Export A Pinned Release](create-a-release.md#export-a-pinned-release)**: copy the bytes of a pinned release before a bucket rule destroys them
- **[Maintenance Operations](index.md)**: overview of the command groups
