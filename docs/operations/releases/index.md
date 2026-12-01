# Releases

This page is for operators who name one state of a finished product, keep its bytes and later verify that the state still holds.

## What A Release Is

A release names one state of the cube. It binds a version name to three things:

- the snapshot of the metadata
- the metadata revisions that the cube applied up to then
- an inventory of the objects of the cube

The inventory lists every object with its size. It also lists the digest of the object or its version identifier.

## The Two Kinds

A release is copied or pinned. You choose the kind with one of two options of `firecube release create`.

| | Copied release | Pinned release |
|---|---|---|
| Option | `--output <uri>` | `--retain-versions` |
| What Firecube keeps | The objects, in one zip file or in a Zarr store | The version identifier of each object |
| Bytes copied | All of them | None |
| Where the cube lives | Local disk or S3 | A versioned S3 bucket, with the `fsspec` driver |
| Status | Supported | Experimental |

Give exactly one of the two options. A release with neither does not exist.

## What A Release Writes

`release create` adds files under `.firecube/` in the cube. It changes no Zarr document and no chunk. The files are:

- the snapshot of the metadata documents
- the inventory
- the release record
- the pointer to the current release, `releases/refs/current.json`
- the record of the run
- the claim guard file, `claims/.firecube-claims.lock`

A copied release also writes the artifact at the destination that you name. The artifact holds the objects of the inventory, the release record and the inventory file. It also holds a pointer that names the release as current. When you open or restore the artifact, it shows its own release as current.

A release record never changes after Firecube writes it. The cube can take new data after a release. The release keeps its own snapshot and inventory.

## How A Release Differs From A Snapshot And An Archive

A release builds on a snapshot and can add an archive of the bytes. The table shows the difference.

| | Snapshot | Release | Archive |
|---|---|---|---|
| Command | `firecube snapshot take` | `firecube release create` | `firecube archive create` |
| Name | A snapshot identifier | A version name that you choose | A file path |
| Chunk bytes | None | In the artifact of a copied release only | In the file |
| Page | [Snapshot Metadata](../zarr/snapshots/index.md) | [Create A Release](create.md) | [Archive Operations](../archive/index.md) |

See [Zip Archive](../../concepts/output-formats/zip-archive.md#how-an-archive-differs-from-a-release-and-a-snapshot) for the explanation. An incremental archive can start from a release that you copied to a local `.zip` file with `--since`.

## Actions

The table lists the actions in the order that a reader meets them.

| Action | Command | Page |
|---|---|---|
| Create a release | `firecube release create` | [Create A Release](create.md) |
| List and show releases | `firecube release list`, `firecube release show` | [List And Show Releases](list-and-show.md) |
| Verify a release | `firecube release verify` | [Verify A Release](verify.md) |
| Compare releases | `firecube release diff` | [Compare Releases](compare.md) |
| Export a pinned release | `firecube release export` | [Export A Pinned Release](export.md) |
| Read a pinned release from Python | `product.release.open_store(version)` | [Read A Pinned Release From Python](read-a-pinned-release.md) |
| Read a copied release or a backup with xarray | `firecube archive info`, `firecube archive restore` | [Read A Release With Xarray](../archive/read-a-release-with-xarray.md) |

Only `release create` changes the store of the cube. `release export` writes a new artifact and nothing else. The other `firecube release` subcommands read only and take no claim.

## Recover After A Kill

If a kill stops `release create`, sweep the claim and the run first. Follow [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run). Then follow [Inspect The Release After A Kill](create.md#inspect-the-release-after-a-kill).

## Next Steps

- **[Create A Release](create.md)**: build a release and read its limits
- **[Maintenance Operations](../maintenance/index.md)**: claim, dry-run and confirmation rules that `release create` follows
- **[Snapshot Metadata](../zarr/snapshots/take.md)**: pin the metadata, with or without an inventory
- **[Archive Operations](../archive/index.md)**: write a portable `.zip` file of a product
