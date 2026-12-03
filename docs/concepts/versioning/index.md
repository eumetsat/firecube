# Snapshots, Releases And Archives

Operators of a finished Zarr product read this page to learn how a snapshot, a release and an archive differ.

Firecube offers three ways to keep a finished Zarr product in a known state. A snapshot records the metadata documents. A release names a verified state. An archive packs the product into one file. All three work on Zarr products only.

## The Three Kinds

The table compares the kinds. A release has one of two kinds, copied or pinned, and the two kinds keep different things.

| | Snapshot | Copied release | Pinned release | Archive |
|---|---|---|---|---|
| Command | `snapshot take` | `release create --output` | `release create --retain-versions` | `archive create` |
| Chunk bytes | Not kept | Kept in the artifact | Kept by the bucket | Kept in the archive file |
| Digest inventory | Only with `--inventory` | Always | Version ids instead of digests | Always |
| Name | A snapshot id | A version that you choose | A version that you choose | A file path |
| Exclusive maintenance claim | Not taken | Taken | Taken | Own claim, not exclusive |

The claim row is the only one that concerns other writers. [Exclusive Maintenance](../maintenance-runs.md) explains it.

## The Shared Inventory

A release and an archive each take a snapshot and a digest inventory. The inventory lists every object with its size and its digest. A snapshot takes an inventory only when you pass `--inventory`.

The figure shows the inventory as the part that the kinds share. A release and an archive always rely on one. A snapshot relies on one only with `--inventory`. Later archives hold only the difference between two inventories.

<figure markdown="span">
  ![A snapshot, a release and a zip archive share the inventory. A release and an archive always rely on it. A snapshot relies on it only with --inventory. Later archives hold the difference of two inventories.](../../assets/images/firecube-versions-overview.svg){ width="820" loading=lazy }
  <figcaption markdown="span">Each kind adds one thing. The inventory links them.</figcaption>
</figure>

The kinds also reuse each other. An incremental archive can start from a copied release in a local zip file. A rechunk reads a source that a snapshot with an inventory or a pinned release pins.

### Example: Snapshots That A Release And An Archive Took

The example uses one product. On it, two `snapshot take` commands, the release `1.0.0` and one incremental archive ran. The command lists the snapshots of the product:

```bash
firecube snapshot list --target file:///tmp/vr/MY_PRODUCT.zarr
```

The command exits with status 0. The trigger `release-create` marks the snapshot of the release. The trigger `archive-create` marks the snapshot of the archive:

```text
8be76bc90cb2d6083b868c3f229cbb4e1fe170fe0edf2d89805fd1b51c276125  2026-12-03T15:18:11+00:00  observation  cli  run=-
8642a53b403c4d7dd53e6346506820a7cf8dddc87d865fd2b8892f2e2d47af72  2026-12-03T15:18:12+00:00  observation  cli  run=-
ca811fff92713447ea1007a6756268d97851aadb1d93718b6d18b47d1dc3d924  2026-12-03T15:18:13+00:00  coherent  release-create  run=release-cdf56f21-bc3a-465a-bcff-0b6ebb885037
159a7959eda487b756c6da5f18e71ac551e617aaf3f4d74520cc380d32dee017  2026-12-03T15:18:13+00:00  observation  archive-create  run=-
```

## Choosing A Kind

Choose by the question that you need to answer later.

| You need to | Use |
|---|---|
| Undo a change of the metadata | A snapshot |
| Show later that no byte changed | A release |
| Keep the bytes without a copy, on a versioned S3 bucket | A pinned release |
| Move or back up the product as one file | An archive |
| Detect a change of a source during a rechunk | A snapshot with an inventory, or a pinned release |

!!! note "Limits"
    Firecube does not stop a process outside Firecube. Stop every writer of the product before you take a snapshot with an inventory, create a release or create an archive.

    All three kinds work on Zarr products only.

## Next Steps

- **Next concept:** [Metadata Snapshots](metadata-snapshots.md) explains what a snapshot holds and what it cannot restore.
- **Next concept:** [Digest Inventories](digest-inventories.md) explains the list that a release and an archive verify against.
- **Next concept:** [Releases](releases.md) explains how a copied release names a verified state.
- **Next concept:** [Archives](archives.md) explains what a zip archive holds and what a restore brings back.
- **Reference:** [Control-Plane Specification](../../reference/control-plane-spec.md#metadata-snapshots-metadata) specifies the records.
