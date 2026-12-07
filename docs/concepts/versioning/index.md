# Snapshots, Releases And Archives

Operators of a finished Zarr product read this page to learn how a snapshot, a release and an archive differ.

Firecube offers three ways to keep a finished Zarr product in a known state. A snapshot records the metadata documents. A release names a verified state. An archive packs the product into one file. All three work on Zarr products only.

## The Three Kinds

The table compares the kinds. A release has one of two kinds, copied or pinned, and the two kinds keep different things.

| Kind | Command | Chunk bytes | Digest inventory | Name | Exclusive maintenance claim |
|---|---|---|---|---|---|
| Snapshot | `snapshot take` | Not kept | Only with `--inventory` | A snapshot id | Not taken |
| Copied release | `release create --output` | Kept in the artifact | Always | A version that you choose | Taken |
| Pinned release | `release create --retain-versions` | Kept by the bucket | Version ids instead of digests | A version that you choose | Taken |
| Archive | `archive create` | Kept in the archive file | Always | A file path | Own claim, not exclusive |

The claim column is the only one that concerns other writers. [Exclusive Maintenance](../maintenance-runs.md) explains it.

## The Shared Inventory

A release and an archive each take a snapshot and a digest inventory. The inventory lists every object with its size and its digest. A snapshot takes an inventory only when you pass `--inventory`.

The figure shows the inventory as the part that the kinds share. A release and an archive always rely on one. A snapshot relies on one only with `--inventory`. Later archives hold only the difference between two inventories.

<figure markdown="span">
  ![A snapshot, a release and a zip archive share the inventory. A release and an archive always use it. A snapshot needs --inventory.](../../assets/images/firecube-versions-overview-light.svg#only-light){ width="820" loading=lazy }
  ![A snapshot, a release and a zip archive share the inventory. A release and an archive always use it. A snapshot needs --inventory.](../../assets/images/firecube-versions-overview-dark.svg#only-dark){ width="820" loading=lazy }
  <figcaption markdown="span">Each kind adds one thing. The inventory links them.</figcaption>
</figure>

The kinds also reuse each other. An incremental archive can start from a copied release in a local zip file. A rechunk reads a source that a snapshot with an inventory or a pinned release pins.

### Example: Snapshots That A Release And An Archive Took

The example uses the product of the learning path. On it, two `snapshot take` commands, the release `1.0.0` and one incremental archive ran. The command lists the snapshots of the product:

```bash
firecube snapshot list --target "file://${PWD}/out/cube.zarr"
```

The command exits with status 0. The trigger `release-create` marks the snapshot of the release. The trigger `archive-create` marks the snapshot of the archive:

```text
84505ceb7a057865e267c49e0f97220286bcfd75bdc0f86fbf1c9bb643a2ef79  2026-12-04T01:53:47+00:00  observation  cli  run=-
688c0a9a8e71d87a145344c497724aef99365b7b34598bdb51f725260c1f99a6  2026-12-04T01:53:48+00:00  observation  cli  run=-
d77f62f35d428972f692e498582b730a74387be951f02634c3c3d03efcc90cb4  2026-12-04T01:53:49+00:00  coherent  release-create  run=release-3f3d6106-caa0-4bae-bd2b-86e449e0c556
76c4d66086fb80441e76113d7fc3e4145d20aee3b16f0c0fc6650f956c4c5bb3  2026-12-04T01:53:49+00:00  observation  archive-create  run=-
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

## What's Next

- **Next concept:** [Metadata Snapshots](metadata-snapshots.md) explains what a snapshot holds and what it cannot restore.
- **Next concept:** [Inventories](inventories.md) explains the list that a release and an archive verify against.
- **Next concept:** [Releases](releases.md) explains how a copied release names a verified state.
- **Next concept:** [Archives](archives.md) explains what a zip archive holds and what a restore brings back.
- **Reference:** [Control-Plane Specification](../../reference/control-plane-spec.md#metadata-snapshots-metadata) specifies the records.
