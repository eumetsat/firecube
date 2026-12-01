# Zip Archive

This page is for operators who package a finished Zarr product as one file. After it, you understand what a zip archive holds and why zip is the default archive format. You also know how an archive differs from a release and a snapshot, and what a restore recreates.

## What A Zip Archive Is

A zip archive is a single `.zip` file that holds the objects of a Zarr product. Zarr can read a full archive alone with `zarr.storage.ZipStore`. An incremental archive needs its chain restored first, because it holds only the changed objects and the metadata. The archive must be a local file.

Firecube writes the archive once. It builds the file under a temporary name, closes it, verifies it and then publishes it under its name. A publication without overwrite never replaces an archive that appeared meanwhile.

If the product has a control plane, Firecube first takes a snapshot and a digest inventory of the product. A full archive holds exactly the objects of that inventory. An incremental archive holds the changed objects. Each archive also holds the marker `firecube-archive.json`. The marker names the mode, the predecessor, the inventory, the metadata manifest and the deleted keys. The claims of the product are never archived.

## Why Zip Is The Default

A zip archive stores the Zarr objects byte for byte. A restore therefore preserves the Zarr payload and metadata of the source. The product roots are not identical, because a restore skips derived and control files and records a run.

A zip archive keeps the history of the product. The runs, the metadata snapshots and the release records come back with the data. It can also be incremental. An incremental archive holds only what changed since an earlier archive, and a restore applies the chain.

The Tensogram format has none of these properties. It encodes the arrays in its own way, so a restore differs from the source. It restores neither snapshots nor releases. It is never incremental. Version v0.2.0 ends the creation of `.tgm` archives. [Tensogram](tensogram.md) explains when to keep an existing one.

## How An Archive Differs From A Release And A Snapshot

A snapshot, a release and an archive each answer a different question.

- A snapshot holds the metadata documents of the product at one moment. It holds no chunk bytes.
- A release adds a version name that you choose and an inventory of every object. It adds the bytes only if you copy the release.
- An archive is a file at a path. It holds the bytes of the product and is the unit that you move or restore.

An archive does not replace a release. A release copied to a local `.zip` file is also a full backup. An incremental archive can start from such a release.

[How A Release Differs From A Snapshot And An Archive](../../operations/releases/index.md#how-a-release-differs-from-a-snapshot-and-an-archive) lists the commands and pages of the three.

## What A Restore Recreates

A restore writes the archive into a local target. It recreates the Zarr documents, the chunk bytes and the control-plane records of the archive. It sets the layout of the control plane to match the restored records.

A restore leaves four kinds of entry out. These are the attempt markers, the checkpoint, the guard files and `schema.json`. No process of the target runs an archived attempt. Firecube folds the checkpoint again from the restored ledger. Firecube never replaces a guard file.

The restored product takes the label that the archive records. It also records the restore itself as a run. For an incremental archive, a restore follows the markers down to the full archive. It tests the whole chain before it writes.

## Next Steps

- **[Archive Operations](../../operations/archive/index.md)**: create, inspect, validate and restore archives
- **[Back Up A Product With Incremental Backups](../../operations/archive/incremental-backups.md)**: keep a chain of archives
- **[Tensogram](tensogram.md)**: the deprecated archive format
- **[Product Label](../product-label.md)**: the label that a restore takes from the archive
