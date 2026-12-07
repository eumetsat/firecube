# Zarr v2 To v3 Migration

Operators who plan an upgrade learn here what `firecube zarr upgrade` changes and what it keeps. After this page, you can say which files an upgrade touches and why the data writers refuse a v2 store.

Firecube ingestion writes Zarr v3 only. A Zarr v2 store from another tool needs one in-place metadata conversion before the data writers accept it.

The figure shows the files of a small store before and after the upgrade. Look at the chunk files `0.0` to `1.1`: they stay where they are, and the metadata files change.

<figure markdown="span">
  ![A v2 store file tree before and after the upgrade. Five metadata files become two zarr.json files. The four chunk files stay.](../../assets/images/firecube-v2-to-v3-tree-light.svg#only-light){ width="860" }
  ![A v2 store file tree before and after the upgrade. Five metadata files become two zarr.json files. The four chunk files stay.](../../assets/images/firecube-v2-to-v3-tree-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">The upgrade replaces metadata documents. It writes no chunk and moves no chunk.</figcaption>
</figure>

## Documents That Change

A Zarr v2 store describes each node in separate documents: `.zgroup`, `.zarray` and `.zattrs`. A Zarr v3 store describes each node in one `zarr.json`. The upgrade writes one `zarr.json` for each v2 node. It then deletes the v2 documents. A v3 reader sees the same values.

The example is the dry run on a v2 store with one array, `temperature`, of 4 chunks and a consolidated `.zmetadata`. The store records a product label. A dry run writes nothing:

```bash
firecube zarr upgrade --target "file://${PWD}/out/v2.zarr" --dry-run
```

```text
write temperature/zarr.json
write zarr.json
delete temperature/.zattrs
delete temperature/.zarray
delete .zmetadata
delete .zattrs
delete .zgroup
would write 2 v3 documents, compare the v2 and v3 views, then delete 5 v2 documents; nothing is written
```

Look at the `write` and `delete` lines. Two documents appear and five disappear. No line names a chunk.

## The Chunk Keys

The new documents use the v2 chunk key encoding, so the chunks keep their names. This choice has three consequences:

- The write cost is one write for each document. The comparison adds the read of every chunk.
- An interrupt never leaves a chunk half moved.
- A rerun after an interrupt writes only the documents that are missing.

## The Consolidated Image

A v2 root can hold a `.zmetadata`. The upgrade turns it into the consolidated image in the root `zarr.json`. If the v2 root holds none, the upgrade builds none. After the upgrade, the image follows the rules in [Zarr Metadata](zarr-metadata.md).

## The Refusal Of A v2 Store

Every data writer accepts Zarr v3 stores only. A data writer refuses a v2 store before it writes. The refusal exits 2 and names `firecube zarr upgrade`. These commands are data writers:

- `firecube ingest`
- `firecube zarr preallocate` and `firecube zarr slots`
- `firecube zarr multires` and `firecube zarr consolidate-time-coord`

A store that holds both formats is refused too. That state exists while an upgrade is unfinished. The command that finishes the upgrade is the command that started it.

## The Comparison Before The Deletion

The deletion of the v2 documents is the only step that destroys information. The upgrade first reads every chunk through both views and compares the values bit for bit. If the views differ, it deletes the v3 documents that it wrote. The store is then the v2 store again.

The upgrade takes the snapshot `upgrade-before` before its first write. The snapshot holds the v2 metadata documents. The chunk data stays in the store. [Metadata Snapshots](../versioning/metadata-snapshots.md) explains the snapshot.

## The Arrays The Upgrade Refuses

Some v2 arrays have no v3 form that reads the same. The upgrade lists each one and refuses with exit 2. Examples are an array with the memory order `F` and a codec outside the supported list.

An array with a null v2 fill value and a missing chunk is a second case. A v3 reader would read the missing chunk as the v3 fill value. The upgrade refuses the array until every chunk exists.

!!! note "Limits"
    A refusal acts when a writer starts. It does not stop a writer that already runs, and the upgrade does not stop it either.

## What's Next

- **Task:** [Run The Upgrade](../../operations/zarr/upgrade/run.md) previews, runs and checks the upgrade.
- **Task:** [Resume An Interrupted Upgrade](../../operations/zarr/upgrade/resume.md) finishes a run that stopped.
- **Task:** [Adopt A Foreign Store](../../operations/zarr/adopt-a-foreign-store.md) records the label that the upgrade needs.
- **Next concept:** [Zarr Metadata](zarr-metadata.md) explains what happens to the image after the upgrade.
