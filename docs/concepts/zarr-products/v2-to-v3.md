# What Changes When A Store Moves From v2 To v3

Operators who plan an upgrade read this page to learn what `firecube zarr upgrade` changes and what it keeps. It also explains why the data writers refuse a v2 store.

## What Changes

A Zarr v2 store describes each node in separate documents. These are `.zgroup`, `.zarray` and `.zattrs`. A Zarr v3 store describes each node in one `zarr.json`. The upgrade builds one `zarr.json` for each v2 node from the v2 documents. It then deletes the v2 documents.

The upgrade changes metadata documents and nothing else. It writes no chunk and moves no chunk. A reader that opens the store with a v3 reader sees the same values.

## What Stays

The new documents use the v2 chunk key encoding. The chunks keep the names that they had. In the example of [Run The Upgrade](../../operations/zarr/upgrade/run.md), the keys `0.0`, `0.1`, `1.0` and `1.1` stay where they are.

This choice has three consequences:

- The write cost is one write for each document. The comparison adds the read of every chunk.
- An interrupt never leaves a chunk half moved.
- A rerun after an interrupt writes only the documents that are missing.

A Zarr metadata revision that ran before the upgrade stays applied. If you rerun the same `zarr metadata apply` command with the same options, it reports `already applied` and writes nothing. If you edit a document by hand after the upgrade, `zarr metadata apply` still refuses it. See [Run A Metadata Revision Again](../../operations/zarr/apply-a-metadata-revision.md#run-a-metadata-revision-again).

## The Consolidated Image

A v2 root can hold a `.zmetadata`. The upgrade turns it into the consolidated image in the root `zarr.json`. If the v2 root holds none, the upgrade builds no image.

After the upgrade, the image follows the rules of any other image. [Consolidated Metadata](consolidated-metadata.md) explains what the image is and why it can go stale.

## Why The Data Writers Refuse A v2 Store

Every data writer writes Zarr v3 stores only. Firecube cannot append to a v2 store. The writers refuse a v2 store before any write, so nothing is half written. The refusal names `firecube zarr upgrade` as the way forward.

A store that holds both formats is refused for the same reason. This state exists while an upgrade is unfinished. The comparison of the upgrade assumes that no writer changes a chunk while it runs. A writer that started on such a store could break that assumption. The command that finishes the upgrade is the same command that started it.

The refusal does not stop a writer that already runs. The upgrade does not stop it either. The command list and the exceptions are in [What The Data Writers Refuse](../../operations/zarr/upgrade/index.md#what-the-data-writers-refuse).

## Why The Upgrade Compares Before It Deletes

The deletion of the v2 documents is the only step that destroys information. The upgrade therefore reads every chunk through both views and compares the values bit for bit first. If the views differ, it deletes the v3 documents that it wrote. The store is then the v2 store again.

The upgrade takes the snapshot `upgrade-before` before its first write. The snapshot holds the v2 documents and no chunk bytes. It records what the store looked like. It is not a backup of the data. See [Snapshots](../../operations/zarr/snapshots/index.md).

## Why The Upgrade Refuses Some Arrays

Some v2 arrays have no v3 form that reads the same. The upgrade refuses them and lists each one. Examples are an array with the memory order `F` and a codec outside the supported list.

An array with a null v2 fill value and a missing chunk is a second case. The dtype does not matter. A v3 reader would read the missing chunk as the v3 fill value. The upgrade refuses the array until every chunk exists. The messages and the recovery are in [Run The Upgrade](../../operations/zarr/upgrade/run.md#failure-recovery).

## Next Steps

- **[Upgrade A Zarr v2 Store To v3](../../operations/zarr/upgrade/index.md)**: what the command does and which writers it unblocks
- **[Run The Upgrade](../../operations/zarr/upgrade/run.md)**: preview, run and check the upgrade
- **[Resume An Interrupted Upgrade](../../operations/zarr/upgrade/resume.md)**: finish a run that stopped
