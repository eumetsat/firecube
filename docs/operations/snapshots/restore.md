# Restore A Snapshot

Operators use `firecube snapshot restore` to put the Zarr metadata documents of a snapshot back onto a product. After this page, you can preview a restore, run it and recover from an interrupt.

A typical use is the undo of a metadata revision. Restore the snapshot that the run of the metadata revision took before it wrote.

## Prerequisites

Meet the [shared prerequisites](index.md#prerequisites). Stop every writer of the product first.

## Written Documents

The command writes only Zarr documents outside `.firecube/`. It writes a document only if its bytes differ from the bytes in the snapshot. It removes a `.zattrs` or `.zmetadata` that the snapshot lacks, in a node that both hold.

The command writes no chunk. It writes no control-plane document. It writes no `firecube_last_modifier` stamp on the root.

A restore keeps the bytes of a consolidated image from the snapshot. It rebuilds an image that is stale. See [Know The Limits](#know-the-limits).

## Preview A Restore

Add `--dry-run`. The command lists the documents that it would write and remove. It takes no claim and writes nothing.

The dry run goes through the same admission as the real run. A held claim, an unfinished run or a damaged run refuses it with exit 1. The message names the claim owner or the run.

On a store with no control plane, the dry run refuses like the real run. It does so if the documents differ from the snapshot. It exits 1. Run `firecube adopt` first.

```bash
firecube snapshot restore <snapshot-id> \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --dry-run
```

Expected output resembles:

```text
would write zarr.json (consolidated image)
```

A line starts with `would write` or `would remove`. The line of a consolidated image ends with `(consolidated image)`.

## Run The Restore

Pass the full 64-digit identifier from [List And Show Snapshots](list-and-show.md). The command refuses the alias `latest` and exits 1. A restore takes a snapshot of its own, so `latest` would name another snapshot when you run the command again.

Off a terminal, the command exits 2 and writes nothing until you add `--yes-i-really-mean-it`. On a terminal, it asks for confirmation.

```bash
firecube snapshot restore <snapshot-id> \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --yes-i-really-mean-it
```

Expected output resembles:

```text
before snapshot f431de034b819ee1…
will write zarr.json (consolidated image)
restored snapshot d32fc7ca5ed70f3e…: 1 documents changed in run snapshot-restore-3ec87d3c-…
```

Check these facts in the output:

- The `before snapshot` line names a `coherent` snapshot that the run took before it wrote. Its trigger is `snapshot-restore-before`.
- The last line names the run. The run id starts with `snapshot-restore-`.
- The last line counts the documents that changed.

If another claim, an unfinished run or a damaged run exists, the command refuses before it writes. The restore writes the root image last. [Exclusive Maintenance](../../concepts/maintenance-runs.md) explains the claim and the run record.

The before snapshot is the way back. To undo the restore, restore the identifier on the `before snapshot` line. The run takes no snapshot after the writes. The undo puts back the documents of the before snapshot. A rebuilt consolidated image can differ in bytes from the image of the snapshot. So can the undo.

If the product already holds the documents of the snapshot, the command prints `product MY_PRODUCT holds the documents of snapshot …; nothing is written`. It exits 0, takes no claim and records no run. The command prints this line only after the admission check. A held claim or an unfinished run refuses the command with exit 1 even then.

With `-f json`, the progress lines go to stderr. Stdout holds one object with the keys `outcome`, `run_id`, `snapshot`, `before_snapshot`, `documents` and `removed`. The outcome is `restored`, `current` or `dry-run`.

## Check The Layout Rule

A restore puts back metadata only. It does not change the chunks. Metadata over a changed layout makes the chunks read wrong. The command therefore compares the layout of each node in the snapshot with the live node. It refuses, exits 1 and writes nothing in these cases:

- An array or group exists now that the snapshot lacks, or the reverse.
- A node changed one of these layout facts:
  - the Zarr format or the node type
  - the shape, the chunk grid or the shards
  - the codecs, the data type or the chunk key encoding
  - the fill value
- The snapshot or the live product holds both Zarr v2 and Zarr v3 metadata documents. Finish or run again the interrupted `zarr upgrade` first.
- The snapshot does not exist.

Example of a layout refusal:

```text
Error: Snapshot d32fc7ca… is not restored onto product MY_PRODUCT: the data layout changed since it was taken (temperature: shape changed). Its metadata over the changed layout would make the chunks read wrong. No Zarr document is written.
```

A change of attributes is not a layout change. The restore puts such attributes back.

## Know The Limits

- A consolidated image keeps the bytes of the snapshot if they parse to the image that Firecube rebuilds. Otherwise the run writes the rebuilt image.
- If Firecube cannot rebuild an image, it keeps the bytes of the snapshot and does not check them.
- Each removal checks the digest that the plan read. If a document changed after the plan, the run stops with a state error. Removals that ran before the stop stay removed.
- The restore puts metadata back and never checks or restores chunk data. A chunk that changed after the snapshot stays as it is. Check the chunks yourself.
- The restore does not check the consistency of the snapshot. A snapshot from `snapshot take` can mix states. Restore a `coherent` snapshot where you can. See [Read The Consistency](take.md#read-the-consistency).

## Rerun After An Interrupt

A rerun never resumes a restore. Run the same command again with the same snapshot identifier. The rerun plans from the live documents. It converges on the documents of the snapshot, apart from a rebuilt consolidated image. It takes a new before snapshot.

[Interrupt And Kill](../../concepts/maintenance-runs.md#interrupt-and-kill) states what Ctrl-C and a kill leave behind. After Ctrl-C, run the command again. The rerun needs no abandon.

After a kill, the next restore refuses with exit 1. Follow the row of `snapshot restore` in [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run).

Another claim or an unfinished run refuses the restore with exit 1.

## Restore And Metadata Revisions

A restore can undo a Zarr metadata revision. If the restore writes a different value for a key that a metadata revision wrote, Firecube marks it undone. `zarr metadata list` shows the state `undone` and names the rewritten keys. `zarr metadata apply` then applies the metadata revision again.

[Apply A Metadata Revision Again After A Restore](../zarr/apply-a-metadata-revision.md#apply-a-metadata-revision-again-after-a-restore) owns the rules for the mark and for the rerun.

Firecube counts the keys of a restore only when the restore completes. An interrupted restore can write all the keys of a metadata revision before it stops. A rerun of the same snapshot then writes no document. Firecube reads the keys from the journal of the failed or abandoned restore. The run completes, and `zarr metadata list` shows the metadata revision as undone.

After a kill, recover the started run before the rerun. See [Rerun After An Interrupt](#rerun-after-an-interrupt).

See also [Change The Metadata Of An Adopted Store](../zarr/change-metadata-of-an-adopted-store.md).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `is not a snapshot id: expected 64 lowercase hex digits` | The argument is a prefix or contains capital letters. | Copy the full identifier from `snapshot list`. |
| `names no fixed snapshot` (exit 1) | You passed `latest` to `snapshot restore`. | Pass the full identifier from `snapshot list`. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. The command wrote nothing. | Run `firecube adopt`. See [Product Label](../../concepts/product-label.md). |
| `Confirmation required: snapshot restore changes the store` (exit 2) | The command has no terminal and no `--yes-i-really-mean-it`. | Add the flag, or add `--dry-run`. |
| `the data layout changed since it was taken` (exit 1) | A node appeared or vanished, or its layout changed. The restore wrote nothing. | Restore a snapshot that matches the layout. |
| `holds both Zarr v3 and v2 metadata` (exit 1) | An interrupted `zarr upgrade` left both formats. The restore wrote nothing. | Finish or run the upgrade again. |
| `Cannot run … for product …: active write claim(s) exist` (exit 1) | A run holds the claim, or a kill left it. A dry run refuses alike. | Follow [Recover Runs And Claims](../chunk-manager/recover.md). |

## Next Steps

- **Next task:** [Change Zarr Metadata](../zarr/change-metadata.md) applies a metadata revision again after a restore.
- **Task:** [List And Show Snapshots](list-and-show.md) finds the identifier of a snapshot.
- **Task:** [Compare Two Snapshots](compare.md) shows what a restore would change.
- **Task:** [Recover Runs And Claims](../chunk-manager/recover.md) sweeps a claim that a kill left.
- **Task:** [Snapshots](index.md) lists the actions.
