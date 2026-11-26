# Checkpoint

Use this page to check the checkpoint of one product and to write it again.
The commands are `firecube chunks compact status` and `firecube chunks compact rebuild`.

## What The Checkpoint Is

The checkpoint is the stored fold of the ledger in the `.firecube/checkpoint/` directory of the product. A reader starts from it and reads only the ledger entries after it. The ledger decides every answer. If the checkpoint is missing or damaged, a reader replays the ledger. The answer stays correct and the command takes longer.

A writer writes the checkpoint at every 10th ledger number. Rebuild it by hand in these cases:

- The checkpoint is damaged.
- You restored an archive and want the checkpoint now.
- You upgrade a cube of Firecube 0.1.8 and want to pay the upgrade once.

The files of the checkpoint are in [Checkpoint](../../reference/control-plane-spec.md#checkpoint).

## Check The Checkpoint Status

Pass the product URI through `--target` to bind the command directly to the product without a storage configuration.

```bash
firecube chunks compact status --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output when no checkpoint exists:

```text
No checkpoint found for MY_PRODUCT
```

Expected output after a rebuild resembles:

```text
Product:    MY_PRODUCT
Checkpoint: 1
Head:       1
Tail:       0
Age:        2s
Manifest:   file:///data/products/MY_PRODUCT.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000001.json
```

`Checkpoint` is the number of the ledger entry that the checkpoint folds up to. `Head` is the number of the newest ledger entry. `Tail` is `Head` minus `Checkpoint`. A reader reads this many entries after the checkpoint.

If automation must branch on `exists`, use JSON:

```bash
firecube chunks compact status \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --format json
```

Expected output resembles:

```json
{
  "exists": true,
  "checkpoint": 1,
  "head": 1,
  "tail": 0,
  "manifest": "file:///data/products/MY_PRODUCT.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000001.json",
  "blocks": 1,
  "active_spans": 0,
  "written_at": "2026-11-25T20:11:23.288334+00:00",
  "age_seconds": 1.7382678985595703,
  "age_human": "2s"
}
```

The keys `blocks` and `active_spans` count the blocks of the checkpoint and the spans that are not replaced or deleted. If no checkpoint exists, the output is `{"exists": false}`.

## Rebuild The Checkpoint

1. Check that no claim and no unfinished run exists. The rebuild refuses while one exists.

   ```bash
   firecube chunks claims list --target "file:///data/products/MY_PRODUCT.zarr"
   firecube chunks runs list \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --status started
   ```

2. Preview the rebuild:

   ```bash
   firecube chunks compact rebuild \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --dry-run
   ```

   Expected output:

   ```text
   [dry-run] Would rebuild checkpoint for product 'MY_PRODUCT'
   ```

3. Rebuild the checkpoint:

   ```bash
   firecube chunks compact rebuild --target "file:///data/products/MY_PRODUCT.zarr"
   ```

   Expected output:

   ```text
   Rebuilt checkpoint for MY_PRODUCT: checkpoint=1 head=1 repaired_blocks=0
   ```

The command writes the checkpoint at the head of the ledger. It reads every block that the manifest names and rebuilds a block that is damaged or missing. `repaired_blocks` counts the rebuilt blocks.

If the ledger holds no entry yet, the command writes no checkpoint and prints this line:

```text
Rebuilt checkpoint for MY_PRODUCT: the ledger holds no entry yet, so there is no checkpoint to write.
```

To read the result in a script, use JSON:

```bash
firecube chunks compact rebuild \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --format json
```

Expected output resembles:

```json
{
  "product": "MY_PRODUCT",
  "checkpoint": 1,
  "head": 1,
  "written": false,
  "manifest": "file:///data/products/MY_PRODUCT.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000001.json",
  "repaired": []
}
```

The key `written` is `true` when this call stored its own manifest or moved the hint. It is `false` when a checkpoint at the head existed already. The key `repaired` lists the blocks that the call rebuilt, relative to `.firecube/`. If the ledger holds no entry, `checkpoint` and `head` are `0` and `manifest` is `null`.

If you abandoned a damaged run, a rebuild is not required. See [Abandon A Damaged Run](abandon-damaged-run.md).

## Upgrade A Store Of The Old Layout

The first writer of this version upgrades a store of the old layout, once. `firecube chunks compact rebuild` is such a writer. The upgrade scans the run history, numbers every run that ended and writes a checkpoint. A measurement on a store of 1,000 old runs on moto counted HTTP requests. The first write after the upgrade cost 5,430 requests on `fsspec` and 5,401 on `obstore`. The second write cost 131 and 113 requests. The first write costs about five requests for each old run, once. Firecube holds it to 5R + 512 requests, where R is the number of old runs.

A smaller test at 100 old runs counted driver calls, not HTTP requests. It measured 1,368 on `fsspec` and 1,408 on `obstore`. The two units differ, so do not compare the two measurements.

If many pods start on a cube of Firecube 0.1.8, each pod that starts before the upgrade ends pays this cost. Run one ingest or `firecube chunks compact rebuild` on one pod first. Then the pods find the new layout.

The upgrade deletes the files of `.firecube/active/` and `.firecube/compact/`. Firecube ignores `.firecube/snapshots/` and `.firecube/LATEST.json`. Delete them to free the space.

Stop every writer of Firecube 0.1.8 before the upgrade. An upgraded store refuses these 0.1.8 writers before any write: a plain ingest, a resume ingest and a `force_reingest` with no slot range. A `force_reingest` with a slot range is not refused first. It can write a run and a chunk before it fails. Going back to 0.1.8 on an upgraded store is not supported.

## Renamed Command

The command group was `firecube chunks snapshots`. The old name stays as a hidden alias for one release. It accepts the same `rebuild` and `status` commands and options. Change your scripts to `firecube chunks compact` now.

The metric names keep their names. They still use the word `snapshot`.

The JSON keys of both commands changed. In the output of `rebuild`, read `checkpoint` and `head` in place of `generation`, and `manifest` in place of `snapshot_path`. Stop reading `records`, `locked` and `remote`. In the output of `status`, read `checkpoint` in place of `generation`. Stop reading `records` and `completed_before`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `No checkpoint found for MY_PRODUCT` | The store holds no checkpoint. A reader replays the ledger. | Run `firecube chunks compact rebuild`. |
| `Error: The checkpoint hint ... is damaged ... Rebuild the checkpoint.` (exit 1) | The file `_hint.json` or the manifest that it names is damaged. | Run `firecube chunks compact rebuild`. |
| `Cannot rebuild checkpoint for MY_PRODUCT: non-terminal runs exist: ...` (exit 1) | A run has not ended or its record is damaged. | Wait for the run, or abandon it. See [Recover Runs And Claims](recover.md) and [Abandon A Damaged Run](abandon-damaged-run.md). |
| `Run ... is damaged (...), and its spans cannot be judged, so nothing is read.` (exit 1) | A completed run has an event segment that does not parse. | See [Abandon A Damaged Run](abandon-damaged-run.md#a-completed-run-with-an-unreadable-segment). |

## Next Steps

- **[Inspect ChunkManager State](inspect.md)** — check records after a rebuild
- **[Delete And Reingest](delete.md)** — clean up after inspection
