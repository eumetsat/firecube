# Ledger And Checkpoint

Read this page if you read `firecube chunks` output or rebuild a checkpoint, to learn how Firecube decides how a run ended. It also explains why a missing checkpoint costs time and not correctness. After it, you can say which record has the last word on a run.

## The Ledger

The ledger numbers how each run ended and each change to the spans of a product. It lives in `.firecube/ledger/`. The numbers start at 1.

A writer takes the next free number by create-if-absent. Firecube never rewrites an entry. If two writers want the same number, one gets it and the other takes the next.

An entry holds no span record. It names the run and the event segments that it puts in effect.

An entry has one of six kinds:

- `complete` ends a run that succeeded. Its spans take effect.
- `failed` ends a run with an error. It puts no span in effect.
- `abandon` ends an attempt that an operator or a sweep gave up. It has no effect on spans.
- `delete` records that a delete took spans out of effect. The run counts as `complete`.
- `replace` records that a replacement changed spans. The run counts as `complete`.
- `maintenance` records the end of a maintenance run. The run counts as `complete`.

## The First Terminal Entry Wins

A terminal entry is an entry that ends an attempt. The first terminal entry of an attempt decides its state. A later terminal entry of the same attempt is void.

A terminal entry is also void if its number is more than 1000 above the head that its writer saw.

This rule settles a race. Suppose an operator abandons a run while its process finishes. The entry with the lower number wins. The writer that lost reads the ledger back and exits with code 1.

The file `run.json` follows the ledger and never leads it. A run is `complete` only if its completion entry exists and takes effect.

## The Checkpoint

The checkpoint is the stored fold of the ledger. It sums up entries 1 to N in blocks under `.firecube/checkpoint/`. A reader starts from it and reads only the entries after number N.

The checkpoint is derived data. The ledger holds the facts, and the checkpoint only saves reading time. Nothing in the checkpoint is a fact that the ledger lacks.

The writer of every 10th ledger number writes a checkpoint at that number. A writer that finds more than 20 entries after the newest checkpoint also writes one. The tail that a reader must read therefore stays short.

A failed checkpoint write gives a warning. The ledger entry stands.

## If The Checkpoint Is Missing

A reader that finds no usable checkpoint replays the ledger from entry 1. A missing hint, a missing manifest, a missing block and a damaged one all lead to the same replay. The answer is the same. The command takes longer.

The replay is the rule that keeps a missing checkpoint safe. A reader never reads "no checkpoint" as "no conflict". If the fast path cannot decide, the full replay decides.

The cost of a question grows with the entries after the newest checkpoint. With a checkpoint, `firecube ingest` and `firecube chunks list` make the same storage calls for any number of earlier runs. Without one, the cost grows with the whole ledger. One exception holds. If an earlier failed attempt may have left spans, `firecube ingest` lists the runs.

A reader never writes a checkpoint and never repairs a block. The next writer rebuilds a damaged block from its predecessor and the entries between. An operator can write the checkpoint at once with `firecube chunks compact rebuild`.

## Example: Ledger And Checkpoint Files

This example follows a product through six ingest runs. The ledger holds one entry for each run. After five runs, the ledger holds entries 1 to 5. A writer writes the first checkpoint at entry 10, so none exists yet:

```console
firecube chunks compact status --target file:///data/products/p.zarr
```

```text
No checkpoint found for e2e_zarr
```

The command `firecube chunks compact rebuild` then writes the checkpoint at the head of the ledger:

```console
firecube chunks compact rebuild --target file:///data/products/p.zarr
```

```text
Rebuilt checkpoint for e2e_zarr: checkpoint=5 head=5 repaired_blocks=0
```

The sixth run then adds entry 6. The `Tail` is the one entry after the checkpoint:

```console
firecube chunks compact status --target file:///data/products/p.zarr
```

```text
Product:    e2e_zarr
Checkpoint: 5
Head:       6
Tail:       1
Age:        1s
Manifest:   file:///data/products/p.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000005.json
```

The directory `ledger/` holds one file for each number. The directory `checkpoint/` holds the blocks, the hint and the manifests:

```console
ls .firecube/checkpoint .firecube/ledger/00000000
```

```text
.firecube/checkpoint:
blocks
_hint.json
manifests

.firecube/ledger/00000000:
00000000000000000001.json
00000000000000000002.json
00000000000000000003.json
00000000000000000004.json
00000000000000000005.json
00000000000000000006.json
```

## Next Steps

- **Task:** [Checkpoint](../operations/chunk-manager/compact.md) shows how to check the checkpoint and write it again.
- **Next concept:** [Runs, Claims And Staleness](runs-and-claims.md) explains when a run counts as stale.
- **Next concept:** [Control Plane (ChunkManager)](control-plane.md) shows where the ledger sits among the other records.
- **Reference:** [Control-Plane Specification](../reference/control-plane-spec.md#ledger) gives the entry format and the ledger rules.
