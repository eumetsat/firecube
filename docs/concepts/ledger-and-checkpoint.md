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

## Where To Go Next

- **[Checkpoint](../operations/chunk-manager/compact.md)**: check the checkpoint and write it again.
- **[Runs, Claims And Staleness](runs-and-claims.md)**: learn when a run counts as stale.
- **[What A Product Holds](control-plane.md)**: see where the ledger sits among the other records.
- **[Control-Plane Specification](../reference/control-plane-spec.md#ledger)**: read the entry format and the ledger rules.
