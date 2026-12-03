# Resume A Rechunk

Operators use this page to finish a `firecube zarr rechunk` that stopped before it ended. After it, the output holds the verified copy, or you know which refusal blocks the run.

## How A Copy Resumes

The output records a journal of the plan before the first chunk. A rerun of the same command carries on from the journal. Use the same source, the same pin, the same layout, the same `--workers` and the same `--memory-budget`.

The rerun uses the pin that the journal recorded, if the source still has it. A newer snapshot with an inventory does not change it.

## Resume After Ctrl-C

If you press Ctrl-C while the command works, it exits 130. [Interrupt And Kill](../../../concepts/maintenance-runs.md#interrupt-and-kill) states what the run records.

1. Read the status of the run:

   ```bash
   firecube chunks runs list --target "file:///data/products/MY_PRODUCT_SERIES.zarr"
   ```

2. Read the claims:

   ```bash
   firecube chunks claims list --target "file:///data/products/MY_PRODUCT_SERIES.zarr"
   ```

3. If the run is `failed`, run the same command again.

A copy in two stages that you interrupt leaves an empty scratch directory. A completed rerun removes it.

## Resume After An Error

If the command stopped with an error, read the message and fix the cause. Then run the same command again. A run that stopped with an error is `failed`, and the command released its claims.

## Resume After A Kill

A kill is a SIGKILL or a pod eviction. A kill leaves the claim on the source, the claim on the output and a `started` run on the output.

1. Follow the row of `zarr rechunk` in [Recover After A Killed Maintenance Run](../../chunk-manager/recover.md#recover-after-a-killed-maintenance-run). The row covers both claims and the choice between a clear and a sweep.
2. Run the same `firecube zarr rechunk` command again.

If the killed run wrote its journal, the rerun prints the line `resuming the plan of rechunk run <run id>` and carries on. Before the documents, the resumed run removes the write temporaries that the kill left in a local output. If a file named like a write temporary remains, the run fails and writes no record.

A run in the status `failed` or `abandoned` continues under a new run id. The new run records the old one in `resumed_from`.

## Know What An Existing Output Allows

These rules apply to an output that exists:

- If the output holds the complete copy of this source and layout, the command reports `already-complete` and exits 0.
- If the output holds another layout, another source or another pin, the command refuses and exits 1.
- If you change `--workers` or `--memory-budget`, the command refuses and exits 1. Resume with the values of the first run.
- If the output holds objects and no journal, the command refuses and exits 1.

A resume applies the scratch rules to the location that the journal records. The command has no option that sets it. A resumed copy uses the location that the journal saved.

## Failure Recovery

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `The output … exists and …` | 1 | The output holds another copy, another layout, other values of `--workers` or `--memory-budget`, or objects with no journal. | Choose a new `--output`. Or run the first command again. |
| `Cannot run zarr_rechunk for product …: active write claim(s) exist: …:maintenance:exclusive (owner=…)` | 1 | A run holds the claim, or a kill left it. The dry run refuses the same way. The message ends with the command that removes the block. | Follow [Recover After A Killed Maintenance Run](../../chunk-manager/recover.md#recover-after-a-killed-maintenance-run). |
| `Cannot run zarr_rechunk for product …: non-terminal or unreadable run(s) exist` | 1 | A started run or a damaged run of the product blocks the rechunk. `--status started` does not list a damaged run. | Run the `chunks runs abandon` command that the message prints. Run the rechunk again. |
| `Aborted!` | 130 | You pressed Ctrl-C. | Read the status with `chunks runs list`. If the run is `failed`, run the same command again. |
| `The scratch location … lies inside the product …` | 2 | A resume reads the scratch location from the journal, and it lies inside a product. | Restore a safe saved location, or start a new copy at a new output. |

## Limits

- The `obstore` driver keeps staging files inside `.firecube/` of the output. It also keeps them in the scratch directory of a two-stage copy. A hard kill leaves these files, and the cleanup on resume does not remove them.
- The `obstore` driver removes no directory, so a local scratch location keeps empty directories after a two-stage copy.

## Next Steps

- **Next task:** [Verify A Rechunked Product](verify.md) — verify the output after the run ends
- **Task:** [Recover Runs And Claims](../../chunk-manager/recover.md) — clear a claim or sweep a run
- **Concept:** [Interrupt And Kill](../../../concepts/maintenance-runs.md#interrupt-and-kill) — what Ctrl-C and a kill leave behind
- **Task:** [Rechunk A Zarr Product](index.md) — the order of the pages
