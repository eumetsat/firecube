# Resume An Interrupted Upgrade

Operators use this page to finish a `firecube zarr upgrade` that stopped before it ended. After it, the store is a Zarr v3 product again, or you know which refusal blocks the run.

## Prerequisites

- Stop every writer of the store until the upgrade ends.
- Make sure that you can write to the store.

## Resume After An Interrupt

If the command stops before it finishes, run the same command again:

```bash
firecube zarr upgrade \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --yes-i-really-mean-it
```

The journal of the first run holds the plan. The rerun writes the v3 documents that are missing and deletes the v2 documents that remain. It does not plan again. If the run stopped before it wrote its journal, the rerun plans the upgrade again.

While the run is unfinished, the store can hold both formats. This is the only state in which a store holds both. Every data writer refuses such a store. Do not start a writer outside Firecube until the rerun completes.

Example of the refusal of `firecube ingest` on a store that holds both formats:

```text
Error: The Zarr store file:///data/products/MY_PRODUCT.zarr holds both Zarr v3 and v2 metadata, for example zarr.json and .zgroup, and this command writes Zarr v3 stores only. Finish or re-run the interrupted firecube zarr upgrade; a store that no upgrade wrote keeps one format only, so remove the documents of the other first.
```

## Recover After A Kill

A kill leaves the exclusive maintenance claim and a `started` run. Follow the row of `zarr upgrade` in [Recover After A Killed Maintenance Run](../../chunk-manager/recover.md#recover-after-a-killed-maintenance-run). Then run the same command again.

The table row also states how the rerun continues after a clear and after a sweep. A new run carries on the plan of a `failed` run in the same way.

## Restore A Document That You Edited

If you edit a v3 document of an unfinished run by hand, the rerun refuses. It names the documents whose bytes match neither the planned state before the run nor the planned state after it. Restore the bytes of each named document, then rerun the command.

## Check The Result

When the rerun ends, the command exits 0. Run the command once more. The command exits 0 and prints the line `product MY_PRODUCT holds Zarr v3 metadata only; nothing to upgrade`. A new run can carry on the plan of a `failed` or abandoned run. Then the field `resumed_from` of the JSON output names that run. See [Run The Upgrade](run.md#check-the-result).

## Failure Recovery

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `hold bytes that are neither its before nor its after state` | 1 | A document of an unfinished run changed after the plan. | Restore the named documents. Rerun the command. |
| A storage error, such as a full disk or a read-only store | 4 | The store failed a read or a write. The command records a started run as `failed`. | Fix the storage. Run the upgrade again. |
| `Aborted!` | 130 | You interrupted the command. See [Interrupt And Kill](../../../concepts/maintenance-runs.md#interrupt-and-kill) for what it records. | Read the status with `chunks runs list` and the claims with `chunks claims list`. If the run is `failed`, run the upgrade again. |
| `non-terminal or unreadable run(s) exist` or `active write claim(s) exist` | 1 | A claim, an unfinished run or a damaged run blocks the rerun. | Run the command that the message prints. Run the upgrade again. |

For the refusals before the first write, see [Run The Upgrade](run.md#failure-recovery).

## Next Steps

- **Task:** [Run The Upgrade](run.md): preview, run and check the upgrade
- **Task:** [Recover Runs And Claims](../../chunk-manager/recover.md): read the runs and clear the claims of a killed command
- **Task:** [Upgrade A Zarr v2 Store To v3](index.md): what the command does and which writers it unblocks
