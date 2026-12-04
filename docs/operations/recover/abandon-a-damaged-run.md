# Abandon A Damaged Run

This page is for operators whose `firecube chunks runs list` shows a run with the status `damaged`. After it, you can find the run, abandon it and check what the abandon changes. A damaged run blocks writers, as a started run does.

## Damaged Run Definition

Each run keeps a record in `run.json` under `.firecube/runs/`. A run is damaged when Firecube cannot read that record as a valid record. The five run states, and the cases that make a run damaged, are in [Run states](../../reference/control-plane-spec.md#run-states). For the meaning of each status, see [Runs, Claims And Staleness](../../concepts/runs-and-claims.md#the-status-of-a-run).

Firecube never judges a damaged run by its age. A damaged run is therefore never stale.

## Find A Damaged Run

List the damaged runs of the product:

```bash
firecube chunks runs list \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --status damaged
```

Expected output resembles:

```text
Run ID                               Status     State    Parts Events
--------------------------------------------------------------------------------
run-20260710-abc123                  damaged    -        2     0
  damaged: unreadable_run_meta
```

The `Status` column reads `damaged`. The `State` column shows `-`, because a damaged run is never stale or active. The line below the row names the reason. The JSON output carries the same reason in the key `error`.

| Reason | Meaning |
|---|---|
| `missing_run_meta` | `run.json` is missing beside the event segments of the run. |
| `unreadable_run_meta` | `run.json` is not JSON. |
| `empty_run_meta` | `run.json` is empty. |
| `run_meta_not_an_object` | `run.json` is not a JSON object. |
| `run_meta_status_missing` | `run.json` records no status. |
| `run_meta_status_unknown` | `run.json` records an unknown status. |
| `invalid_run_meta_field` | A field of `run.json` has the wrong type. |
| `unreadable_run_segment` | An event segment of the run does not parse. |

A run with the status `damaged` does not show under `--status started`.

## Operations A Damaged Run Blocks

A damaged run blocks writers, as a `started` run does. A normal or resume ingest of the product exits 1, names the run and prints the command that abandons it:

```text
Error: Run 'run-20260710-abc123' of product 'MY_PRODUCT' is damaged: run.json is not JSON. Abandon it first:
  firecube chunks runs abandon --target file:///data/products/MY_PRODUCT.zarr --run-id run-20260710-abc123 --reason "<reason>"
Abandoning the run also releases the write claims it alone owns.
```

An ingest with `--option force_reingest=true` does not consult this check. It runs while the damaged run stays. Abandon the run before you force a re-ingest.

The sweep `chunks runs abandon --all-stale` does not abandon a damaged run. It lists the run as skipped:

```text
No stale runs found.
Skipped damaged (abandon each by --run-id):
  - run-20260710-abc123 (damaged)
```

Without `--yes-i-really-mean-it`, the sweep is a dry run and prints `Would skip damaged`.

A damaged run that has event segments blocks more than a started run. These commands refuse, exit 1, name the run and print the `chunks runs abandon` command:

- `chunks list`, also with `--include-replaced`
- `chunks compact rebuild`
- an ingest that appends

The abandon of such a run needs `--yes-i-really-mean-it`, because the spans of the run leave the projection. Run `chunks runs abandon --dry-run` first. It says what leaves the projection.

## Abandon The Run

1. Check that no process still writes for the run. The record cannot tell you the age of the run.
2. Preview, run and check the abandon with the steps of [Abandon A Stuck Run](../chunk-manager/recover.md#abandon-a-stuck-run). Pass the id of the damaged run to `--run-id`.
3. If the `Parts` column of the run shows 0, you can omit `--yes-i-really-mean-it` in a terminal. The command then asks for confirmation. Without a terminal, pass `--yes-i-really-mean-it`.

The run then has the status `abandoned`. The abandon also releases the write claims that only this run owns.

## When The Run Has Event Segments

If the `Parts` column of the damaged run is above 0, the run has event segments. The run can have completed, and its data stays in the store. The abandon removes the spans of the run from the replay of the log.

The command refuses to abandon such a run without `--yes-i-really-mean-it`. It refuses in a terminal too. It exits 2 and prints this message:

```text
Error: Run 'run-20260710-abc123' is damaged (unreadable_run_meta). It has 2 event segment(s). Abandoning it makes its spans leave the projection. Re-run with --yes-i-really-mean-it to abandon it.
```

The refusal writes nothing to the run directory.

## Abandon Effect On Readers

The ledger decides which spans a reader sees. The abandon records an entry in the ledger, and the spans of the run leave the answers of `firecube chunks list`. The [checkpoint](../chunk-manager/compact.md) applies the same fold. You do not rebuild it after the abandon.

## A Completed Run With An Unreadable Segment

A run can be complete and still hold an event segment that does not parse. `firecube chunks runs list` shows it with the status `complete`. The filter `--status damaged` does not list it.

A command that reads the damaged segment refuses such a run. `chunks list` and `chunks compact rebuild` do this. The command exits 1 and prints the abandon command of the run.

A command that does not read the segment does not refuse. After a checkpoint covers the run, `chunks list` and `chunks compact rebuild` can read from the checkpoint. Both commands can exit 0. `chunks list` still lists the spans.

The abandon does not repair this run. Without `--yes-i-really-mean-it`, it exits 2 with the message above. With the flag, it exits 0, writes no ledger entry and leaves the run complete:

```text
Run run-20260710-abc123 already terminal with status=complete
```

This version has no command that repairs such a run. Do not expect the printed abandon command to repair it.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The abandon exits 2 and names `--yes-i-really-mean-it`. | The command got no confirmation. A message about event segments shows that the run has them. | Run the abandon again with the flag. |
| The abandon exits 1 and says that the claims could not be listed. | Firecube recorded the abandon but did not release the claims. | See [If The Claims Cannot Be Listed](../chunk-manager/recover.md#if-the-claims-cannot-be-listed). |
| `chunks list` or `chunks compact rebuild` exits 1 and names a run that is complete. | The run has an event segment that does not parse. The abandon changes nothing for it. | See [A Completed Run With An Unreadable Segment](#a-completed-run-with-an-unreadable-segment). |
| Many runs are stuck after a crash. | A cluster failure left stale runs and claims. | See [Post-Crash Recovery](../chunk-manager/post-crash-recovery.md). |

## Next Steps

- **Next task:** [Inspect ChunkManager State](../chunk-manager/inspect.md). List runs and check their status.
- **Task:** [Recover Runs And Claims](../chunk-manager/recover.md). Recover after a kill.
- **Task:** [Post-Crash Recovery](../chunk-manager/post-crash-recovery.md). Sweep stale runs and claims after a crash.
