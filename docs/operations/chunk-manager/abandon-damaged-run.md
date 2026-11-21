# Abandon A Damaged Run

Use this page when `firecube chunks runs list` shows a run with the status `damaged`. A damaged run blocks writers, as a started run does.

## What A Damaged Run Is

Each run keeps a record in `run.json` under `.firecube/runs/`. A run is damaged when Firecube cannot read that record as a valid record. The five run states, and the cases that make a run damaged, are in [Run states](../../reference/control-plane-spec.md#run-states).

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
run-20260710-abc123                  damaged    active   2     0
  damaged: unreadable_run_meta
```

The `Status` column reads `damaged`. The `State` column does not mark the run as stale, because a damaged run is never stale. The line below the row names the reason. The JSON output carries the same reason in the key `error`.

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

## What A Damaged Run Blocks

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

## Abandon The Run

1. Check that no process still writes for the run. The record cannot tell you the age of the run.

2. Preview the abandon:

   ```bash
   firecube chunks runs abandon \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --run-id run-20260710-abc123 \
     --reason "damaged record" \
     --dry-run
   ```

3. Abandon the run. If the `Parts` column of the run shows 0, you can omit `--yes-i-really-mean-it` in a terminal. The command then asks for confirmation. Without a terminal, the flag is required.

   ```bash
   firecube chunks runs abandon \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --run-id run-20260710-abc123 \
     --reason "damaged record" \
     --yes-i-really-mean-it
   ```

   Expected output:

   ```text
   Abandoned run run-20260710-abc123 for MY_PRODUCT
   ```

4. Check the run:

   ```bash
   firecube chunks runs list \
     --target "file:///data/products/MY_PRODUCT.zarr"
   ```

   The run now has the status `abandoned`. The abandon also releases the write claims that only this run owns.

## When The Run Has Event Segments

If the `Parts` column of the damaged run is above 0, the run has event segments. The run can have completed, and its data stays in the store. The abandon removes the spans of the run from the replay of the log.

The command refuses to abandon such a run without `--yes-i-really-mean-it`. It refuses in a terminal too. It exits 2 and prints this message:

```text
Error: Run 'run-20260710-abc123' is damaged (unreadable_run_meta). It has 2 event segment(s). Abandoning it makes its spans leave the projection on a full replay of the log; a compact cache that holds them keeps them until it is rebuilt. Re-run with --yes-i-really-mean-it to abandon it.
```

The refusal writes nothing to the run directory.

## Rebuild The Compact Cache

The abandon does not change the [compact cache](compact.md). If the cache holds the spans of the run, they stay in the output of `firecube chunks list` after the abandon.

Rebuild the cache to remove them:

```bash
firecube chunks compact rebuild --target "file:///data/products/MY_PRODUCT.zarr"
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The abandon exits 2 and names `--yes-i-really-mean-it`. | The command got no confirmation. A message about event segments shows that the run has them. | Run the abandon again with the flag. |
| The abandon exits 1 and says that the claims could not be listed. | Firecube recorded the abandon but did not release the claims. | Run the abandon again. |
| `chunks list` still shows spans of the run. | The compact cache holds them. | Run `firecube chunks compact rebuild`. |
| Many runs are stuck after a crash. | A cluster failure left stale runs and claims. | See [Post-Crash Recovery](post-crash-recovery.md). |
