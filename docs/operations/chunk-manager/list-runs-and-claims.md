# List Runs And Claims

Operators use this task to read the runs and the write claims of a product. After it, you can tell which run failed and which claim blocks a writer.

## Before You Begin

- Make sure that the store records a product label. The cube of [Run Ingestion](../../getting-started/learn/run-an-ingest.md) does.

The commands read the records and leave the product unchanged. The examples run in the directory of the learning path. They read `out/quickstart_plugin_out.zarr`, a cube whose first run failed and whose second run resumed it. Step 3 reads the cube while one writer holds a claim. On S3, use your target URI.

## Step 1: List The Runs

The `Status` column shows `started`, `complete`, `failed`, `abandoned` or `damaged`. The `State` column shows `stale` for a stale run, `-` for a damaged run and `active` for every other run. The `Skipped` column appears when a run skipped timestamps.

The `Scope` column is the last column. It appears when at least one listed run has a slot range or a slot group. A cell holds one token:

- `[<start>,<end>)` for a run with a slot range and no group.
- `<group>` for a run with a group and no slot range.
- `<group>:[<start>,<end>)` for a run with both.
- `-` for a run without a scope.

The command writes a group name as one token. It percent-encodes whitespace and the characters `%`, `:`, `,`, `[`, `]`, `(` and `)` as in a URL. A space becomes `%20`. A group named `-` appears as `%2D`. An empty group appears as `%00`.

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Skipped
    ---------------------------------------------------------------------------------------
    quickstart_plugin-host-2790fa444fb041078b01e69bf39430da complete   active   2     4      2      
    quickstart_plugin-host-4d2d7df8b2ee45f79cff9ff6874de857 failed     active   2     4      0      
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-failed-and-resumed-runs") }}

[`ProductRecords.list_runs`][firecube.ProductRecords.list_runs] sorts the runs by start time, oldest first. The command keeps the order of the store.

A damaged run prints the reason on the line below its row. A complete run whose record is damaged keeps the status `complete` and prints the same line. See [Abandon A Damaged Run](../recover/abandon-a-damaged-run.md).

## Step 2: Filter The Runs By Status

Pass `--status` with one of the five statuses. Add `--format json` to read the field `error`, which holds the failure text of a failed run.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --status failed
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-4d2d7df8b2ee45f79cff9ff6874de857 failed     active   2     4     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-failed-runs") }}

## Step 3: List The Claims

A claim gives one run the right to write one write domain. A run releases its claims when it ends. The `State` column shows `stale` for a claim whose heartbeat is older than its threshold. See [Staleness](../../concepts/staleness.md).

=== "CLI"

    ```bash
    firecube chunks claims list --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Product                  State    Owner                    Domain
    --------------------------------------------------------------------------------------------
    quickstart_plugin        active   holder                   quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductRecords.held_claims", "list-held-claims") }}

If no writer holds a claim, the command prints `No claims found.`

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Missing option '-t' / '--target'.` (exit 2) | `runs list` takes `--target` and no `--all-products`. | Pass `--target`. |
| `Provide exactly one of --target or --all-products.` (exit 2) | `claims list` got both options or neither. | Pass `--target`. For `--all-products`, see [List Records](list-records.md). |
| `records no product label` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md). |
| `No runs found for <label>.` | No run has the status of `--status`, or the product has no run. | Check the status name. Run the command without `--status`. |
| A run with the status `damaged` | Firecube cannot read the record of the run. | See [Abandon A Damaged Run](../recover/abandon-a-damaged-run.md). |

## What's Next

- **Next task:** [Recover After A Crash](../recover/recover-after-a-crash.md) abandons the stale runs and clears the stale claims that this list shows.
- **Next task:** [Resume After A Failed Batch](../recover/resume-after-a-failed-batch.md) runs a failed run again.
- **Task:** [Clear A Blocking Claim](../recover/clear-a-blocking-claim.md) releases one claim that blocks a writer.
- **Concept:** [Runs And Claims](../../concepts/runs-and-claims.md) explains each status of a run.
- **Reference:** [`ProductRecords.held_claims`][firecube.ProductRecords.held_claims] returns the claims from Python.
