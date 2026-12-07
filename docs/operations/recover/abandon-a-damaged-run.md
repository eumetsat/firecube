# Abandon A Damaged Run

Operators use this task to end a run whose record Firecube cannot read. After it, the run is `abandoned`, and the next ingest runs. Use it when `chunks runs list` shows the status `damaged`, or when an ingest names a damaged run. The examples show a run whose `run.json` is empty.

## Before You Begin

- Stop every process that writes for the run. The record cannot tell you the age of the run.
- Pass the product URI to every command with `--target`.
- If the product is on S3, configure the storage credentials.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

The reasons that make a run damaged are in [Run states](../../reference/control-plane-spec.md#run-states).

## Step 1: Find The Damaged Run

List the runs with the status `damaged`. The line below the row names the reason. The column `State` shows `-`, because a damaged run is never stale.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/damaged.zarr" \
      --status damaged
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-a3994d999ee64431964763adf0974d32 damaged    -        1     0     
      damaged: unreadable_run_meta
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-damaged-run") }}

## Step 2: Preview The Abandon

Pass the run id to `--run-id`. Add `--dry-run`. If the column `Parts` is above 0, the run has event segments, and the abandon removes its spans from the projection. The data stays in the store. In Python, pass `dry_run=True`. The result names the damage in `damage`, counts the segments in `event_segments` and sets `confirmation_required` to `True` when the abandon needs confirmation.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/damaged.zarr" \
      --run-id quickstart_plugin-host-a3994d999ee64431964763adf0974d32 \
      --reason "damaged record" \
      --dry-run
    ```

    ```text
    [dry-run] Would abandon run 'quickstart_plugin-host-a3994d999ee64431964763adf0974d32' for product 'quickstart_plugin' (reason: damaged record)
    [dry-run] Run 'quickstart_plugin-host-a3994d999ee64431964763adf0974d32' is damaged (unreadable_run_meta). It has 1 event segment(s). Abandoning it makes its spans leave the projection. The abandon needs --yes-i-really-mean-it.
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon", "preview-damaged-abandon") }}

## Step 3: Abandon The Run

!!! warning "The spans of the run leave the projection"
    Stop every process that writes for the run before this step.

Run the same command with `--yes-i-really-mean-it` instead of `--dry-run`. A damaged run with event segments needs the flag in a terminal too.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/damaged.zarr" \
      --run-id quickstart_plugin-host-a3994d999ee64431964763adf0974d32 \
      --reason "damaged record" \
      --yes-i-really-mean-it
    ```

    ```text
    Abandoned run quickstart_plugin-host-a3994d999ee64431964763adf0974d32 for quickstart_plugin
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon", "abandon-damaged-run") }}

## Step 4: Verify The Run And The Claims

List the runs. The run has the status `abandoned`. The abandon released the claims that only this run owned.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/damaged.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-a3994d999ee64431964763adf0974d32 abandoned  active   2     1     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "verify-damaged-abandoned") }}

The abandon leaves the attempt marker of the run. The next ingest refuses until the sweep removes the marker.

## Step 5: Remove The Attempt Marker

The sweep skips a damaged run and acts on every stale run of the product. Preview it with `--dry-run`. Then run it with `--yes-i-really-mean-it`.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/damaged.zarr" \
      --all-stale \
      --reason "damaged record" \
      --dry-run
    ```

    ```text
    [dry-run] Would abandon stale runs for quickstart_plugin:
      - quickstart_plugin-host-a3994d999ee64431964763adf0974d32
    ```

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/damaged.zarr" \
      --all-stale \
      --reason "damaged record" \
      --yes-i-really-mean-it
    ```

    ```text
    Abandoned stale runs for quickstart_plugin:
      Skipped already terminal:
        - quickstart_plugin-host-a3994d999ee64431964763adf0974d32
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "preview-damaged-marker-sweep") }}

    {{ python_example("ProductChunkRuns.abandon_stale", "sweep-damaged-marker") }}

## Step 6: Run The Ingest Again

Run the original command with `--option resume_existing=true`. Keep the `--write-mode` of the first run.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/damaged.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option resume_existing=true
    ```

    The command prints a JSON summary. The summary begins with these lines:

    ```text
    {
      "plugin": "quickstart_plugin",
      "output_format": "zarr",
      "stored_at": "file:///tmp/firecube-docs/out/damaged.zarr",
      "files": 14,
      "bytes": 4762,
      "duration_s": 0.0071184635162353516,
      "schema_version": "v1",
      "metrics": {
    ```

=== "Python"

    {{ python_example("Product.ingest", "resume-after-damaged-run") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The abandon exits 2 and names `--yes-i-really-mean-it` | The run has event segments, and the command got no confirmation. | Run the abandon again with the flag. |
| The abandon exits 1 and says that the claims could not be listed | Firecube recorded the abandon but did not release the claims. | Fix the listing error. Run the same abandon again. |
| The sweep prints `Would skip damaged` or `Skipped damaged` | The sweep never abandons a damaged run on its age. | Abandon the run by its id, as in step 3. |
| `chunks list` or `chunks compact rebuild` exits 1 and names a `complete` run | An event segment of the run does not parse. The abandon changes nothing for it. | The abandon exits 0 and leaves the run `complete`. This version has no command that fixes such a run. |

## What's Next

- **Next task:** [Resume After A Failed Batch](resume-after-a-failed-batch.md) keeps the batches that an earlier run wrote.
- **Task:** [Recover After A Crash](recover-after-a-crash.md) sweeps every stale run and claim at once.
- **Task:** [Abandon A Stuck Run](abandon-a-stuck-run.md) ends a run that Firecube can read.
- **Concept:** [Runs And Claims](../../concepts/runs-and-claims.md) explains the status of a run.
- **Reference:** [Run states](../../reference/control-plane-spec.md#run-states) lists the reasons that make a run damaged.
