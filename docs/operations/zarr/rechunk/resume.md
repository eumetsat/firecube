# Resume A Rechunk

Operators use this task to finish a `firecube zarr rechunk` that stopped before it ended. After it, the output holds the verified copy, or you know which refusal blocks the run.

## Before You Begin

- Make sure that no process of the command still runs.
- Keep the source, its pin, the layout, `--workers` and `--memory-budget` of the first run. The output records a journal of the plan before the first chunk, and the rerun carries on from it. A newer snapshot with an inventory does not change the pin of the journal.
- If the command stopped with an error or with Ctrl-C (exit 130), it released its claims and recorded the run `failed`. Go to step 3. See [Interrupt And Kill](../../../concepts/maintenance-runs.md#interrupt-and-kill).

A kill is a SIGKILL or a pod eviction. It leaves a claim on the source, a claim on the output and a `started` run on the output. The examples resume a copy that a SIGKILL stopped after the journal. They use `out/quickstart_plugin_out.zarr` as the source and `out/series.zarr` as the output. On S3, substitute your target URI.

## Step 1: Find The Stopped Run

List the runs of the output. A run that a kill stopped has the status `started`. The column `State` reads `stale` 120 seconds after the last heartbeat of the killed process:

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/series.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    rechunk-70342252-3531-443f-a62c-9cbee64b8917 started    stale    1     1     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-stopped-rechunk-runs") }}

## Step 2: Release The Stale Claims

Release the claim on the source and the claim on the output. The command releases a claim only when it is stale. Without `--yes-i-really-mean-it`, it lists the stale claims and releases none. For the sweep that abandons the run instead, see [Recover After A Killed Maintenance Command](../../recover/recover-after-a-killed-maintenance-command.md).

=== "CLI"

    ```bash
    firecube chunks claims clear \
      --all-stale \
      --yes-i-really-mean-it \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Previewed stale claims:
      - quickstart_plugin:maintenance:exclusive
    Cleared stale claims:
      - quickstart_plugin:maintenance:exclusive
    Skipped fresh claims: 0
    Skipped missing claims: 0
    ```

    ```bash
    firecube chunks claims clear \
      --all-stale \
      --yes-i-really-mean-it \
      --target "file://${PWD}/out/series.zarr"
    ```

    ```text
    Previewed stale claims:
      - quickstart_plugin:maintenance:exclusive
    Cleared stale claims:
      - quickstart_plugin:maintenance:exclusive
    Skipped fresh claims: 0
    Skipped missing claims: 0
    ```

=== "Python"

    {{ python_example("ProductChunkClaims.clear_stale", "clear-stale-after-rechunk-kill") }}

## Step 3: Run The Same Command Again

Run the command of the first run, with the same options. The rerun prints the line `resuming the plan of rechunk run <run id>` and carries on. Before the documents, the rerun deletes the write temporaries that the kill left in a local output.

=== "CLI"

    ```bash
    firecube zarr rechunk \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/out/series.zarr" \
      --chunks timestamp=2,latitude=2,longitude=3
    ```

    ```text
    memory budget 2147483648 bytes, 4 workers
    source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 6d067add6d0a15039a673b03a43b8364866a50d7edf12ddf43766cec6231ec1e, held by its inventory; 6 arrays, layout sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb; 4 workers
    resuming the plan of rechunk run rechunk-70342252-3531-443f-a62c-9cbee64b8917
    copied array default/firecube_timestamp_state: 2 units, band_pull
    copied array default/humidity_pct: 2 units, band_pull
    copied array default/latitude: 1 units, direct_pull
    copied array default/longitude: 1 units, direct_pull
    copied array default/temperature_c: 2 units, band_pull
    copied array default/timestamp: 2 units, band_pull
    wrote 8 of 8 documents, the root last
    verified: the output equals the source bit for bit on 6 arrays
    verified: the source matches snapshot 6d067add6d0a15039a673b03a43b8364866a50d7edf12ddf43766cec6231ec1e
    after snapshot c3b4655c0dc0f82d7c583ca2332d03f1a692f732861d4e4dff4d0cdb02236b19
    completeness record .firecube/runs/rechunked-70342252-3531-443f-a62c-9cbee64b8917/plan.json
    rechunked quickstart_plugin into file:///tmp/firecube-docs/out/series.zarr in run rechunk-70342252-3531-443f-a62c-9cbee64b8917
    ```

=== "Python"

    {{ python_example("ProductZarr.rechunk", "resume") }}

After a clear, the rerun resumes the run under the same run id. If a run is `failed` or `abandoned`, the rerun continues under a new run id and records the old one in `resumed_from`. If the output already holds the complete copy, the command reports `already-complete` and exits 0.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Cannot run zarr_rechunk for product …: active write claim(s) exist` (exit 1) | A running process holds the claim, or a kill left it and the heartbeat is not stale yet. The dry run refuses the same way. | Wait until the claim is `stale`. Then follow step 2. The message names the command that frees the claim. |
| `non-terminal or unreadable run(s) exist` (exit 1) | A run with the status `started`, or a damaged run, blocks the rechunk. | Run the `chunks runs abandon` command that the message prints. Run the rechunk again. |
| `resume it with the same values` (exit 1) | The journal records other `--workers` or `--memory-budget` values. | Run the command with the values of the first run. |
| `exists and its rechunk run … copies` (exit 1) | The output holds another source, pin or layout, or objects with no journal. | Run the first command again, or choose a new `--output`. |
| `The scratch location … lies inside the product …` (exit 2) | The scratch location in the journal lies inside a product. | Restore a safe saved location, or write a new copy to a new output. |
| A storage error such as a full disk (exit 4) | The storage failed during the copy. The run is `failed`. | Fix the storage. Run the same command again. |
| `Zstd decompression error` (exit 70) | A chunk of the source cannot be read. The run is `failed`. | Restore the chunk. Run the rechunk again. |
| `Aborted!` (exit 130) | You pressed Ctrl-C. | Read the status with `chunks runs list`. If the run is `failed`, run the same command again. |
| A local scratch location keeps empty directories after a two-stage copy | The `obstore` driver deletes no directory. | Delete the empty directories by hand. |

## What's Next

- **Next task:** [Verify A Rechunked Product](verify.md) verifies the output after the run ends.
- **Task:** [Recover After A Killed Maintenance Command](../../recover/recover-after-a-killed-maintenance-command.md) clears a claim or sweeps a run.
- **Concept:** [Interrupt And Kill](../../../concepts/maintenance-runs.md#interrupt-and-kill) explains what Ctrl-C and a kill leave behind.

