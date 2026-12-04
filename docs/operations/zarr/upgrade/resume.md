# Resume An Interrupted Upgrade

Operators use this task to finish a `firecube zarr upgrade` that stopped before it ended. After it, the store is a Zarr v3 product again, or you know which refusal blocks the run.

## Before You Begin

- Make sure that no process of the command still runs.
- Stop every writer of the store until the upgrade ends.
- Make sure that you can write to the store.
- If the command stopped with an error or with Ctrl-C (exit 130), it released its claims and recorded the run `failed`. Go to step 3. See [Interrupt And Kill](../../../concepts/maintenance-runs.md#interrupt-and-kill).

While a run is unfinished, the store can hold both formats. Every data writer refuses such a store. The journal of the first run holds the plan. The rerun writes the v3 documents that are missing and deletes the v2 documents that remain. If the run stopped before it wrote its journal, the rerun plans the upgrade again.

A kill is a SIGKILL or a pod eviction. The examples resume an upgrade that a SIGKILL stopped after the v3 documents and before the deletion of the v2 documents. They use the sample store `out/legacy.zarr` of [Run The Zarr v2 To v3 Upgrade](run.md). On S3, substitute your target URI.

## Step 1: Find The Stopped Run

List the runs of the store. A run that a kill stopped has the status `started`. The column `State` reads `stale` 120 seconds after the last heartbeat of the killed process:

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/legacy.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    adopt-7a5a1409-50da-4fc4-a9ca-2a853371925e complete   active   2     2     
    upgrade-2f39a8a3-1081-431a-9e63-19c6e4986eb5 started    stale    1     1     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-stopped-upgrade-runs") }}

## Step 2: Release The Stale Claim

Release the claim of the killed run. The command releases a claim only when it is stale. For the sweep that abandons the run instead, see [Recover After A Killed Maintenance Command](../../recover/recover-after-a-killed-maintenance-command.md).

=== "CLI"

    ```bash
    firecube chunks claims clear \
      --all-stale \
      --yes-i-really-mean-it \
      --target "file://${PWD}/out/legacy.zarr"
    ```

    ```text
    Previewed stale claims:
      - legacy_product:maintenance:exclusive
    Cleared stale claims:
      - legacy_product:maintenance:exclusive
    Skipped fresh claims: 0
    Skipped missing claims: 0
    ```

=== "Python"

    {{ python_example("ProductChunkClaims.clear_stale", "clear-stale-after-upgrade-kill") }}

## Step 3: Run The Same Command Again

Run the same command again, with the same options:

=== "CLI"

    ```bash
    firecube zarr upgrade \
      --target "file://${PWD}/out/legacy.zarr" \
      --yes-i-really-mean-it
    ```

    ```text
    resuming the plan of upgrade run upgrade-2f39a8a3-1081-431a-9e63-19c6e4986eb5
    wrote 0 of 6 v3 documents
    verified: the v2 and v3 views are equal on 5 arrays
    deleted 13 of 13 v2 documents
    upgraded product legacy_product to Zarr v3 in run upgrade-2f39a8a3-1081-431a-9e63-19c6e4986eb5
    ```

=== "Python"

    {{ python_example("ProductZarr.upgrade", "resume") }}

After a clear, the rerun resumes the run under the same run id. A run that carries on the plan of a `failed` or abandoned run records that run in `resumed_from`. The line `wrote 0 of 6 v3 documents` means that the killed run wrote them all.

## Step 4: Check The Result

List the files of the store. Only `zarr.json` documents remain, and the chunks are unchanged:

```bash
find out/legacy.zarr -type f -not -path "*/.firecube/*" | sort
```

```text
out/legacy.zarr/humidity_pct/0.0.0
out/legacy.zarr/humidity_pct/zarr.json
out/legacy.zarr/latitude/0
out/legacy.zarr/latitude/zarr.json
out/legacy.zarr/longitude/0
out/legacy.zarr/longitude/zarr.json
out/legacy.zarr/temperature_c/0.0.0
out/legacy.zarr/temperature_c/zarr.json
out/legacy.zarr/timestamp/0
out/legacy.zarr/timestamp/zarr.json
out/legacy.zarr/zarr.json
```

Run the command once more. It prints `nothing to upgrade`. See [Run The Zarr v2 To v3 Upgrade](run.md#step-5-run-the-command-again).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `hold bytes that are neither its before nor its after state` (exit 1) | A document of an unfinished run changed after the plan. The message names the documents. | Restore the bytes of each named document. Run the command again. |
| `active write claim(s) exist` (exit 1) | A running process holds the claim, or the claim of the killed run is not stale yet. The dry run refuses the same way. | Wait until the claim is `stale`. Then follow step 2. The message names the command that frees the claim. |
| `non-terminal or unreadable run(s) exist` (exit 1) | A run with the status `started`, or a damaged run, blocks the rerun. | Run the command that the message prints. Run the upgrade again. |
| A storage error such as a full disk (exit 4) | The store failed a read or a write. The run is `failed`. | Fix the storage. Run the upgrade again. |
| `Aborted!` (exit 130) | You interrupted the command. | Read the status with `chunks runs list`. If the run is `failed`, run the upgrade again. |
| `holds both v3 and v2 metadata` in the refusal of a data writer (exit 2) | The upgrade is unfinished. | Run the upgrade again. |

For the refusals before the first write, see [Run The Zarr v2 To v3 Upgrade](run.md#failure-recovery).

## What's Next

- **Task:** [Run The Zarr v2 To v3 Upgrade](run.md) previews, runs and checks an upgrade.
- **Task:** [Recover After A Killed Maintenance Command](../../recover/recover-after-a-killed-maintenance-command.md) reads the runs and clears the claims of a killed command.
- **Concept:** [Zarr v2 To v3 Migration](../../../concepts/zarr-products/v2-to-v3.md) explains the reasons behind the rules.

