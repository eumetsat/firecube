# Clear A Blocking Claim

Operators use this task to release one write claim that no run owns or that an abandon left. After it, the writers that the claim refused can write. The examples show a product whose `archive create` a SIGKILL stopped.

## Before You Begin

- Stop every writer that can own the claim. Ask the scheduler, or use `ps` or `kubectl`.
- Wait 120 seconds after the kill. A claim is stale 120 seconds after its last heartbeat.
- Pass the product URI to every command with `--target`.
- Do not delete the guard file `.firecube-claims.lock`.
- If the product is on S3, configure the storage credentials.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

To release the claims of every stale run, see [Recover After A Crash](recover-after-a-crash.md).

## Step 1: List The Claims

The column `Domain` holds the value that `--domain` takes. The column `State` reads `stale` when you can clear the claim.

=== "CLI"

    ```bash
    firecube chunks claims list \
      --target "file://${PWD}/out/blocked.zarr"
    ```

    ```text
    Product                  State    Owner                    Domain
    --------------------------------------------------------------------------------------------
    quickstart_plugin        stale    archive-create-ad0ff0a2-6da3-47dd-8d4b-1c6f0e52ee22 quickstart_plugin:maintenance:archive_create
    ```

=== "Python"

    {{ python_example("ProductRecords.held_claims", "list-blocking-claim") }}

## Step 2: Preview The Stale Claims

Add `--all-stale` and no `--yes-i-really-mean-it` to list the stale claims. The command clears nothing.

=== "CLI"

    ```bash
    firecube chunks claims clear \
      --target "file://${PWD}/out/blocked.zarr" \
      --all-stale
    ```

    ```text
    Previewed stale claims:
      - quickstart_plugin:maintenance:archive_create
    Dry run only; no claims cleared.
    Skipped fresh claims: 0
    Skipped missing claims: 0
    ```

=== "Python"

    {{ python_example("ProductChunkClaims.clear_stale", "preview-claim-sweep") }}

## Step 3: Clear The Claim

!!! warning "A paused process can still own a stale claim"
    Stop every writer of the product before this step.

Pass the domain from step 1 to `--domain`. Add `--yes-i-really-mean-it`.

=== "CLI"

    ```bash
    firecube chunks claims clear \
      --target "file://${PWD}/out/blocked.zarr" \
      --domain quickstart_plugin:maintenance:archive_create \
      --yes-i-really-mean-it
    ```

    ```text
    Cleared claim for quickstart_plugin:maintenance:archive_create
    ```

=== "Python"

    {{ python_example("ProductChunkClaims.clear", "clear-blocking-claim") }}

!!! warning "`--force` is an operational bypass"
    The option `--force` skips the stale test of the claim. It is not a confirmation flag. Use it only on this command, and only after you verify that no writer is active.

## Step 4: Verify The Claim Is Gone

List the claims again.

=== "CLI"

    ```bash
    firecube chunks claims list \
      --target "file://${PWD}/out/blocked.zarr"
    ```

    ```text
    No claims found.
    ```

=== "Python"

    {{ python_example("ProductRecords.held_claims", "verify-claim-cleared") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Refusing to clear active claim …; rerun with --force to override.` (exit 1) | The heartbeat of the claim is fresh. A live process can own it. | Stop the writer. Wait until the claim is stale. Or add `--force` after you verify that no writer is active. |
| `Error: No claim found for product=… domain=…` (exit 1) | No claim holds the domain. | List the claims. Copy the domain from the column `Domain`. |
| The command exits 1 and keeps the claim | Another writer took the claim after the command read it. | List the claims again. Stop the new owner. Clear the claim. |
| `waited 30 s for the guard file …/.firecube-claims.lock and wrote nothing` (exit 4) | A process holds the claims guard or the attempts guard of a local product, often a suspended or stopped process. A write waits at most 30 s for the guard. A ledger append tries up to five times when the outcome of a create is unknown. With the guard held throughout, it can wait 150 s. Contention from other writers can lengthen the wait. The message names the pid of the holder, or says the holder is unknown. The write that timed out changed nothing. | Resume or stop the process. Run the command again. Do not delete the guard file. |
| A run still refuses after the clear | The attempt marker of the run stays after a clear. | Follow [Recover After A Killed Maintenance Command](recover-after-a-killed-maintenance-command.md). |

## What's Next

- **Task:** [Recover After A Killed Maintenance Command](recover-after-a-killed-maintenance-command.md) sweeps the run that the kill left.
- **Task:** [Abandon A Stuck Run](abandon-a-stuck-run.md) ends one run and releases its claims.
- **Concept:** [Runs And Claims](../../concepts/runs-and-claims.md) explains what a claim records.
- **Concept:** [Staleness](../../concepts/staleness.md) explains when Firecube counts a claim as stale.
