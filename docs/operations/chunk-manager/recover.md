# Recover Runs And Claims

Use this page when a kill stopped a command or a writer left a blocking claim behind. It is for operators who must free a product before they run a command again.

If a run recorded `failed`, use [Resume After A Failed Batch](../recover/resume-after-a-failed-batch.md). If a crash left many stale runs, use [Post-Crash Recovery](post-crash-recovery.md). If a run has the status `damaged`, use [Abandon A Damaged Run](../recover/abandon-a-damaged-run.md).

## Inspect Runs

Pass the product URI through `--target` for every ChunkManager command on
this page. This binds the command directly to the product without a storage
configuration.

List the runs and the claims first. [Inspect ChunkManager State](inspect.md#list-runs) shows the commands and the output. A stuck run usually has the status `started`.

Confirm the original process is no longer active before abandoning the run.
Abandon a run only after its process has stopped. An abandoned run whose process still writes is not excluded by the maintenance claim.

For the meaning of the statuses and of the word stale, see [Runs, Claims And Staleness](../../concepts/runs-and-claims.md).

## Recover After A Killed Maintenance Run

Use this section when a kill stopped a maintenance command. A kill is a
SIGKILL or a pod eviction. Ctrl-C is not a kill. See
[Interrupt And Kill](../../concepts/maintenance-runs.md#interrupt-and-kill)
for what Ctrl-C does.

A kill leaves up to three things behind:

- The claim that the command held.
- A run with the status `started`, once the command recorded its start.
- The attempt marker of that run.

The claim and the marker go stale 120 seconds after the last heartbeat of the
killed process. A kill after the completion record leaves a `complete` run and
its claim. The sweep releases that claim.

1. Make sure that no process of the command still runs.
2. List the runs and the claims. Find the command in the table below.
3. Wait until the claim shows `stale`. A claim that is not stale needs
   `--force`.
4. Do the recovery of the row.
5. Run the same command again. If the row of the table says not to, do not run it. A completed `archive create` run is not run again.

In the table, "sweep" means two commands. Run `chunks runs abandon --all-stale`
and then `chunks claims clear --all-stale`, once for each store that holds a
claim. [Post-Crash Recovery](post-crash-recovery.md) previews and commits the
sweep. "Clear the claim" means the steps of
[Clear A Blocking Claim](#clear-a-blocking-claim).

| Command | A kill leaves | Recovery | Then |
|---|---|---|---|
| `archive create` | The claim `<product>:maintenance:archive_create`. No run record until the command finishes the archive. A partial or whole archive file. | Sweep. The claim sweep clears the claim of a kill that left no run. | Run `firecube archive validate` on the archive file. Delete an archive that is not valid. If `chunks runs list` shows a `complete` `archive-create` run, keep the archive and do not run the command again. Otherwise run the same command. See [Create Archives](../archive/create.md#recover-from-a-kill). |
| `archive restore` | The claim `<target>:maintenance:exclusive`. A `started` run `archive-restore-…`. A partial restore in the target. | Sweep. | Run the same command with `--overwrite`. |
| `snapshot take` | No claim and no run. Unreferenced snapshot files. A snapshot record that is not the latest. | None. | Run the same command. |
| `snapshot restore` | The claim `<product>:maintenance:exclusive`. A `started` run `snapshot-restore-…`. Some documents can be written. | Sweep. | Run the same command with the same snapshot id. The rerun plans from the live documents. |
| `release create` | The claim `<product>:maintenance:exclusive`. A `started` run `release-…`. A partial artifact. | Sweep. A clear of the claim alone is not enough, because the `started` run refuses the next run. | Inspect the release record and the artifact. See [Inspect The Release After A Kill](../releases/create.md#inspect-the-release-after-a-kill). Run the same command. |
| `zarr metadata apply` | The claim `<product>:maintenance:exclusive`. A `started` run `zarr-metadata-revision-…`. A journal. | If the killed run wrote its journal, clear the claim, or sweep. If the kill came before the journal, sweep. A clear alone leaves the attempt marker, and the rerun refuses. | After a clear, the rerun resumes the journal under the same run id. After the sweep, the rerun plans again under a new run id. |
| `zarr metadata set` | The claim `<product>:maintenance:exclusive`. A `started` run `zarr-metadata-revision-…`. | Sweep. A clear of the claim alone is not enough. | Run the same call. A document that the killed run wrote can make the new run report `outcome: adopted`. |
| `zarr rechunk` | The claim on the source and the claim on the output. A `started` run `rechunk-…` on the output. A journal. | If the killed run wrote its journal, clear both claims, or sweep both stores. If the kill came before the journal, sweep both stores. A clear alone leaves the attempt marker, and the rerun refuses. | After a clear, the rerun resumes the run under the same run id. After the sweep of a journaled run, the new run carries on the plan and records `resumed_from`. After the sweep of an unjournaled run, the new run plans afresh. |
| `zarr upgrade` | The claim `<product>:maintenance:exclusive`. A `started` run `upgrade-…`. A journal. A store that holds v2 and v3 documents. | Clear the claim, or sweep. | After a clear, the rerun resumes the run under the same run id. After the sweep, the new run carries on the plan and records `resumed_from` if the abandoned run left planned v3 documents. Otherwise it plans afresh and records no `resumed_from`. |

Do not abandon a run with `--run-id` when you want to rerun at once. The
abandon leaves the attempt marker of the run. Every maintenance command
except `snapshot take` refuses the next run until the sweep removes the marker. The refusal names the
sweep. An ingest refuses too. See [After An Interrupted Ingest](#after-an-interrupted-ingest).

If a refusal names a run with the status `damaged`, the sweep skips that run. Abandon it by its id. See [Abandon A Damaged Run](../recover/abandon-a-damaged-run.md).

## Abandon A Stuck Run

Preview the operation:

```bash
firecube chunks runs abandon \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --run-id docs-started-run \
  --reason "process is no longer active" \
  --dry-run
```

Expected output:

```text
[dry-run] Would abandon run 'docs-started-run' for product 'MY_PRODUCT' (reason: process is no longer active)
```

Abandon the run in a non-interactive shell:

```bash
firecube chunks runs abandon \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --run-id docs-started-run \
  --reason "process is no longer active" \
  --yes-i-really-mean-it
```

Expected output:

```text
Abandoned run docs-started-run for MY_PRODUCT
Released claim MY_PRODUCT:zarr_region:F001
Released claim MY_PRODUCT:zarr_region:F002
```

The abandon also releases the write claims that only this run owns. Each
`Released claim` line names the domain of one released claim.

The abandon keeps a claim and prints a `Left claim` line in two cases. More
than one run can own the claim, or another writer replaced the claim during
the release:

```text
Left claim MY_PRODUCT:zarr_region:F001
```

Do not clear a left claim blindly. List the claims to see the current owner.
Confirm that its writer is stopped, then clear the claim. See
[Clear A Blocking Claim](#clear-a-blocking-claim).

If the run is already terminal, the command keeps its status. It still
releases the claims that the run owns. The abandon of a completed run does not
undo the completion.

The abandon by `--run-id` leaves the attempt marker of the run. Only the stale
sweep removes it. A maintenance command refuses while the marker exists. See
[Recover After A Killed Maintenance Run](#recover-after-a-killed-maintenance-run).

### After An Interrupted Ingest

An ingest that Ctrl-C or SIGTERM stopped leaves its run `started`. The next
ingest is refused until the marker is gone. The abandon alone does not lift
the refusal. Waiting alone does not lift it either.

1. Confirm that no process of the interrupted ingest runs.
2. Abandon the run with the command above and `--yes-i-really-mean-it`.
3. Wait until the last heartbeat of the marker is more than 120 seconds old. If the writer stopped more than 120 seconds ago, the marker is already stale. Do not wait.
4. Sweep the marker:

   ```bash
   firecube chunks runs abandon \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --all-stale \
     --reason "interrupted ingest" \
     --yes-i-really-mean-it
   ```

5. Run the ingest again.

The age of the marker counts from its last heartbeat, which the abandon keeps.
A sweep while the last heartbeat is less than 120 seconds old prints
`No stale runs found.` It removes nothing. Run it again later. After the sweep removes the marker, the
output lists the run under `Skipped already terminal`.

Verify:

```bash
firecube chunks runs list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output:

```text
Run ID                               Status     State    Parts Events
--------------------------------------------------------------------------------
docs-started-run                     abandoned  active   2     2
```

The `State` column reads `active` for an abandoned run. The column judges a started run by its age.

### If The Claims Cannot Be Listed

If Firecube cannot list the claims of the product, it still records the
abandon. The command then exits 1 and releases no claim:

```text
Error: The write claims of MY_PRODUCT could not be listed: [Errno 13] Permission denied: '/data/products/MY_PRODUCT.zarr/.firecube/claims'.
Run docs-started-run is recorded abandoned; run the abandon again to release its claims:
  firecube chunks runs abandon --target file:///data/products/MY_PRODUCT.zarr --run-id docs-started-run --reason "<reason>"
```

Fix the cause of the listing error. Then run the same abandon command again:

```text
Run docs-started-run already terminal with status=abandoned
Released claim MY_PRODUCT:zarr_region:F001
Released claim MY_PRODUCT:zarr_region:F002
```

## Inspect Claims

List the claims before you clear anything. [Inspect ChunkManager State](inspect.md#list-claims) shows the command and the output.

The `Domain` value is the exact value to pass to `--domain`.

## Clear A Blocking Claim

Use `chunks claims clear` for a claim that no single run owns. The abandon
leaves such a claim in place and prints it as `Left claim`. A successor can
also own a left claim now. Verify that the current owner is stopped before
you clear it.

Clear a stale claim in non-interactive context:

```bash
firecube chunks claims clear \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --domain MY_PRODUCT:zarr_region:F001 \
  --yes-i-really-mean-it
```

Use `--force` only after verifying no writer is active and the claim must be
cleared even though it does not look stale:

```bash
firecube chunks claims clear \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --domain MY_PRODUCT:zarr_region:F001 \
  --force \
  --yes-i-really-mean-it
```

Expected output:

```text
Cleared claim for MY_PRODUCT:zarr_region:F001
```

If another writer took the claim after the command read it, the command exits
1 and keeps that claim. Do not delete `.firecube/claims/.firecube-claims.lock`.

On S3, a `released` record stays in `.firecube/claims/`. It is harmless. The
next acquisition of the domain replaces it.

Verify:

```bash
firecube chunks claims list --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output:

```text
No claims found.
```

## Resume Ingestion

After you abandon the stuck run, sweep its marker and clear every claim that remains, rerun ingestion with `--option resume_existing=true`. The command is in [Resume Ingestion](../recover/resume-after-a-failed-batch.md#resume-ingestion).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| Refusal: "The upgrade of MY_PRODUCT was interrupted after its fence" | The upgrade stopped, and a run of v0.1.8 ended after it. The store still names the old layout. | Do not repeat the command. Follow [Finish An Interrupted Upgrade](../recover/recover-interrupted-upgrade.md). |
| `started` run blocks resume | Firecube cannot prove the old process is dead. | Verify the process is gone, then use `chunks runs abandon`. It also releases the claims that only this run owns. The marker stays: follow [After An Interrupted Ingest](#after-an-interrupted-ingest). |
| `chunks runs list --status damaged` shows a run | Firecube cannot read the record of the run. The sweep skips it. | Follow [Abandon A Damaged Run](../recover/abandon-a-damaged-run.md). |
| Many runs and claims are stale after a crash | A cluster failure stopped many writers. | Follow [Post-Crash Recovery](post-crash-recovery.md). |
| A maintenance command refuses after a kill and names a claim or an attempt marker | The kill left the claim, a `started` run and its marker. An abandon by `--run-id` leaves the marker. | Follow [Recover After A Killed Maintenance Run](#recover-after-a-killed-maintenance-run). |
| `chunks runs abandon` exits 1 with "could not be listed" | Firecube recorded the abandon but could not list the claims. | Fix the listing error, then run the same abandon again. |
| `Left claim` line after an abandon | More than one run can own the claim, or another writer replaced it. | Inspect the current owner with `chunks claims list`. Verify that writer is stopped, then use `chunks claims clear`. |
| Claim remains after crash | No abandon covers the claim. | Verify no writer is active, then use `chunks claims clear`. |
| Claim does not look stale | The heartbeat timestamp is still recent. | Use `--force` only if the writer is gone. |
| Run records `failed` with `ClaimLostError` | Another writer replaced a claim of the run. The run admits no further batch. Writes already in flight can finish. Firecube skips the recovery of the failed group. | Find the other writer and wait until it stops. Inspect the group, because it can hold part of a batch and data of the other writer. Then [recover the failed batch](../recover/resume-after-a-failed-batch.md). |
| `ClaimReleaseError`: the claim "was not released" | A heartbeat write was still in flight when the run released the claim. The record stays and goes stale. | Confirm the process has stopped. Wait until the claim is stale, then use `chunks claims clear`. |
| `chunks claims clear` exits 1 and keeps the claim | Another writer took the claim after the command read it. | List the claims again. Confirm that the new owner is stopped, then clear the claim. |
| Claim operations fail with `ConfigurationError` on a storage other than `file` and `s3` | The storage cannot write conditionally, so Firecube refuses to acquire, renew or read a claim record. A listing of a missing or empty claims directory still returns no claims. | Use a `file://` or `s3://` product. Do not read an empty listing on such a storage as proof that no writer is active. |
| `ProductUnderMaintenanceError`: `Product MY_PRODUCT is under exclusive maintenance by <owner> (claim MY_PRODUCT:maintenance:exclusive), so <run> is refused. Retry when that maintenance has finished.` | A maintenance run holds the exclusive claim of the product. At run start, Firecube refuses the new run and records it as failed. An index rebuild is refused before any run exists. | Wait for the maintenance run to finish. Then start the run again. If the message says the claim is stale, verify that the owner process is gone. Abandon a run only after its process has stopped. Then follow [Abandon A Stuck Run](#abandon-a-stuck-run) with the owner as `--run-id`. Or follow [Clear A Blocking Claim](#clear-a-blocking-claim) with `--domain MY_PRODUCT:maintenance:exclusive`. See [Exclusive Maintenance](../../concepts/maintenance-runs.md). |
| Run ends with `status=failed` and "later batch(es) were not attempted" | Append ingestion stopped before processing all inputs. | Fix the reported error, then [recover the failed batch](../recover/resume-after-a-failed-batch.md). |
| Rerun refused: "spans from a failed run exist" | The retry needs an explicit choice about keeping earlier work. | Follow [Resume After A Failed Batch](../recover/resume-after-a-failed-batch.md) for the original write mode. |
| Append refuses an insertion | An incoming timestamp is absent from the target but earlier than its latest timestamp. | See [Resume After A Failed Batch](../recover/resume-after-a-failed-batch.md#failure-recovery). |

## Next Steps

- **Next task:** [Inspect ChunkManager State](inspect.md). Confirm current runs and claims.
- **Next task:** [Resume After A Failed Batch](../recover/resume-after-a-failed-batch.md). Rerun ingestion after a failed run.
- **Task:** [Post-Crash Recovery](post-crash-recovery.md). Sweep many stale runs and claims.
- **Task:** [Delete Spans And Reingest A Range](delete.md). Remove a written span or range during recovery.
