# Recover Runs And Claims

Use this page when ingestion failed, a kill stopped a command, or a writer left
a blocking claim behind.

## Set The Product Name

Set the logical product name used during ingestion:

```bash
PRODUCT_NAME="MY_PRODUCT"
```

## Inspect Runs

Pass the product URI through `--target` for every ChunkManager command on
this page. This binds the command directly to the product without a storage
configuration.

Start by listing runs:

```bash
firecube chunks runs list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

A stuck run usually appears as `started`:

```text
Run ID                               Status     State    Parts Events
--------------------------------------------------------------------------------
docs-started-run                     started    active   1     1
```

Confirm the original process is no longer active before abandoning the run.
Abandon a run only after its process has stopped. An abandoned run whose process still writes is not excluded by the maintenance claim.

If the run is already `failed`, go to
[Recover From A Failed Batch](#recover-from-a-failed-batch).

## Recover After A Killed Maintenance Run

Use this section when a kill stopped a maintenance command. A kill is a
SIGKILL or a pod eviction. Ctrl-C is not a kill. After Ctrl-C, the command
exits 130, records the run as `failed` and releases its claim. Run the command
again. `snapshot take` is the exception. It records no run and takes no claim.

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
5. Run the same command again.

In the table, "sweep" means two commands. Run `chunks runs abandon --all-stale`
and then `chunks claims clear --all-stale`, once for each store that holds a
claim. [Post-Crash Recovery](post-crash-recovery.md) previews and commits the
sweep. "Clear the claim" means the steps of
[Clear A Blocking Claim](#clear-a-blocking-claim).

| Command | A kill leaves | Recovery | Then |
|---|---|---|---|
| `archive create` | The claim `<product>:maintenance:archive_create`. No run record until the command finishes the archive. A partial or whole archive file. | Sweep. The claim sweep clears the claim of a kill that left no run. | Inspect the archive file. See [Create Archives](../archive/create.md). Run the same command. |
| `archive restore` | The claim `<target>:maintenance:exclusive`. A `started` run `archive-restore-…`. A partial restore in the target. | Sweep. | Run the same command with `--overwrite`. |
| `snapshot take` | No claim and no run. Unreferenced snapshot files. A snapshot record that is not the latest. | None. | Run the same command. |
| `snapshot restore` | The claim `<product>:maintenance:exclusive`. A `started` run `snapshot-restore-…`. Some documents can be written. | Sweep. | Run the same command with the same snapshot id. The rerun plans from the live documents. |
| `release create` | The claim `<product>:maintenance:exclusive`. A `started` run `release-…`. A partial artifact. | Sweep. A clear of the claim alone is not enough, because the `started` run refuses the next run. | Inspect the release record and the artifact. See [Create A Release](../maintenance/create-a-release.md). Run the same command. |
| `zarr metadata apply` | The claim `<product>:maintenance:exclusive`. A `started` run `zarr-metadata-revision-…`. A journal. | If the killed run wrote its journal, clear the claim, or sweep. If the kill came before the journal, sweep. A clear alone leaves the attempt marker, and the rerun refuses. | After a clear, the rerun resumes the journal under the same run id. After the sweep, the rerun plans again under a new run id. |
| `zarr metadata set` | The claim `<product>:maintenance:exclusive`. A `started` run `zarr-metadata-revision-…`. | Sweep. A clear of the claim alone is not enough. | Run the same call. A document that the killed run wrote can make the new run report `outcome: adopted`. |
| `zarr rechunk` | The claim on the source and the claim on the output. A `started` run `rechunk-…` on the output. A journal. | If the killed run wrote its journal, clear both claims, or sweep both stores. If the kill came before the journal, sweep both stores. A clear alone leaves the attempt marker, and the rerun refuses. | After a clear, the rerun resumes the run under the same run id. After the sweep of a journaled run, the new run carries on the plan and records `resumed_from`. After the sweep of an unjournaled run, the new run plans afresh. |
| `zarr upgrade` | The claim `<product>:maintenance:exclusive`. A `started` run `upgrade-…`. A journal. A store that holds v2 and v3 documents. | Clear the claim, or sweep. | After a clear, the rerun resumes the run under the same run id. After the sweep, the new run carries on the plan and records `resumed_from` if the abandoned run left planned v3 documents. Otherwise it plans afresh and records no `resumed_from`. |

Do not abandon a run with `--run-id` when you want to rerun at once. The
abandon leaves the attempt marker of the run. Every maintenance command
except `snapshot take` refuses the next run until the sweep removes the marker. The refusal names the
sweep.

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

List claims before clearing anything:

```bash
firecube chunks claims list --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output when a claim exists:

```text
Product                  State    Owner                    Domain
--------------------------------------------------------------------------------------------
MY_PRODUCT               active   docs-started-run:F001    MY_PRODUCT:zarr_region:F001
MY_PRODUCT               active   docs-started-run:F002    MY_PRODUCT:zarr_region:F002
```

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

After you abandon the stuck run and clear every claim that remains, rerun
ingestion with `--option resume_existing=true`. This keeps the batches that
already succeeded:

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --product-name "$PRODUCT_NAME" \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --option resume_existing=true
```

## Recover From A Failed Batch

A run recorded as `failed` has already stopped and does not need to be
abandoned. Read the ingestion error and fix its cause before retrying.

For Zarr append ingestion with `--write-mode direct`, rerun the command in
[Resume Ingestion](#resume-ingestion), keeping the original plugin settings and
supplying all inputs needed to finish the run. With
`--option resume_existing=true`, successfully written timestamps are kept,
slots marked as failed are refilled, and new timestamps are appended.

Use `--option force_reingest=true` instead when previously written timestamps
also need replacement. Supply the corrected inputs for those timestamps;
Firecube overwrites them in place.

If a batch failed with `--write-mode staged`, rerun the original staged
command with `--option force_reingest=true` and all required inputs. The failed
run did not publish its staged data, so every batch must be written again.

After the retry, verify the new run:

```bash
firecube chunks runs list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

The new run should show `complete`. The earlier run remains `failed` in the
history.

Validate each affected Zarr group, replacing `data` with its group path:

```bash
firecube zarr validate \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --group data
```

Check that the JSON report has `is_valid: true` and the command exits 0. If it
exits 1, resolve the reported validation issues before using the product.

If the group is a time-indexed group, check that `arrays_checked` lists its
arrays. A report for such a group that checked no array is not valid. The
command exits 1 and `info_notes` holds this note:

```text
no array of data was checked: no time dimension found; pass --time-dim to name it
```

If you see the note, pass the time dimension of the plugin:

```bash
firecube zarr validate \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --group data \
  --time-dim time
```

Without `--time-dim`, the command finds the time dimension from the
`firecube_timestamp_state` array. A DirectZarr cube has no such array, so the
command then uses the marker of its time coordinate.

## An upgrade interrupted while an older writer ran

Use this section when a command refuses with the message below. The first
write of this version upgrades the control plane of a store that v0.1.8
wrote. In this case, the upgrade stopped after its fence. A v0.1.8 writer was
still active, and a run of the older release ended afterwards. Firecube does
not change such a store. It refuses, and you recover the store by hand.

The refusal reads:

```text
The upgrade of MY_PRODUCT was interrupted after its fence, and run <run id> of an older release ended after that. The schema.json still names the old layout. Do not repeat the command. Follow the recovery under the heading "An upgrade interrupted while an older writer ran" on the page docs/operations/chunk-manager/recover.md.
```

Do not repeat the command before you finish the recovery. The procedure
below was verified on a local directory. It was not tested on an object
store.

In the steps below, `R` is the `.firecube/` directory of the product. For
example, `R` is `/data/products/MY_PRODUCT.zarr/.firecube`.

1. Stop every writer of both versions. Copy the `.firecube/` directory
   to a safe place.
2. Read `R/schema.json`. If it names `"layout": "ledger-v1"`, stop. The
   upgrade finished and this procedure does not apply.
3. List the files `R/ledger/*/*.json`. If the `"op"` of an entry is neither
   `upgrade:<run id>` nor `upgrade-fence`, stop and report the entry.
4. Read the fence run id. It is the `"run_id"` of the entry whose `"op"` is
   `upgrade-fence`. Its usual value is `ledger-upgrade`.
5. Delete every file under `R/checkpoint/` except
   `.firecube-claims.lock`.
6. Delete the files that match `R/attempts/*~ffffffffffffffffffffffffffffffff.json`.
7. Delete the directory `R/runs/<fence run id>/`.
8. Delete the files `R/ledger/*/*.json` from the highest number down. Keep
   every `.firecube-claims.lock` file and `R/product.json`.
9. Run the command again. The first write upgrades the store.

If an interruption stops the deletions, finish the procedure from step 1.
After the recovery, a run of this version finds the same runs, ledger,
spans and slots as a store where no crash happened. Timestamps differ.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| Refusal: "The upgrade of MY_PRODUCT was interrupted after its fence" | The upgrade stopped, and a run of v0.1.8 ended after it. The store still names the old layout. | Do not repeat the command. Follow [An upgrade interrupted while an older writer ran](#an-upgrade-interrupted-while-an-older-writer-ran). |
| `started` run blocks resume | Firecube cannot prove the old process is dead. | Verify the process is gone, then use `chunks runs abandon`. It also releases the claims that only this run owns. |
| A maintenance command refuses after a kill and names a claim or an attempt marker | The kill left the claim, a `started` run and its marker. An abandon by `--run-id` leaves the marker. | Follow [Recover After A Killed Maintenance Run](#recover-after-a-killed-maintenance-run). |
| `chunks runs abandon` exits 1 with "could not be listed" | Firecube recorded the abandon but could not list the claims. | Fix the listing error, then run the same abandon again. |
| `Left claim` line after an abandon | More than one run can own the claim, or another writer replaced it. | Inspect the current owner with `chunks claims list`. Verify that writer is stopped, then use `chunks claims clear`. |
| Claim remains after crash | No abandon covers the claim. | Verify no writer is active, then use `chunks claims clear`. |
| Claim does not look stale | The heartbeat timestamp is still recent. | Use `--force` only if the writer is gone. |
| Run records `failed` with `ClaimLostError` | Another writer replaced a claim of the run. The run admits no further batch. Writes already in flight can finish. Firecube skips the recovery of the failed group. | Find the other writer and wait until it stops. Inspect the group, because it can hold part of a batch and data of the other writer. Then [recover the failed batch](#recover-from-a-failed-batch). |
| `ClaimReleaseError`: the claim "was not released" | A heartbeat write was still in flight when the run released the claim. The record stays and goes stale. | Confirm the process has stopped. Wait until the claim is stale, then use `chunks claims clear`. |
| `chunks claims clear` exits 1 and keeps the claim | Another writer took the claim after the command read it. | List the claims again. Confirm that the new owner is stopped, then clear the claim. |
| Claim operations fail with `ConfigurationError` on a storage other than `file` and `s3` | The storage cannot write conditionally, so Firecube refuses to acquire, renew or read a claim record. A listing of a missing or empty claims directory still returns no claims. | Use a `file://` or `s3://` product. Do not read an empty listing on such a storage as proof that no writer is active. |
| `ProductUnderMaintenanceError`: `Product MY_PRODUCT is under exclusive maintenance by <owner> (claim MY_PRODUCT:maintenance:exclusive), so <run> is refused. Retry when that maintenance has finished.` | A maintenance run holds the exclusive claim of the product. At run start, Firecube refuses the new run and records it as failed. An index rebuild is refused before any run exists. | Wait for the maintenance run to finish. Then start the run again. If the message says the claim is stale, verify that the owner process is gone. Abandon a run only after its process has stopped. Then follow [Abandon A Stuck Run](#abandon-a-stuck-run) with the owner as `--run-id`. Or follow [Clear A Blocking Claim](#clear-a-blocking-claim) with `--domain MY_PRODUCT:maintenance:exclusive`. |
| Run ends with `status=failed` and "later batch(es) were not attempted" | Append ingestion stopped before processing all inputs. | Fix the reported error, then [recover the failed batch](#recover-from-a-failed-batch). |
| Rerun refused: "spans from a failed run exist" | The retry needs an explicit choice about keeping earlier work. | Follow [Recover From A Failed Batch](#recover-from-a-failed-batch) for the original write mode. |
| Append refuses an insertion | An incoming timestamp is absent from the target but earlier than its latest timestamp. | Rebuild a new target from all required inputs in chronological order. Resume, force-reingest, and span deletion cannot enable insertion into the existing time coordinate. |

## Next Steps

- **[Inspect ChunkManager State](inspect.md)** — confirm current runs and claims
- **[Delete And Reingest](delete.md)** — remove a written span or range during recovery
