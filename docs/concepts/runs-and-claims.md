# Runs, Claims And Staleness

Read this page if you recover a product from `firecube chunks` output. It explains runs, claims, attempt markers and staleness. After it, you can say when Firecube counts a run or a claim as stale.

## Runs

A run is one execution of a command that writes to a product. An ingest is a run. A maintenance command that records its work is a run too.

Firecube keeps the record of a run in `run.json` under `.firecube/runs/`. A run has one of five statuses:

| Status | Meaning |
|---|---|
| `started` | The run began and has no end record. |
| `complete` | The run ended and recorded its completion. |
| `failed` | The run ended with an error. A maintenance command that Ctrl-C interrupts also records `failed`. |
| `abandoned` | An operator or a sweep ended the run with `chunks runs abandon`. |
| `damaged` | Firecube cannot read the record of the run as a valid record. |

A `started` run or a `damaged` run blocks a new writer of the product. Two exceptions exist. A slot-range run of `DirectZarrIngestor` can start beside an active run if its range is disjoint or its group differs. A run with `force_reingest` skips the check. See [Concurrent Runs](parallelism.md#concurrent-runs) for the admission rule. See [Abandon A Damaged Run](../operations/chunk-manager/abandon-damaged-run.md) for the damaged case.

## Claims

A claim is a record under `.firecube/claims/` that gives one owner the right to write one write domain. A write domain is an area of the product, such as one Zarr region. The domain `MY_PRODUCT:zarr_region:F001` is an example. Only one owner holds a domain at a time.

The owner of a claim is the run that took it. A run releases its claims when it ends. A run that is killed cannot release them.

## Attempt Markers

An attempt marker is a file under `.firecube/attempts/`. It exists while an attempt of a run has not ended. The attempt renews a heartbeat in the marker every 30 seconds. A reader uses the heartbeat to judge whether the attempt still runs.

## An Interrupted Ingest

An ingest that you stop with Ctrl-C or SIGTERM does not record an end for its run. The run stays `started`.

| Signal | Exit code | Run status | Claims | Attempt marker |
|---|---|---|---|---|
| Ctrl-C (SIGINT) | 130 | `started` | Released | Stays |
| SIGTERM | 143 | `started` | Held | Stays |

The same result holds for `--write-mode direct` and `--write-mode staged`.

The code explains the result. The failure handler of an ingest catches `Exception`. `KeyboardInterrupt` is not an `Exception`, so the handler never records the failure. The ingest has no handler for SIGTERM, so the process ends without a release.

The next ingest of the product is refused with exit code 1. The message starts with `Non-terminal run(s) [...] exist for product`. Firecube does not resume the interrupted run.

An abandon of the run by `--run-id` does not lift the refusal. The abandon sets the run to `abandoned`. It also writes a tombstone into the attempt marker of the run. A tombstone keeps its run counted as unfinished, whatever its age. After SIGTERM, the abandon also releases the claim of the run.

Waiting alone does not lift the refusal either. Only the stale sweep removes the tombstone. The sweep acts on a marker whose last heartbeat is more than 120 seconds old. The abandon keeps that heartbeat. The age counts from the last heartbeat of the attempt, not from the abandon. Before that, the sweep finds no stale run and removes nothing.

After the sweep removes the tombstone, the next ingest runs and writes complete data.

See [Abandon A Stuck Run](../operations/chunk-manager/recover.md#abandon-a-stuck-run) for the commands.

A maintenance command behaves in another way. See [Interrupt And Kill](maintenance-runs.md#interrupt-and-kill).

## Staleness

Firecube cannot prove that a process is dead. It judges the age of the last sign of life instead.

- A claim is stale when its last heartbeat is older than the threshold in its claim record. A new claim records 120 seconds by default.
- An attempt marker is stale 120 seconds after its last heartbeat. This value is fixed.
- A run that has a marker is stale when its marker is stale.
- A run that has no marker is stale 3600 seconds after the last update of its record.

The 120 seconds of a claim and the 3600 seconds of a run are defaults. The record of a claim stores its own threshold.

A run that has ended is never stale. A damaged run is never stale, because Firecube cannot trust its age.

A stale claim can still belong to a live process, for example one that was paused. Stop every writer before you release a claim. The sweeps in [Post-Crash Recovery](../operations/chunk-manager/post-crash-recovery.md) act on stale state only.

## The State Column

The `State` column of `firecube chunks runs list` reports the age of a run. It does not report a live process. `active` can mean an ended run. See [List Runs](../operations/chunk-manager/inspect.md#list-runs) for the three values.

This example lists the runs of a product after six ingests. Every run has the status `complete`. The `State` column shows `active` for each, because the column reports age and not the end of a run:

```console
firecube chunks runs list --target file:///data/products/p.zarr
```

```text
Run ID                               Status     State    Parts Events
--------------------------------------------------------------------------------
e2e_zarr-host-7a1086b7db724aaf90753a6b37a19a1e complete   active   2     3
e2e_zarr-host-0f9c6f7ba7d84eccbfb113648f213c64 complete   active   2     3
e2e_zarr-host-dae10c9d8b154ff895783032f6bccd8f complete   active   2     3
e2e_zarr-host-7282db4cf051466c906637d1fdad7b7a complete   active   2     3
e2e_zarr-host-f068ee8497034d2ea46e34b0a4e692bc complete   active   2     3
e2e_zarr-host-9b699c7e869048bd8ff4bd9c8040b5e2 complete   active   2     3
```

A killed ingest shows `started` in the `Status` column. Here is the row of an ingest that a `kill -9` stopped mid-run:

```text
e2e_zarr-host-4110b5d2349347db9b3752d5805c46a8 started    active   2     26
```

## The Marker After An Abandon

An abandon by `--run-id` ends the run and releases the claims that only this run owns. It leaves the attempt marker of the run. Only the stale sweep removes that marker. A maintenance command refuses to start while the marker exists. See [Recover After A Killed Maintenance Run](../operations/chunk-manager/recover.md#recover-after-a-killed-maintenance-run).

## Next Steps

- **Task:** [Recover Runs And Claims](../operations/chunk-manager/recover.md) recovers after a kill, abandons a run or clears a claim.
- **Next concept:** [Exclusive Maintenance](maintenance-runs.md) explains which claim keeps writers away during maintenance.
- **Next concept:** [Ledger And Checkpoint](ledger-and-checkpoint.md) explains which record decides how a run ended.
- **Next concept:** [Control Plane (ChunkManager)](control-plane.md) shows where runs, claims and markers sit in `.firecube/`.
- **Reference:** [Control Plane Specification](../reference/control-plane-spec.md#attempt-markers) gives the file formats of markers, runs and claims.
