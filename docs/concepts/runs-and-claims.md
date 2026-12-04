# Runs And Claims

Operators who read the output of `firecube chunks` learn here what a run and a claim are. After this page, you can say what each status of a run means.

A run is one execution of a command that writes to a product. An ingest is a run. A maintenance command that records its work is a run too. Firecube keeps the record of a run in `run.json` under `.firecube/runs/`.

## The Status Of A Run

A run has one of five statuses. A run starts as `started` and ends as `complete`, `failed` or `abandoned`. A run never leaves an end status.

<figure markdown="span">
  ![State diagram of a run. A started run becomes complete, failed or abandoned. A damaged run stands apart and becomes abandoned only by an abandon with its run ID.](../assets/images/firecube-run-states-light.svg#only-light){ width="860" }
  ![State diagram of a run. A started run becomes complete, failed or abandoned. A damaged run stands apart and becomes abandoned only by an abandon with its run ID.](../assets/images/firecube-run-states-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">An event decides each change of status. A damaged run is a record that Firecube cannot read.</figcaption>
</figure>

| Status | Meaning |
|---|---|
| `started` | The run began and has no end record. |
| `complete` | The run ended and recorded its completion. |
| `failed` | The run ended with an error. |
| `abandoned` | An operator or a sweep ended the run with `chunks runs abandon`. |
| `damaged` | Firecube cannot read the record of the run as a valid record. |

A `started` run or a `damaged` run blocks a new writer of the product. [Concurrent Runs](parallel-writes/concurrent-runs.md) states the admission rules and their exceptions.

The ledger decides how a run ended. A run is `complete` only if its completion entry takes effect. The file `run.json` follows the ledger. See [Ledger And Checkpoint](ledger-and-checkpoint.md).

The file below is the record of the ingest that wrote `out/cube.zarr`:

```json
{
    "attempt": "18ede321f39bf3b9ac61a9bbcc49a890",
    "completed_at": 1796341561.4885626,
    "events": 3,
    "ledger_number": 1,
    "parts": 2,
    "product": "quickstart_plugin",
    "run_id": "quickstart_plugin-host-5440b0660b374b67b5eada554499bb37",
    "run_stale_threshold_s": 3600,
    "run_uri": "file:///tmp/firecube-docs/out/cube.zarr/.firecube/runs/quickstart_plugin-host-5440b0660b374b67b5eada554499bb37",
    "schema_version": "v2",
    "started_at": 1796341561.3252628,
    "status": "complete",
    "timestamps_skipped": 0,
    "updated_at": 1796341561.4885626
}
```

## Claims

A claim is a record under `.firecube/claims/`. It gives one owner the right to write one write domain. The owner of a claim is the run that took it. [Write Domains](parallel-writes/write-domains.md) explains the domain and shows a claim record.

A run releases its claims when it ends. A killed run cannot release them, so they go stale. See [Staleness](staleness.md).

## Attempt Markers

An attempt marker is a file under `.firecube/attempts/`. One marker exists for each attempt of a run that has not ended. The attempt renews a heartbeat in its marker every 30 seconds. A reader uses the heartbeat to judge whether the attempt still runs.

## What's Next

- **Task:** [Recover After A Crash](../operations/recover/recover-after-a-crash.md) clears the runs and claims that a kill leaves.
- **Task:** [List Runs And Claims](../operations/chunk-manager/list-runs-and-claims.md) shows the status and the state of each run.
- **Next concept:** [Staleness](staleness.md) states when a claim, a marker or a run counts as stale.
- **Next concept:** [Ledger And Checkpoint](ledger-and-checkpoint.md) explains which record decides how a run ended.
- **Reference:** [Control-Plane Specification](../reference/control-plane-spec.md#attempt-markers) gives the file formats of markers, runs and claims.
