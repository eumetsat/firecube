# Staleness

Operators who recover a product after a kill learn here when Firecube counts a claim, an attempt marker or a run as stale. After this page, you can say how long a killed writer keeps blocking a product.

Firecube cannot prove that a process is dead. It judges the age of the last sign of life instead. A record with no sign of life for longer than its threshold is stale.

<figure markdown="span">
  ![Three time lines from the last sign of life. A claim and an attempt marker renew every 30 seconds and are stale after 120 seconds. A run without a marker is stale after 3600 seconds.](../assets/images/firecube-staleness-strip-light.svg#only-light){ width="860" }
  ![Three time lines from the last sign of life. A claim and an attempt marker renew every 30 seconds and are stale after 120 seconds. A run without a marker is stale after 3600 seconds.](../assets/images/firecube-staleness-strip-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">The age counts from the last sign of life. Only the claim row and the run row have a threshold that the record stores.</figcaption>
</figure>

## The Thresholds

| Record | Age counts from | Stale after |
|---|---|---|
| Claim | The last heartbeat in the claim. | The `stale_threshold_s` of the claim record. A new claim records 120 seconds. |
| Attempt marker | The last heartbeat in the marker. | 120 seconds. The value is fixed. |
| Run with a marker | The last heartbeat of its marker. | The marker is stale. |
| Run without a marker | The last update of its `run.json`. | The `run_stale_threshold_s` of the run record. A new run records 3600 seconds. |

The file below is the attempt marker of an ingest that has started. The field `hb` is the last heartbeat in seconds since the epoch:

```json
{"attempt":"18ede3380c113e168a3814e7583c1985","hb":1796341656.2508464,"op":null,"run_id":"quickstart_plugin-host-a350866136914160a0d080b8c1d6e188","seen":null,"tomb":false}
```

## Stale Records

A stale claim or a stale run keeps blocking writers until a sweep or an operator ends the block. The sweeps in [Recover After A Crash](../operations/recover/recover-after-a-crash.md) act on stale state only.

A run that has ended is never stale. A damaged run is never stale.

## The Marker After An Abandon

An abandon by `--run-id` ends the run and releases the claims that only this run owns. It leaves the attempt marker and sets its field `tomb` to true. A tombstone keeps the run counted as unfinished.

Only the stale sweep removes the marker. The sweep acts when the last heartbeat is more than 120 seconds old. The age counts from the last heartbeat, not from the abandon. A maintenance command refuses to start while the marker exists.

!!! note "Limits"
    A stale claim can still belong to a live process, for example a paused one. Stop every writer before you release a claim.

## What's Next

- **Task:** [Recover After A Crash](../operations/recover/recover-after-a-crash.md) previews and commits the sweep of stale runs and claims.
- **Task:** [Clear A Blocking Claim](../operations/recover/clear-a-blocking-claim.md) releases one claim.
- **Next concept:** [Concurrent Runs](parallel-writes/concurrent-runs.md) states which unfinished runs block a new run.
- **Next concept:** [Runs And Claims](runs-and-claims.md) explains runs, claims and attempt markers.
- **Reference:** [Control-Plane Specification](../reference/control-plane-spec.md#stale-sweep) gives the sweep rules.
