# Retries

Operators whose orchestrator retries a failed `firecube ingest` learn here what Firecube does with each retry. After this page, you can predict whether a retry runs or Firecube refuses it.

The orchestrator decides whether to start the command again. Firecube reads the [control plane](../control-plane.md) before it writes. It refuses a retry that conflicts with the records of an earlier run.

## A Retry Is A New Run

Every command gets its own run ID, of the form `<plugin>-<host>-<32 hex digits>`. The part `<host>` is the value of `HOSTNAME`, or `host` if the variable is unset. Firecube generates the ID. The option `--option run_id=<id>` exits with code 2. A run with a slot range appends `__slot=<start>-<end>`. It adds `__group=<name>` before that when it names a slot group.

A failed run keeps its ID and its status `failed`. A retry refused by resume checks starts no ingest run. After the first failed batch, Firecube stops and leaves every pending batch unstarted.

The example uses a source with one corrupt file and the option `pipeline_batch_size=2`. The first run fails. Firecube refuses the second run, which has no option. The third run, with `resume_existing=true`, succeeds after the repair of the file. The list shows two runs: the failed first run and the complete third run.

```bash
firecube chunks runs list --target "file://${PWD}/out/retry.zarr"
```

```text
Run ID                               Status     State    Parts Events
--------------------------------------------------------------------------------
quickstart_plugin-host-fbf76f9a675f4c539c5cce7561907402 failed     active   2     4     
quickstart_plugin-host-c449d28e207946248b20d31b99c8ae7a complete   active   2     4     
```

To join a Firecube run to the job of the orchestrator, set `KFP_RUN_ID`. [Run Correlation](../observability/traces.md#run-correlation) lists the spans that carry it.

## Retry Outcomes

The figure follows the three retries of the example. Firecube refuses a plain retry. Each option starts a new run.

<figure markdown="span">
  ![A failed run stored batch 0 and failed batch 1. Firecube refuses a plain retry. Retries with resume_existing or force_reingest start a new run.](../../assets/images/firecube-retry-runs-light.svg#only-light){ width="860" }
  ![A failed run stored batch 0 and failed batch 1. Firecube refuses a plain retry. Retries with resume_existing or force_reingest start a new run.](../../assets/images/firecube-retry-runs-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">A refused retry starts no ingest run. An option that lifts the refusal starts a new run beside the failed one.</figcaption>
</figure>

The state of the earlier run decides what a plain retry meets.

| Earlier run | Plain retry | Exit code |
|---|---|---|
| Complete, same data | Refused: the store holds entries for the product. | 1 |
| Failed, with a stored batch | Refused: spans of a failed run exist. | 1 |
| Failed, with no stored batch | Starts a new run. | 0 if the run succeeds |
| Started, process killed | Refused, also after its marker is stale: an unfinished run exists. The refusal names the abandon command. | 1 |

A refusal repeats until the state or the command changes. The options `resume_existing` and `force_reingest` lift the first two refusals. [Re-Running A Product](../output-formats/zarr/rerun.md) states what each option keeps and writes.

The option `force_reingest` lifts the fourth refusal once the marker of the killed run is stale. Before that, it refuses too. The refusal names the run, the time its marker turns stale and `firecube chunks runs abandon --all-stale`. The fourth refusal persists under `resume_existing` and under a plain retry, also after the marker is stale. It lifts when an abandon ends the run, or when `force_reingest` skips the stale run. A damaged run refuses the retry under every option. [The Marker After An Abandon](../staleness.md#the-marker-after-an-abandon) states when the marker of an abandoned run goes. [Concurrent Runs](../parallel-writes/concurrent-runs.md) states every case.

## Interrupt And Termination

Ctrl-C ends `firecube ingest` with exit 130. SIGTERM ends it with exit 143. In both cases Firecube waits for the batches in flight and for the writes that those batches started. Firecube also waits for the writes of the run start and the output completion. So Ctrl-C on a long batch exits when that batch ends.

Then Firecube records the run as `failed`, releases its claims and removes its marker. A retry with `resume_existing` starts at once.

Firecube does not wait for a write that the hook [`on_batch_success`][firecube.plugin_sdk.BaseIngestor.on_batch_success] makes. It does not wait for a thread that a plugin starts. Such a write can land after the run is `failed` and after a later start is admitted.

A hard kill leaves the run `started`. A scheduler can send a hard kill after its grace period, such as `terminationGracePeriodSeconds` in Kubernetes. The kill ends the wait for the batches in flight. The run then stays `started`, and the stale sweep clears it.

!!! note "Limits"
    [`GenericParquetIngestor`][firecube.plugin_sdk.GenericParquetIngestor] refuses a target that holds an earlier run. The refusal persists under both options. Write the retry to a new target.

## What's Next

- **Task:** [Resume After A Failed Batch](../../operations/recover/resume-after-a-failed-batch.md) retries a failed run.
- **Task:** [Abandon A Stuck Run](../../operations/recover/abandon-a-stuck-run.md) ends a run that a killed process left.
- **Next concept:** [Re-Running A Product](../output-formats/zarr/rerun.md) states what each option keeps and writes.
- **Next concept:** [Concurrent Runs](../parallel-writes/concurrent-runs.md) states which runs Firecube admits beside an unfinished run.
- **Reference:** [Exit Codes](../../reference/cli-conventions.md#exit-codes) lists every exit code.
