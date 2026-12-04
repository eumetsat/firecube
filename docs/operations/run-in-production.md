# Run In Production

Operators use this page to find the task for an unattended ingest job. Each group below names one need.

## Run Unattended Jobs

Use these tasks before a job runs without a person.

- [Preview An Ingest Run](preview-an-ingest-run.md) shows the batches and the blocking checks before a job writes.
- [Control Workspace Cleanup](control-workspace-cleanup.md) sets the scratch directory of a staged run and deletes it at the end.

## Tune Performance

Use these tasks when a run is slow or uses too much memory.

- [Measure A Slow Run](tune-performance/measure-a-slow-run.md) finds the phase that dominates a run.
- [Speed Up Preprocessing](tune-performance/speed-up-preprocessing.md) sets the batch size and the pipeline workers.
- [Speed Up Zarr Writes](tune-performance/speed-up-zarr-writes.md) aligns the batches with the chunks and shards the arrays.
- [Speed Up Staged Upload](tune-performance/speed-up-staged-upload.md) sets the upload workers of a staged run.
- [Reduce Memory Use](tune-performance/reduce-memory-use.md) lowers the peak memory of a run.

## Observe Runs

Use these tasks to read what a job did.

- [Push Metrics To A Gateway](push-metrics-to-a-gateway.md) pushes the metrics of each run to a Pushgateway.
- [Export Traces Over OTLP](export-traces-over-otlp.md) sends the spans of each run to a collector.
- [Choose A Log Format](choose-a-log-format.md) selects the format and the level of the log lines.
- [Carry A Run Identifier](carry-a-run-identifier.md) ties a run to an external job.

## What's Next

- **Task:** [Recover After A Crash](recover/recover-after-a-crash.md) frees a product after a killed job.
- **Task:** [Configure S3 Access](s3-access.md) sets the credentials of a job.
- **Concept:** [Retries](../concepts/orchestration/retries.md) states what a retry keeps and replaces.
- **Concept:** [Concurrent Runs](../concepts/parallel-writes/concurrent-runs.md) states when a second run on one product starts.
