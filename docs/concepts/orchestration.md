# Orchestration

If you start Firecube from a scheduler, CI job or container, this page shows what Firecube leaves to your orchestrator.

Firecube does not schedule jobs. It gives you an explicit `firecube ingest` command that your external orchestrator starts.

An external orchestrator is whatever starts the command: a shell, scheduled job, container entry point, CI step or workflow system. It decides when commands start. Firecube decides whether each command is safe to run against the product it finds.

<figure markdown="span">
  ![An external orchestrator starts firecube ingest. Firecube writes a product root with data and ChunkManager records. Firecube emits Pushgateway-compatible metrics, logs and traces.](../assets/images/firecube-orchestration-overview.svg){ width="860" }
  <figcaption markdown="span">The external orchestrator starts the command. Firecube writes the product and emits observability for that run, including Pushgateway-compatible metrics.</figcaption>
</figure>

## The Basic Rule

Keep the `firecube ingest` command explicit and portable. The same command shape works when a local shell, a container entry point or a workflow system starts it. Let the external orchestrator handle scheduling, dependencies, resources, secrets and log collection around that command.

The example shows the command that a job runs and what the job reads back. The job reads the exit code and the JSON result on stdout. Firecube writes the logs to stderr, here to `job.log`. The `e2e_zarr` plugin is a test plugin that reads three NetCDF files.

```bash
firecube ingest e2e_zarr \
  --input-data file:///data/products/src \
  --target file:///data/products/o.zarr \
  --product-name e2e_zarr \
  --write-mode direct > result.json 2> job.log
echo "exit code: $?"
grep -E '"(plugin|stored_at|run_id|product)"' result.json
```

The output shows exit code 0 and four fields of the result. The `run_id` identifies the run in the control plane. `result.json` holds more fields than these four.

```text
exit code: 0
  "plugin": "e2e_zarr",
  "stored_at": "/data/products/o.zarr",
  "run_id": "e2e_zarr-host-a69181e91c744a9fbdef72b0ac00d9c0",
  "product": "e2e_zarr"
```

[Run Ingestion](../quickstart/ingestion.md) shows a complete command for a first run. [Required Ingest Inputs](orchestration/external-orchestrator.md#required-ingest-inputs) names the inputs that each command must carry.

## Which Page Answers Which Question

- To split the work between the orchestrator and Firecube, read [Orchestrator Contract](orchestration/external-orchestrator.md).
- To decide what can run concurrently, read [Parallelism And Concurrent Runs](parallelism.md).
- To decide what a retry does after a failure, read [Retries And Recovery](orchestration/retries.md).

## Next Steps

- **Next concept:** [Orchestrator Contract](orchestration/external-orchestrator.md) splits ownership between the orchestrator and Firecube.
- **Next concept:** [Parallelism And Concurrent Runs](parallelism.md) states which runs Firecube admits side by side.
- **Next concept:** [Retries And Recovery](orchestration/retries.md) states what a retry keeps and replaces.
- **Task:** [ChunkManager Operations](../operations/chunk-manager/index.md) inspects or recovers stuck runs and claims.
