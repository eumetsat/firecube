# Orchestration

Read this page if you start Firecube from a scheduler, a CI job, a container or a workflow system. After it, you know that Firecube does not schedule jobs and where each scheduling question is answered.

Firecube does not schedule jobs. It gives you an explicit `firecube ingest` command that your external orchestrator starts.

An external orchestrator is whatever starts the command: a shell, scheduled job, container entry point, CI step or workflow system. It decides when commands start. Firecube decides whether each command is safe to run against the product it finds.

<figure markdown="span">
  ![An external orchestrator starts firecube ingest. Firecube writes a product root with data and ChunkManager records. Firecube emits Pushgateway-compatible metrics, logs and traces.](../assets/images/firecube-orchestration-overview.svg){ width="860" }
  <figcaption markdown="span">The external orchestrator starts the command. Firecube writes the product and emits observability for that run, including Pushgateway-compatible metrics.</figcaption>
</figure>

## The Basic Rule

Keep the `firecube ingest` command explicit and portable. The same command shape works when a local shell, a container entry point or a workflow system starts it. Let the external orchestrator handle scheduling, dependencies, resources, secrets and log collection around that command.

[Run Ingestion](../quickstart/ingestion.md) shows a complete command. [What Every Ingest Command Needs](orchestration/external-orchestrator.md#what-every-ingest-command-needs) names the inputs that it must carry.

## Which Page Answers Which Question

- To split the work between the orchestrator and Firecube, read [Orchestrator Contract](orchestration/external-orchestrator.md).
- To decide what can run concurrently, read [Parallelism And Concurrent Runs](parallelism.md).
- To decide what a retry does after a failure, read [Retries And Recovery](orchestration/retries.md).

## Next Steps

- **[Orchestrator Contract](orchestration/external-orchestrator.md)** — split ownership between the external orchestrator and Firecube, and choose an execution shape
- **[Parallelism And Concurrent Runs](parallelism.md)** — choose workers and learn which runs Firecube admits side by side
- **[Retries And Recovery](orchestration/retries.md)** — handle failed commands and safe retries
- **[ChunkManager Operations](../operations/chunk-manager/index.md)** — inspect or recover stuck runs and claims
