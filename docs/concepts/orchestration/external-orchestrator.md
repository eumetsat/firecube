# Orchestrator Contract

Authors of a scheduler job, a CI step or a workflow read this page to learn what an orchestrator provides for a Firecube command. After it, you can write a step that starts `firecube ingest` and say which side owns each concern.

The external orchestrator starts Firecube commands. Firecube runs the ingestion and protects the product while that command is active.

This boundary makes Firecube portable. You need no Firecube scheduler integration. You need something outside Firecube that starts a CLI command with the right environment, storage access and resources.

<figure markdown="span">
  ![The external orchestrator owns scheduling, secrets, resources, retries, fan-out, and log collection. Firecube owns discovery, batching, writes, ChunkManager, claims, resume checks, cleanup state, and observability emission.](../../assets/images/firecube-external-orchestrator-contract.svg){ width="860" }
  <figcaption markdown="span">The external orchestrator controls when and where commands start. Firecube controls what happens inside one ingestion command.</figcaption>
</figure>

## External Orchestrator Owns

- Starting the command at the right time.
- Passing CLI flags, config files and environment variables.
- Injecting credentials without putting secrets on the command line.
- Providing CPU, memory, workspace, network and storage access.
- Deciding the retry policy after a command exits.
- Fanning out across products. [Concurrent Runs](../parallelism.md#concurrent-runs) states which runs of one product can overlap.
- Capturing logs and keeping command output available.

## Firecube Owns

- Source discovery inside the command.
- Batching and pipeline workers.
- Product writes through the selected storage driver.
- The [control plane](../control-plane.md) records of runs, spans and claims, and the [ledger and its checkpoint](../ledger-and-checkpoint.md).
- Resume checks before writing.
- Write-safety checks for claims and direct-Zarr slot ranges.
- Metrics, logs and traces that the command emits.

## What Every Ingest Command Needs

A `firecube ingest` command needs four inputs:

- the plugin name
- a source, passed as `--input-data`, unless the plugin discovers its own sources
- the product URI, passed as `--target`
- the write strategy, passed as `--write-mode`

Firecube refuses the command when one of these is missing. Every other input has a source of its own:

- The storage type comes from the URI scheme, and the storage driver defaults to `fsspec`.
- The product label comes from `--product-name`, the `default_product_name` key of the plugin in `config.toml`, or the `PRODUCT_NAME` of the plugin. The first source that names a label wins.
- The plugin class fixes the output format. No flag selects it.

[Configuration Model](../configuration.md) explains these sources. Use [Run Ingestion](../../quickstart/ingestion.md) for runnable examples and the [CLI Reference](../../reference/cli.md) for the complete command surface.

## Execution Shapes

Firecube runs wherever the `firecube` CLI runs. The command stays explicit. The external orchestrator changes how the command is scheduled, retried and connected to storage.

<figure markdown="span">
  ![Shell, scheduled job, container step, and workflow fan-out all start the same firecube ingest command.](../../assets/images/firecube-execution-shapes.svg){ width="860" }
  <figcaption markdown="span">Different external orchestrators can start the same command shape. Firecube does not require an orchestrator-specific API.</figcaption>
</figure>

These shapes start the same command:

- **One shell command** fits local development, manual checks and one-off ingestion.
- **Scheduled command** fits periodic ingestion when one command is enough.
- **CI job** fits repeatable test or release workflows that already collect logs and artifacts.
- **Container step** fits environments where the container runtime supplies dependencies, credentials and workspace paths.
- **Multi-step workflow** fits discovery, ingest, validation, catalog publishing or notification steps that must run in order.
- **Fan-out workflow** fits independent products that can run concurrently.

Use a workflow system when you need dependencies, resource policy, secrets, fan-out or retries across several Firecube commands. Firecube does not require or ship a tested integration for a specific scheduler.

In a multi-step workflow, Firecube owns the ingest step. The external orchestrator owns the order, the resources and the shared storage access between steps.

Keep the command portable:

- Pass the required CLI flags explicitly.
- Inject secrets through the environment of the external orchestrator.
- Mount or configure the source and target storage before the command starts.
- Keep stdout, stderr and logs available after the command exits.

## Next Steps

- **[Parallelism And Concurrent Runs](../parallelism.md)** — decide what can run in parallel
- **[Retries And Recovery](retries.md)** — decide what a retry does
- **[Configuration Model](../configuration.md)** — check CLI, config file and environment precedence
- **[Observability](../observability/index.md)** — connect logs, metrics and traces to external orchestrator jobs
- **[Run In Production](../../operations/run-in-production.md)** — choose production defaults around the command
