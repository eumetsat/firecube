# Orchestrator Contract

If you write a scheduler job, CI step or workflow, you learn who owns each concern of a Firecube command.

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

## Required Ingest Inputs

A `firecube ingest` command needs four inputs:

- the plugin name
- a source, passed as `--input-data`, unless the plugin discovers its own sources
- the product URI, passed as `--target`
- the write strategy, passed as `--write-mode`

Firecube refuses the command when one of these is missing. Every other input has a source of its own:

- The storage type comes from the URI scheme, and the storage driver defaults to `fsspec`.
- The product label comes from `--product-name`, the `default_product_name` key of the plugin in `config.toml`, or the `PRODUCT_NAME` of the plugin. The first source that names a label wins.
- The plugin class fixes the output format. No flag selects it.

The example runs one command without `--write-mode`. Firecube refuses it and the exit code is 2, which tells the orchestrator that the invocation is wrong. A retry cannot fix this exit code. The second command carries the missing option and exits with 0. Both commands use the test plugin `e2e_zarr`.

```bash
firecube ingest e2e_zarr \
  --input-data file:///data/products/src \
  --target file:///data/products/x.zarr \
  --product-name e2e_zarr
echo "exit code: $?"

firecube ingest e2e_zarr \
  --input-data file:///data/products/src \
  --target file:///data/products/x.zarr \
  --product-name e2e_zarr \
  --write-mode direct > result.json 2> job.log
echo "exit code: $?"
```

The first command prints the refusal on stderr. The second prints nothing here, because the result goes to `result.json` and the logs go to `job.log`.

```text
Usage: firecube ingest [OPTIONS] PLUGIN
Try 'firecube ingest --help' for help.

Error: Invalid ingest configuration:
  - --write-mode is required (not inferred from the URI scheme).
  --write-mode staged    write to workspace first, then upload to target
  --write-mode direct    stream directly to target (no local copy)

For local targets (file://): use --write-mode direct
For S3 targets (s3://): use --write-mode staged (uploads after processing)
exit code: 2
exit code: 0
```

The exit codes that an orchestrator reads are in [Exit Codes](../../reference/cli-conventions.md#exit-codes). Exit code 1 means a check found a problem or the library refused the operation, for example a failed batch. [Retries And Recovery](retries.md) shows that case.

[Configuration Model](../configuration.md) explains these sources. Use [Run Ingestion](../../quickstart/ingestion.md) for runnable examples and the [CLI Reference](../../reference/cli.md) for the complete command surface.

## Execution Shapes

Firecube runs wherever the `firecube` CLI runs. The command stays explicit. The external orchestrator changes how the command is scheduled, retried and connected to storage.

<figure markdown="span">
  ![Shell, scheduled job, container step, and workflow fan-out all start the same firecube ingest command.](../../assets/images/firecube-execution-shapes.svg){ width="860" }
  <figcaption markdown="span">Different external orchestrators can start the same command shape. Firecube does not require an orchestrator-specific API. The orchestrator changes scheduling, retries, resources and credentials. The command stays explicit and portable.</figcaption>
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

- **Next concept:** [Parallelism And Concurrent Runs](../parallelism.md) states what can run in parallel.
- **Next concept:** [Retries And Recovery](retries.md) states what a retry does.
- **Next concept:** [Configuration Model](../configuration.md) states the precedence of CLI, config file and environment.
- **Task:** [Run In Production](../../operations/run-in-production.md) sets production defaults around the command.
- **Reference:** [Exit Codes](../../reference/cli-conventions.md#exit-codes) lists every exit code.
