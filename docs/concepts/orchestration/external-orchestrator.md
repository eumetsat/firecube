# Orchestrator Contract

Operators who start Firecube from a scheduler, CI job or container learn here what Firecube leaves to the orchestrator. After this page, you can say which side owns each concern of a run.

An external orchestrator owns scheduling and starts each `firecube ingest` command. It can be a shell, a scheduled job, a CI step, a container entry point or a workflow system. The orchestrator decides when the command starts. Firecube decides whether the command is safe to run against the product it finds.

The figure lists what each side owns.

<figure markdown="span">
  ![The orchestrator owns scheduling, resources, secrets, retry policy and log collection. Firecube owns discovery, batching, writes, claims, resume checks and observability.](../../assets/images/firecube-external-orchestrator-contract-light.svg#only-light){ width="860" }
  ![The orchestrator owns scheduling, resources, secrets, retry policy and log collection. Firecube owns discovery, batching, writes, claims, resume checks and observability.](../../assets/images/firecube-external-orchestrator-contract-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">The orchestrator controls when and where a command starts. Firecube controls what happens inside one command.</figcaption>
</figure>

## Required Ingest Inputs

A `firecube ingest` command needs four inputs. Firecube refuses a command that lacks one and exits with code 2.

- The plugin name.
- A source, passed as `--input-data`. A plugin that overrides [`discover_source_files`][firecube.plugin_sdk.BaseIngestor.discover_source_files] can omit it.
- The product URI, passed as `--target`.
- The write strategy, passed as `--write-mode`.

Every other setting has a source of its own. [Configuration Model](../configuration.md) states which source wins.

## Command Outputs

The orchestrator reads three outputs of the command. The exit code states the outcome. Standard output holds the result as JSON. Standard error holds the logs.

[Exit Codes](../../reference/cli-conventions.md#exit-codes) lists every code. Code 1 means a check found a problem or Firecube refused the operation. Code 2 means the command line or the configuration is wrong, so the same command fails again.

The example runs the ingest of the example plugin. The job keeps the result in `result.json` and the logs in `job.log`. It prints the exit code and four fields of the result. The field `run_id` names the run in the [control plane](../control-plane.md).

```bash
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/cube.zarr" \
  --product-name quickstart_plugin \
  --write-mode staged > result.json 2> job.log
echo "exit code: $?"
grep -E '"(plugin|stored_at|run_id|product)"' result.json
```

```text
exit code: 0
  "plugin": "quickstart_plugin",
  "stored_at": "file:///tmp/firecube-docs/out/cube.zarr",
  "run_id": "quickstart_plugin-host-76eb3deaf4af47d3afb03756f85b1d3b",
  "product": "quickstart_plugin"
```

## Execution Shapes

Every orchestrator starts the same command. The figure shows five shapes that do so.

<figure markdown="span">
  ![Five shapes start the same firecube ingest command. They run from a shell, a job, a CI step, a container or a workflow.](../../assets/images/firecube-execution-shapes-light.svg#only-light){ width="860" }
  ![Five shapes start the same firecube ingest command. They run from a shell, a job, a CI step, a container or a workflow.](../../assets/images/firecube-execution-shapes-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">The orchestrator changes scheduling, resources and credentials. The command stays the same.</figcaption>
</figure>

In a multi-step workflow, Firecube owns the ingest step. The orchestrator owns the order of the steps and the storage access that they share. [Concurrent Runs](../parallel-writes/concurrent-runs.md) states which runs of one product can overlap in a fan-out.

## What's Next

- **Next concept:** [Retries](retries.md) states what Firecube does when the orchestrator starts a failed command again.
- **Next concept:** [Concurrent Runs](../parallel-writes/concurrent-runs.md) states which runs of one product Firecube admits side by side.
- **Next concept:** [Configuration Model](../configuration.md) states where each setting comes from.
- **Task:** [Run In Production](../../operations/run-in-production.md) sets the production defaults around the command.
- **Reference:** [Exit Codes](../../reference/cli-conventions.md#exit-codes) lists every exit code.
