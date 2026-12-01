# Observability

Operators and plugin authors who connect Firecube to monitoring read this page to learn which signals one command emits. It names the page that explains each signal. After it, you can choose the signal that answers your question.

Firecube is a batch CLI, not a long-running service. One `firecube ingest` command emits signals while it runs and flushes what it can before the process exits.

Start with metrics, then logs, then traces:

- **Metrics** answer how much work happened and how the run performed.
- **Logs** explain what happened during the command.
- **Traces** show where time was spent across phases and batches.

<figure markdown="span">
  ![Firecube ingest emits Pushgateway-compatible metrics, structured logs, and OpenTelemetry traces.](../../assets/images/firecube-observability-signals.svg){ width="860" }
  <figcaption markdown="span">Firecube buffers metrics during the run and pushes them at the end when configured. Logs go to stderr while command output stays on stdout. Traces are exported through OpenTelemetry.</figcaption>
</figure>

## Batch Model

Firecube uses a batch-friendly model because one command is short-lived:

- Metrics are buffered during the command. Firecube pushes them to a Prometheus Pushgateway at the end when you configure one. [Metrics](metrics.md) explains why there is no scrape endpoint.
- Logs are written as the command runs.
- Traces are recorded while spans are active and flushed before exit.

The control plane is separate from observability. Use ChunkManager operations when you need to inspect resume state, stuck runs, claims or cleanup records. [What A Product Holds](../control-plane.md) explains the records.

## Where To Start

Use [Metrics](metrics.md) when you need run counts, durations, storage errors or product-specific counters and gauges.

Use [Logs](logs.md) when you need command events, error messages, debug output or machine-readable stderr.

Use [Traces](traces.md) when you need timing across phases, batches, workers or external orchestrator jobs.

Operators who need to switch a signal on use [Enable Observability](../../operations/enable-observability.md).

Plugin authors emit product-specific metrics and spans through `ctx.telemetry`. See [Add Plugin Telemetry](../../guides/plugins/observability.md) for the plugin contract.

## Next Steps

- **[Enable Observability](../../operations/enable-observability.md)** — push metrics, export traces, set the log format, correlate a run
- **[Metrics](metrics.md)** — what a run emits
- **[Logs](logs.md)** — stdout/stderr and the shape of a log line
- **[Traces](traces.md)** — what a trace shows
- **[Observability Reference](../../reference/observability.md)** — complete metric, environment-variable, label, and span reference
- **[Add Plugin Telemetry](../../guides/plugins/observability.md)** — emit custom metrics and spans from a plugin
