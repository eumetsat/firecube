# Observability

Operators and plugin authors learn here which signals a command emits and which page explains each.

Firecube is a batch command, not a service. One `firecube ingest` emits three signals while it runs. Each signal leaves the process in a way that suits a short life.

The figure follows the three signals of one ingest to the system that receives each.

<figure markdown="span">
  ![One ingest emits three signals. Metrics go to a Pushgateway once, when the run ends. Logs stream to stderr. Spans go to an OTLP endpoint.](../../assets/images/firecube-observability-signals-light.svg#only-light){ width="860" }
  ![One ingest emits three signals. Metrics go to a Pushgateway once, when the run ends. Logs stream to stderr. Spans go to an OTLP endpoint.](../../assets/images/firecube-observability-signals-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">One command emits metrics, logs and spans. Each signal leaves the process in the way that suits a short command.</figcaption>
</figure>

## The Three Signals

The table compares the signals. Start with the signal that answers your question.

| Signal | Answers | Leaves Firecube | Active when |
|---|---|---|---|
| [Metrics](metrics.md) | How much work ran, and how long each phase took. | One push to a Pushgateway when the run ends. | A Pushgateway URL is set. |
| [Logs](logs.md) | What happened during the command. | A stream to stderr while the command runs. | Always. |
| [Traces](traces.md) | Where the time went across phases and batches. | An OTLP HTTP export. The command flushes the last spans before it exits. | `OTEL_EXPORTER_OTLP_ENDPOINT` is set. |

## Commands And Plugins

Every command group of the CLI starts logging and tracing before it runs. An ingest also emits the run metrics and the spans of its phases.

A plugin adds product metrics and spans through [`ctx.telemetry`][firecube.plugin_sdk.PluginContext.telemetry]. Firecube owns the exporters and the log handlers. [Add Plugin Telemetry](../../guides/plugins/observability.md) states the contract.

Run state, claims and cleanup records live in the control plane. [Control Plane](../control-plane.md) explains them.

## What's Next

- **Task:** [Enable Observability](../../operations/enable-observability.md) routes to the tasks that push metrics, export traces and set the log format.
- **Next concept:** [Metrics](metrics.md) explains the buffer, the push and the labels.
- **Reference:** [Observability Reference](../../reference/observability.md) lists every metric, label, span and environment variable.
