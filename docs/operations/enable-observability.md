# Enable Observability

Operators of a batch job use this page to find the task that sets up one observability signal. Each task stands alone. [Observability](../concepts/observability/index.md) explains the three signals.

## Tasks

- [Push Metrics To A Gateway](push-metrics-to-a-gateway.md) pushes the metrics of each run to a Pushgateway.
- [Export Traces Over OTLP](export-traces-over-otlp.md) sends the spans of each run to a collector.
- [Choose A Log Format](choose-a-log-format.md) selects the format and the level of the log lines.
- [Carry A Run Identifier](carry-a-run-identifier.md) ties a run to an external job.

## What's Next

- **Concept:** [Observability](../concepts/observability/index.md) explains metrics, traces and logs as one model.
- **Reference:** [Observability Reference](../reference/observability.md) lists the environment variables, labels, spans and log fields.
