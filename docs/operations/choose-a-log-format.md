# Choose A Log Format

Operators of a batch job use this task to choose the format and the level of the Firecube logs. After it, the job writes the log lines that its log system reads.

## Before You Begin

- Know the streams. Firecube writes log lines to stderr and the result of the command to stdout.
- Know the default. The format is `json` and the level is `INFO`.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

## Step 1: Choose The Format

Export the format. The values are `json` and `plain`. The example writes the log lines to `job.log` and prints the first two.

A script that calls [`open_product`][firecube.open_product] reads no `FIRECUBE_*` variable and installs no log handler. The script configures the standard `logging` module, and Firecube logs to the loggers under `firecube`.

=== "CLI"

    ```bash
    export FIRECUBE_LOG_FORMAT=plain
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/plain.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged 2>job.log | jq -r .stored_at
    head -n 2 job.log
    ```

    ```text
    file:///tmp/firecube-docs/out/plain.zarr
    [10:38:22] [INFO] [firecube.ingestor.quickstart_plugin:150] resume-guard: duration=0.0003s runs_enumerated=0 spans_scanned=0 product=quickstart_plugin
    [10:38:22] [INFO] [firecube.ingestor.quickstart_plugin:636] Found 4 files
    ```

=== "Python"

    {{ python_example("Product.ingest", "log-plain") }}

The `plain` format has no `trace_id` field. Keep `json` to join logs with traces.

## Step 2: Set The Level

Export `FIRECUBE_LOG_LEVEL`, or set it for one command. The example runs one ingest at `DEBUG` and counts the lines of both logs.

```bash
FIRECUBE_LOG_LEVEL=DEBUG firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/debug.zarr" \
  --product-name quickstart_plugin \
  --write-mode staged 2>job-debug.log | jq -r .stored_at
wc -l job.log job-debug.log
```

```text
file:///tmp/firecube-docs/out/debug.zarr
    6 job.log
   81 job-debug.log
   87 total
```

To enable `DEBUG` lines of Firecube only, set `FIRECUBE_DEBUG=1`. It also prints the traceback of an unexpected error.

## Step 3: Silence The Progress Lines

A run with 2 or more pipeline workers prints coarse progress lines. Add `--option no_progress=true` to silence them. In Python, pass `no_progress` in `options`. The example counts the lines of a run without and with the option.

=== "CLI"

    ```bash
    export FIRECUBE_LOG_FORMAT=plain
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/progress.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_workers=2 \
      --option pipeline_batch_size=2 2>job-progress.log | jq -r .stored_at
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/quiet.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_workers=2 \
      --option pipeline_batch_size=2 \
      --option no_progress=true 2>job-quiet.log | jq -r .stored_at
    wc -l job-progress.log job-quiet.log
    ```

    ```text
    file:///tmp/firecube-docs/out/progress.zarr
    file:///tmp/firecube-docs/out/quiet.zarr
       9 job-progress.log
       7 job-quiet.log
      16 total
    ```

=== "Python"

    {{ python_example("Product.ingest", "log-no-progress") }}

Other `INFO` lines and the evidence lines of parallel Zarr writes still print.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The lines are JSON, not plain | The shell of the command has no `FIRECUBE_LOG_FORMAT`. | Export it. |
| A plain line has no `trace_id` | The `plain` format carries no trace fields. | Use `json`. |
| The lines are JSON, and the variable holds another word | Any value other than `plain` selects `json`. | Export `plain` or `json`. |

## What's Next

- **Next task:** [Export Traces Over OTLP](export-traces-over-otlp.md) sends the spans that the trace fields name.
- **Concept:** [Logs](../concepts/observability/logs.md) explains the streams and the trace fields.
- **Reference:** [Log Fields](../reference/observability.md#log-fields) lists the JSON fields.
