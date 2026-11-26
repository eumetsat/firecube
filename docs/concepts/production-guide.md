# Production Guide

Production Firecube runs should be predictable: one command writes one product,
the product remains inspectable through ChunkManager, and failed work can be
retried or cleaned up deliberately.

This page is for CI, cron, containers, or an external orchestrator. The external
system decides when commands run. Firecube owns the ingest lifecycle around the
plugin.

## Run One Product Per Job

Run one `firecube ingest` invocation for one product target. Fan out across
products, dates, regions, or other independent work at the external job level.

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target file:///data/products/MY_PRODUCT.zarr \
  --product-name MY_PRODUCT \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode staged
```

This keeps failures understandable: one job has one product URI, one run record,
and one set of ChunkManager records to inspect.

Use full product URIs such as `file:///data/products/MY_PRODUCT.zarr` or
`s3://bucket/products/MY_PRODUCT.zarr`. Firecube infers storage type from the
URI and defaults the driver to configured settings or `fsspec`. The write mode
remains a separate choice. The plugin class owns the output format. The store
records the product name once, and every later command reads it back.

## Preview A Run

Add `--dry-run` to the command to see the plan before a job writes anything:

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target file:///data/products/MY_PRODUCT.zarr \
  --write-mode staged \
  --dry-run
```

A dry run writes nothing. It prints the batches, the groups and the result of the resume guard. If a check would block the real run, the command exits with code 1. Exit code 2 means the invocation is wrong. The [exit-code table](../reference/config.md#exit-codes) lists every code.

## Keep ChunkManager Records With The Product

ChunkManager records live in the product's `.firecube/` directory. They are part
of the Firecube product state, not disposable logs.

If you move, copy, package, or restore a product manually, keep `.firecube/`
with the readable data when you want later inspection, resume, recovery, or
cleanup to work. Firecube archive operations preserve this state for supported
package and restore workflows.

See [Storage & ChunkManager](chunkmanager.md) for the mental model and
[Operations](../operations/index.md) for inspection and recovery commands.

## Upgrade An Old Cube Before Many Pods Start

The first writer of this version upgrades a cube of Firecube 0.1.8, once. The
upgrade scans the run history and numbers every run that ended. The first write
after the upgrade pays for that scan.

A measurement on a store of 1,000 old runs on moto counted HTTP requests. The
first write after the upgrade cost 5,430 requests on `fsspec` and 5,401 on
`obstore`. The second write cost 131 and 113 requests. The first write costs
about five requests for each old run, once. Firecube holds it to 5R + 512
requests, where R is the number of old runs.

A smaller test at 100 old runs counted driver calls, not HTTP requests. It
measured 1,368 on `fsspec` and 1,408 on `obstore`. The two units differ, so do
not compare the two measurements. Every writer that starts before the upgrade
ends pays the cost.

Run one ingest or `firecube chunks compact rebuild` on one pod before many pods
start. Then the pods do not all pay the upgrade:

```bash
firecube chunks compact rebuild --target s3://bucket/products/MY_PRODUCT.zarr
```

Stop every older writer of the cube first. See
[Upgrade A Store Of The Old Layout](../operations/chunk-manager/compact.md#upgrade-a-store-of-the-old-layout).

## Make Retries Explicit

Use `resume_existing=true` when a workflow is meant to resume rather than start
from scratch:

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target file:///data/products/MY_PRODUCT.zarr \
  --product-name MY_PRODUCT \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode staged \
  --option resume_existing=true
```

On retry, Firecube checks ChunkManager before writing. If an active run or
conflicting span exists, Firecube blocks the command instead of guessing. Use
[Operations](../operations/index.md) to inspect the product, abandon a stuck
run, recover stale claims, or clean up records.

## Pass Secrets Through The Environment

Do not put object-storage credentials in commands. Export them in the runtime
environment or inject them through the external job system, then keep the
Firecube command explicit:

```bash
export FIRECUBE_ENDPOINT_URL="https://your-s3-endpoint.example.com"
export FIRECUBE_REGION="<region>"
export FIRECUBE_ACCESS_KEY="<access-key>"
export FIRECUBE_SECRET_KEY="<secret-key>"
```

The production command should change target URI and credentials, not plugin
code.

## Choose Parallelism From The Output Format

Parallelism is safe when every worker owns a distinct write domain:

- `GenericParquetIngestor` can use pipeline workers because batches write
  independent files.
- `GenericZarrIngestor` can use pipeline workers for preparation, but appends
  to one Zarr group are serialized.
- `DirectZarrIngestor` can use slot workers for one Zarr group only when the
  plugin supports deterministic, chunk-aligned slot ranges.
- staged uploads use `upload_workers` after the pipeline has completed.

Use [Parallelism](parallelism.md) before raising worker counts or starting
multiple jobs against one product.

## Control Workspace Cleanup

Staged writes need local scratch space. In containers, set an explicit workspace
and clean it up on successful runs:

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target s3://bucket/products/MY_PRODUCT.zarr \
  --product-name MY_PRODUCT \
  --storage-type s3 \
  --storage-driver fsspec \
  --write-mode staged \
  --option workspace=/tmp/firecube \
  --option cleanup_workspace=true
```

Use [Performance Tuning](performance.md) when you need to choose between direct
and staged writes or size the workspace.

## Enable Observability Before You Need It

Use JSON logs for production capture:

```bash
export FIRECUBE_LOG_FORMAT=json
```

Configure metrics and traces where available:

```bash
export FIRECUBE_PUSHGATEWAY_URL="http://pushgateway:9091"
export OTEL_EXPORTER_OTLP_ENDPOINT="http://otel-collector:4318/v1/traces"
```

Firecube creates an in-memory Prometheus registry for the ingest process when a
Pushgateway URL is configured. Engine metrics and plugin `ctx.telemetry.emit(...)`
calls update that registry during the run. During teardown, Firecube emits the
final run-summary metrics and pushes the registry to Pushgateway once.

See [Observability](observability/index.md) for the model and
[Observability Reference](../reference/observability.md) for the complete
environment-variable surface.

## Production Checklist

- One product URI per job.
- Required CLI flags passed explicitly.
- ChunkManager records kept with the product.
- Upgrade each Firecube 0.1.8 cube with one writer before starting many pods.
- Credentials injected through environment variables or external job secrets.
- Retry behavior chosen deliberately with `resume_existing=true` when needed.
- Parallelism chosen from the plugin class and output format.
- Workspace path and cleanup configured for staged writes.
- Logs, metrics, and traces configured before the first production run.

## Next Steps

- **[Operations](../operations/index.md)** — inspect, recover, and clean up products
- **[Parallelism](parallelism.md)** — choose safe workers and write domains
- **[Performance Tuning](performance.md)** — tune batches, writes, uploads, and validation
- **[Observability](observability/index.md)** — configure metrics, logs, and traces
