# Run In Production

Operators who run Firecube from CI, cron, a container or an orchestrator use this page to set up an unattended ingest job. After it, the job is predictable, inspectable and safe to retry.

The external system decides when commands run. Firecube owns the ingest lifecycle around the plugin. One command writes one product, ChunkManager records the run, and you retry or clean up a failed run on purpose.

## Run One Product Per Job

Run one `firecube ingest` invocation for one product target. Fan out across products, dates, regions or other independent work at the external job level.

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target file:///data/products/MY_PRODUCT.zarr \
  --product-name MY_PRODUCT \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode staged
```

One job then has one product URI, one run record and one set of ChunkManager records to inspect.

Use a full product URI, such as `s3://bucket/products/MY_PRODUCT.zarr`. The plugin class owns the output format. The storage flags are in [Product Storage](../concepts/storage.md#the-target). The label of the product is in [Target And Label](../reference/cli-conventions.md#target-and-label). The sources of every setting are in the [Configuration Model](../concepts/configuration.md).

## Preview A Run

Add `--dry-run` to see the plan before a job writes anything:

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target file:///data/products/MY_PRODUCT.zarr \
  --write-mode staged \
  --dry-run
```

A dry run writes nothing. It prints the batches, the groups and the result of the resume guard. If a check would block the real run, the command exits with code 1. Exit code 2 means the invocation is wrong. The [exit-code table](../reference/cli-conventions.md#exit-codes) lists every code.

## Keep ChunkManager Records With The Product

ChunkManager records live in the `.firecube/` directory of the product. They are product state and not disposable logs. If you move, copy or restore a product by hand, keep `.firecube/` with the data. Firecube archive operations preserve it. The reasons are in [Placement Beside The Data](../concepts/control-plane.md#placement-beside-the-data). The inspection and recovery commands are in [Operations](index.md).

## Upgrade An Old Cube Before Many Pods Start

The first writer of this version upgrades a cube of Firecube 0.1.8, once. The first write after the upgrade pays for a scan of the run history. Every writer that starts before the upgrade ends pays that cost.

Run one ingest or `firecube chunks compact rebuild` on one pod before many pods start. Then the pods do not all pay the upgrade:

```bash
firecube chunks compact rebuild --target s3://bucket/products/MY_PRODUCT.zarr
```

Stop every older writer of the cube first. The page [Checkpoint](chunk-manager/compact.md) gives the request cost of the upgrade and the writers that an upgraded store refuses.

## Make Retries Explicit

Choose the retry from the plugin class before you start it. A Parquet product accepts no resume and needs a new target. A Zarr product resumes with `--option resume_existing=true`. [Retries And Recovery](../concepts/orchestration/retries.md) states what each class keeps and replaces. Firecube checks ChunkManager before it writes. If a check blocks the command, Firecube does not guess. The Zarr command is in [Resume Ingestion](recover/resume-after-a-failed-batch.md#resume-ingestion).

[Re-Running A Product](../concepts/output-formats/zarr/rerun.md) explains what `resume_existing` and `force_reingest` keep and replace.

## Pass Secrets Through The Environment

Do not put object-storage credentials in commands. Export them in the runtime environment or inject them through the external job system. The page [Configure S3 Access](s3-access.md) lists the variables. The [Configuration Reference](../reference/config.md#precedence) gives the precedence of the settings.

The production command changes the target URI and the credentials. It does not change plugin code.

## Choose Parallelism From The Output Format

Firecube admits runs per product, not per write domain. A second job against one product starts only in the cases that [Concurrent Runs](../concepts/parallel-writes/concurrent-runs.md) lists. The page [Write Domains](../concepts/parallel-writes/write-domains.md) also names the write domain of each plugin class. Read it before you raise a worker count or start a second job against one product.

## Control Workspace Cleanup

Staged writes need local scratch space. In a container, set an explicit workspace and let Firecube delete it when the run ends:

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

With `cleanup_workspace=true`, Firecube deletes the workspace after a failed run as well as after a successful run. If closing the run state fails, Firecube keeps the workspace and logs an error. The workspace of a failed run is then not available for inspection.

To choose between direct and staged writes, or to size the workspace, use [Tune Performance](tune-performance.md).

## Enable Observability Before You Need It

Enable metrics, traces and JSON logs before the first production run. The steps are in [Enable Observability](enable-observability.md). The model is in [Observability](../concepts/observability/index.md).

## Production Checklist

- Run one product URI per job.
- Pass the required CLI flags explicitly.
- Keep the ChunkManager records with the product.
- Upgrade each Firecube 0.1.8 cube with one writer before you start many pods.
- Inject credentials through environment variables or job secrets.
- Choose each retry from the plugin class, as [Retries And Recovery](../concepts/orchestration/retries.md) states.
- Choose the parallelism from the plugin class and the output format.
- Set the workspace path and the cleanup for staged writes.
- Configure logs, metrics and traces before the first run.

## Next Steps

- **Next task:** [Tune Performance](tune-performance.md). Tune batches, writes, uploads and memory.
- **Next task:** [Enable Observability](enable-observability.md). Push metrics, export traces, set the log format.
- **Concept:** [Write Domains](../concepts/parallel-writes/write-domains.md). Choose safe workers and write domains.
- **Task:** [Operations](index.md). Inspect, recover and clean up products.
