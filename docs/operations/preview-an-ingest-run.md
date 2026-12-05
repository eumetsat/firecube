# Preview An Ingest Run

Operators use this task to preview an ingest run before it writes. After it, you know the batches of the run and the checks that block it.

## Before You Begin

- Install the plugin and stage the source files. See [Run Ingestion](../getting-started/learn/run-an-ingest.md).
- If the product is on S3, configure the storage credentials. See [Configure S3 Access](s3-access.md).
- Pass the product URI to every command with `--target`.

A preview takes no claim, so no writer needs to stop. The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

## Step 1: Preview The Run

Add `--dry-run` to the command of the real run. The command plans the run and prints the plan. It leaves the target unchanged.

The plan goes to stdout. The log lines go to stderr, which the example writes to `job.log`.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/cube.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --dry-run 2>job.log | jq .plan
    ```

    ```text
    {
      "batches": [
        {
          "batch_id": "quickstart_plugin_batch_0000",
          "files_count": 4,
          "size_bytes": 40936,
          "groups": [
            "default"
          ]
        }
      ],
      "batches_total": 1,
      "batches_truncated": false,
      "groups": [
        "default"
      ],
      "slot_range": null,
      "resume_guard": {
        "status": "pass",
        "reason": null
      },
      "fresh_output": {
        "status": "pass",
        "required": false,
        "reason": null
      },
      "maintenance": {
        "status": "pass",
        "reason": null
      },
      "index": {
        "status": "none",
        "reason": null
      },
      "window_alignment": {
        "status": "none",
        "reason": null
      },
      "blocked": []
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "preview") }}

The plan lists the batches, the groups and one entry for each check. The list `blocked` names every check that blocks the run. If the list is empty, the run can proceed.

List the output directory. The preview created no product:

```bash
ls out
```

```text
ls: cannot access 'out': No such file or directory
```

## Step 2: Run The Ingest

Run the command again without `--dry-run`. The example keeps three fields of the summary.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/cube.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged 2>job.log | jq "{stored_at, files, run_id}"
    ```

    ```text
    {
      "stored_at": "file:///tmp/firecube-docs/out/cube.zarr",
      "files": 14,
      "run_id": "quickstart_plugin-host-620afb3a44b24fb4abe48becc73702b5"
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "run") }}

## Step 3: Preview The Repeat Run

Preview the same run once more. The product now holds the entries of step 2. The resume guard blocks a second run on them.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/cube.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --dry-run 2>job.log | jq .plan.resume_guard
    ```

    ```text
    {
      "status": "blocked",
      "reason": "Existing entries for product 'quickstart_plugin' (plugin=quickstart_plugin) detected. Rerun with resume_existing=true to continue, or force_reingest=true to overwrite. Use validate_zarr=true to inspect storage (may be slow)."
    }
    ```

    The command exits 1 when `blocked` is not empty:

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/cube.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --dry-run > /dev/null 2>&1; echo "exit code: $?"
    ```

    ```text
    exit code: 1
    ```

=== "Python"

    {{ python_example("Product.ingest", "preview-repeat") }}

Exit code 2 means the invocation is wrong. See [Exit Codes](../reference/cli-conventions.md#exit-codes).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `blocked` lists `resume_guard` | Earlier runs wrote entries to the product. | Add `--option resume_existing=true` or `--option force_reingest=true`. See [Resume After A Failed Batch](recover/resume-after-a-failed-batch.md). |
| `blocked` lists `fresh_output` | The format needs a fresh target, and data or a claim exists. | Choose a new target. If a claim holds it, see [Clear A Blocking Claim](recover/clear-a-blocking-claim.md). |
| `blocked` lists `maintenance` | Another owner holds the exclusive maintenance claim. | Wait for the maintenance command. If it was killed, see [Recover After A Killed Maintenance Command](recover/recover-after-a-killed-maintenance-command.md). |
| `index` has the status `conflict` | The index of the plugin differs from the stored index. | See [Verify The Resolved Index](zarr/resolved-index/verify.md). |
| `blocked` lists `window_alignment` | The slot window holds part of a stored chunk or shard. | Choose a window that covers whole stored chunks. See [Fix A Chunk Ownership Refusal](parallel-writes/fix-chunk-ownership-refusal.md). |
| `--dry-run needs a BaseIngestor plugin that keeps run()` (exit 2) | The plugin replaces `run()`, so it cannot plan. | Run the ingest without a preview. |
| `Input data not found` | A local source does not exist. | Correct the path of `--input-data`. |

## What's Next

- **Next task:** [Control Workspace Cleanup](control-workspace-cleanup.md) sets the scratch directory of a staged run.
- **Next task:** [Measure A Slow Run](tune-performance/measure-a-slow-run.md) reads the phases of a finished run.
- **Concept:** [Re-Running A Product](../concepts/output-formats/zarr/rerun.md) states what a repeat run keeps and replaces.
- **Reference:** [CLI Conventions](../reference/cli-conventions.md#dry-run-and-confirmation) states the dry-run rules of every command.
