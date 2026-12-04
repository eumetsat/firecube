# Show The Checkpoint

Operators use this task to read the checkpoint of a product and the ledger entries after it. After it, you can decide whether to rebuild the checkpoint.

## Before You Begin

- Make sure that the store records a product label. The cube of [Run Ingestion](../../getting-started/learn/run-an-ingest.md) does.

A writer writes a checkpoint at every 10th ledger number. [Rebuild The Checkpoint](../recover/rebuild-the-checkpoint.md) writes one at once.

The command reads the checkpoint and leaves the product unchanged. The examples run in the directory of the learning path. They read `out/quickstart_plugin_out.zarr` after a rebuild. On S3, use your target URI.

## Step 1: Read The Status

`Checkpoint` is the number of the ledger entry that the checkpoint folds up to. `Head` is the number of the newest entry. `Tail` is `Head` minus `Checkpoint`. A read replays this many entries after the checkpoint.

=== "CLI"

    ```bash
    firecube chunks compact status --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Product:    quickstart_plugin
    Checkpoint: 2
    Head:       2
    Tail:       0
    Age:        1s
    Manifest:   file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000002.json
    ```

=== "Python"

    {{ python_example("ProductChunkCompact.status", "show-status") }}

[`ProductChunkCompact.status`][firecube.ProductChunkCompact.status] returns a [`CheckpointStatus`][firecube.CheckpointStatus]. If the product has no checkpoint, the command prints `No checkpoint found for <label>`.

## Step 2: Read The Status As JSON

Use `--format json` when a script must branch on the result. The keys `blocks` and `active_spans` count the blocks of the checkpoint and the spans in effect.

=== "CLI"

    ```bash
    firecube chunks compact status \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --format json
    ```

    ```json
    {
      "exists": true,
      "checkpoint": 2,
      "head": 2,
      "tail": 0,
      "manifest": "file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000002.json",
      "blocks": 4,
      "active_spans": 2,
      "written_at": "2026-12-04T11:12:33.632380+00:00",
      "age_seconds": 2.2361841201782227,
      "age_human": "2s"
    }
    ```

=== "Python"

    {{ python_example("ProductChunkCompact.status", "show-status-json") }}

If the product has no checkpoint, the command prints `{"exists": false}`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `No checkpoint found for <label>` | The product has no checkpoint. A read replays the ledger from entry 1. | Run [Rebuild The Checkpoint](../recover/rebuild-the-checkpoint.md) if reads are slow. |
| `The checkpoint hint … is damaged` (exit 1) | The file `.firecube/checkpoint/_hint.json` is not valid. | Run [Rebuild The Checkpoint](../recover/rebuild-the-checkpoint.md). |
| `records no product label` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md). |
| `Missing option '-t' / '--target'.` (exit 2) | The command takes `--target`. | Pass `--target`. |

## What's Next

- **Next task:** [Rebuild The Checkpoint](../recover/rebuild-the-checkpoint.md) writes the checkpoint at the head of the ledger.
- **Task:** [List Runs And Claims](list-runs-and-claims.md) reads the runs that the ledger entries end.
- **Concept:** [Ledger And Checkpoint](../../concepts/ledger-and-checkpoint.md) explains why a missing checkpoint costs time and not correctness.
- **Reference:** [`ProductChunkCompact.status`][firecube.ProductChunkCompact.status] reads the status from Python.
