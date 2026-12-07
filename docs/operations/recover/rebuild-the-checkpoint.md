# Rebuild The Checkpoint

Operators use this task to write the checkpoint of one product again. After it, a checkpoint at the head of the ledger exists, and readers read from it. Use it when `chunks compact status` reports a damaged checkpoint. The examples show a product with a damaged hint and a missing block.

## Before You Begin

- Stop every writer of the product. The rebuild refuses while a claim exists.
- Pass the product URI to every command with `--target`.
- If the product is on S3, configure the storage credentials.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

A writer writes the checkpoint by itself. See [Ledger And Checkpoint](../../concepts/ledger-and-checkpoint.md) for the reason.

## Step 1: Read The Checkpoint Status

Read the status of the checkpoint.

=== "CLI"

    ```bash
    firecube chunks compact status \
      --target "file://${PWD}/out/checkpoint.zarr"
    ```

    ```text
    Error: The checkpoint hint file:///tmp/firecube-docs/out/checkpoint.zarr/.firecube/checkpoint/_hint.json is damaged: b'{\n'. Rebuild the checkpoint.
    ```

=== "Python"

    {{ python_example("ProductChunkCompact.status", "status-damaged-checkpoint") }}

## Step 2: List The Claims And Unfinished Runs

List the claims, then the runs with the status `started` and `damaged`. All three lists must be empty.

=== "CLI"

    ```bash
    firecube chunks claims list \
      --target "file://${PWD}/out/checkpoint.zarr"
    firecube chunks runs list \
      --target "file://${PWD}/out/checkpoint.zarr" \
      --status started
    firecube chunks runs list \
      --target "file://${PWD}/out/checkpoint.zarr" \
      --status damaged
    ```

    ```text
    No claims found.
    No runs found for quickstart_plugin.
    No runs found for quickstart_plugin.
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-before-rebuild") }}

## Step 3: Preview The Rebuild

Add `--dry-run`. The command leaves the store unchanged. In Python, pass `dry_run=True`. The result has `dry_run` set to `True` and `written` set to `False`, and `head` holds the ledger head.

=== "CLI"

    ```bash
    firecube chunks compact rebuild \
      --target "file://${PWD}/out/checkpoint.zarr" \
      --dry-run
    ```

    ```text
    [dry-run] Would rebuild checkpoint for product 'quickstart_plugin'
    ```

=== "Python"

    {{ python_example("ProductChunkCompact.rebuild", "preview-damaged-rebuild") }}

## Step 4: Rebuild The Checkpoint

Run the command without `--dry-run`. The command reads every block that the manifest names. It rebuilds a block that is damaged or missing.

=== "CLI"

    ```bash
    firecube chunks compact rebuild \
      --target "file://${PWD}/out/checkpoint.zarr"
    ```

    ```text
    Rebuilt checkpoint for quickstart_plugin: checkpoint=1 head=1 repaired_blocks=1
    ```

=== "Python"

    {{ python_example("ProductChunkCompact.rebuild", "rebuild-damaged-checkpoint") }}

## Step 5: Verify The Checkpoint

Read the status again. The field `Tail` counts the ledger entries after the checkpoint.

=== "CLI"

    ```bash
    firecube chunks compact status \
      --target "file://${PWD}/out/checkpoint.zarr"
    ```

    ```text
    Product:    quickstart_plugin
    Checkpoint: 1
    Head:       1
    Tail:       0
    Age:        1s
    Manifest:   file:///tmp/firecube-docs/out/checkpoint.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000001.json
    ```

=== "Python"

    {{ python_example("ProductChunkCompact.status", "status-rebuilt-checkpoint") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `No checkpoint found for …` | The store holds no checkpoint. A read replays the ledger. | Run step 4. |
| `Cannot rebuild checkpoint for …: blocking claims exist: …` (exit 1) | A claim exists, so a writer can be active. | See [Recover After A Crash](recover-after-a-crash.md) or [Clear A Blocking Claim](clear-a-blocking-claim.md). |
| `Cannot rebuild checkpoint for …: non-terminal runs exist: …` (exit 1) | A run has not ended, or its record is damaged. | Abandon the run. See [Abandon A Stuck Run](abandon-a-stuck-run.md) or [Abandon A Damaged Run](abandon-a-damaged-run.md). |
| `Run … is damaged (…), and its spans cannot be judged, so nothing is read.` (exit 1) | An event segment of a run does not parse. | See [Abandon A Damaged Run](abandon-a-damaged-run.md). |

## What's Next

- **Next task:** [Upgrade A Store Of The Old Layout](upgrade-a-store-of-the-old-layout.md) pays the upgrade of a store from Firecube 0.1.8 once.
- **Task:** [Recover After A Crash](recover-after-a-crash.md) sweeps the stale runs and claims of a crash.
- **Concept:** [Ledger And Checkpoint](../../concepts/ledger-and-checkpoint.md) explains why a missing checkpoint costs time and not correctness.
- **Reference:** [Checkpoint](../../reference/control-plane-spec.md#checkpoint) lists the files of the checkpoint.
