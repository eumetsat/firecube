# Restore A Snapshot

Operators use this task to put the Zarr metadata documents of a snapshot back onto a product. After it, the documents match the snapshot, and the run took a snapshot that undoes the restore.

## Before You Begin

- Stop every writer of the product. The restore takes the exclusive maintenance claim. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Make sure that the store records a product label. If it records none, see [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md).
- Copy the full identifier of the snapshot from [List And Show Snapshots](list-and-show.md). The command refuses `latest`.

The restore writes metadata documents only. It writes no chunk and no control-plane document.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `out/cube.zarr`. The snapshot is the one that a metadata change took before it wrote. See [Change Zarr Metadata](../zarr/change-metadata.md). On S3, substitute your target URI.

## Step 1: Preview The Restore

Add `--dry-run` to list the documents that the restore writes. A dry run takes no claim and leaves the store unchanged. It refuses like the real run if a claim or an unfinished run exists.

=== "CLI"

    ```bash
    firecube snapshot restore <snapshot-id> \
      --target "file://${PWD}/out/cube.zarr" \
      --dry-run
    ```

    ```text
    would write zarr.json
    ```

=== "Python"

    {{ python_example("ProductSnapshot.restore", "undo-preview") }}

Each line begins with `would write` or `would remove`. The restore writes a document only if its bytes differ from the bytes in the snapshot.

## Step 2: Run The Restore

!!! warning "A writer outside Firecube ignores the maintenance claim"
    Stop every writer of the product before this step.

Run the command without `--dry-run`. On a terminal, it asks for confirmation. Off a terminal, it exits 2 until you add `--yes-i-really-mean-it`.

=== "CLI"

    ```bash
    firecube snapshot restore <snapshot-id> \
      --target "file://${PWD}/out/cube.zarr" \
      --yes-i-really-mean-it
    ```

    ```text
    before snapshot 7ecaf4ac2555d4ca8f4c0124e4eaa74154dd3a6a6b85069e6eb6fe3ea9b75938
    will write zarr.json
    restored snapshot f9df8604e90bbbe91fd88d2917d4a72dc5d60f9401be838979b761444be36dd1: 1 documents changed in run snapshot-restore-581782c2-f6f3-4c7a-9c5d-16c779c0a0f0
    ```

=== "Python"

    {{ python_example("ProductSnapshot.restore", "undo-a-change") }}

The line `before snapshot` names a `coherent` snapshot that the run took before it wrote. The last line names the run and counts the documents that changed.

The run removes a `.zattrs` or `.zmetadata` that the snapshot lacks. It writes the root image last. If the snapshot holds a consolidated image, the run keeps its bytes. If that image is stale, the run writes a rebuilt image instead.

If the restore rewrites a key that a metadata revision set, `zarr metadata list` marks that revision `undone`. See [Apply A Plugin Metadata Revision](../zarr/apply-a-metadata-revision.md#failure-recovery).

With `-f json`, the progress lines go to stderr. Stdout holds one object with the keys `outcome`, `run_id`, `snapshot`, `before_snapshot`, `documents` and `removed`. The outcome is `restored`, `current` or `dry-run`.

## Step 3: Verify The Restore

Run the preview again. If the product holds the documents of the snapshot, the command leaves the store unchanged and exits 0.

=== "CLI"

    ```bash
    firecube snapshot restore <snapshot-id> \
      --target "file://${PWD}/out/cube.zarr" \
      --dry-run
    ```

    ```text
    product quickstart_plugin holds the documents of snapshot f9df8604e90bbbe91fd88d2917d4a72dc5d60f9401be838979b761444be36dd1; nothing is written
    ```

=== "Python"

    {{ python_example("ProductSnapshot.restore", "verify-restore") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `names no fixed snapshot` (exit 1) | The argument is `latest`. | Pass the full identifier from `snapshot list`. |
| `is not a snapshot id: expected 64 lowercase hex digits` (exit 1) | The argument is a prefix or holds a capital letter. | Copy the full identifier from `snapshot list`. |
| `Confirmation required: snapshot restore changes the store` (exit 2) | The command has no terminal and no `--yes-i-really-mean-it`. | Add the option, or add `--dry-run`. |
| `the data layout changed since it was taken` (exit 1) | A node appeared or vanished, or a shape, chunk grid, codec, data type or fill value changed. The restore wrote nothing. | Restore a snapshot that matches the layout. |
| `holds both Zarr v3 and v2 metadata` (exit 1) | An interrupted `zarr upgrade` left both formats. The restore wrote nothing. | Finish the upgrade. See [Resume An Interrupted Upgrade](../zarr/upgrade/resume.md). |
| The command stopped after Ctrl-C (exit 130) | The run recorded the failure and released the claim. | Run the same command again with the same identifier. The rerun plans from the live documents and takes a new before snapshot. |
| `Cannot run snapshot_restore for product …: run(s) hold an attempt marker` (exit 1) | A run did not end, or a kill left its claim. The restore wrote nothing. | See [Recover After A Crash](../recover/recover-after-a-crash.md), or [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md) if you killed a restore. |

## Clean Up

The restore is undoable. Restore the identifier on the line `before snapshot`. Copy it from step 2.

=== "CLI"

    ```bash
    firecube snapshot restore <before-snapshot-id> \
      --target "file://${PWD}/out/cube.zarr" \
      --yes-i-really-mean-it
    ```

    ```text
    before snapshot 3a522bfbdad6565a67705f795d8eedcb4c2e3e0f4bc5013248ca25d283dd6b83
    will write zarr.json
    restored snapshot 7ecaf4ac2555d4ca8f4c0124e4eaa74154dd3a6a6b85069e6eb6fe3ea9b75938: 1 documents changed in run snapshot-restore-0802bfc0-b639-4c62-bab1-3683168b8257
    ```

=== "Python"

    {{ python_example("ProductSnapshot.restore", "undo-the-restore") }}

## What's Next

- **Next task:** [Apply A Plugin Metadata Revision](../zarr/apply-a-metadata-revision.md) applies a metadata revision again after a restore.
- **Task:** [Compare Two Snapshots](compare.md) shows what a restore changes.
- **Concept:** [Metadata Snapshots](../../concepts/versioning/metadata-snapshots.md) explains what a restore cannot put back.
- **Concept:** [Exclusive Maintenance](../../concepts/maintenance-runs.md) explains the claim that the restore takes.
- **Reference:** [`firecube snapshot restore`](../../reference/cli.md) lists every option.
