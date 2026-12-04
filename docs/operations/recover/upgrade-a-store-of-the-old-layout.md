# Upgrade A Store Of The Old Layout

Operators use this task to upgrade the control plane of a store that Firecube 0.1.8 wrote. After it, `schema.json` names the layout `ledger-v1`, and the store has a checkpoint. The first writer of this version upgrades a store by itself. Use this task to pay the cost once, on one machine.

## Before You Begin

- Stop every writer of Firecube 0.1.8. An upgraded store refuses them.
- If many pods write to the store, run this task from one pod first. Each pod that writes before the upgrade ends pays its cost.
- Pass the product URI to every command with `--target`.
- If the product is on S3, configure the storage credentials.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI. The cost of the upgrade is in [Upgrade](../../reference/control-plane-spec.md#upgrade).

## Step 1: Read The Layout

Read `schema.json` in the `.firecube/` directory. The old layout is `chunkmanager-v2`.

```bash
cat out/old.zarr/.firecube/schema.json
```

```text
{"schema_version": "v2", "layout": "chunkmanager-v2", "created_at": 1796382533.276959}
```

## Step 2: Run The Upgrade

The command `chunks compact rebuild` is a writer, so it upgrades the store first. Then it writes the checkpoint.

=== "CLI"

    ```bash
    firecube chunks compact rebuild \
      --target "file://${PWD}/out/old.zarr"
    ```

    ```text
    Rebuilt checkpoint for quickstart_plugin: checkpoint=2 head=2 repaired_blocks=0
    ```

=== "Python"

    {{ python_example("ProductChunkCompact.rebuild", "upgrade-old-layout") }}

## Step 3: Verify The Layout

Read `schema.json` again. Then read the status of the checkpoint.

=== "CLI"

    ```bash
    cat out/old.zarr/.firecube/schema.json
    ```

    ```text
    {"schema_version": "v3", "layout": "ledger-v1", "created_at": 1796382729.3665066}
    ```

    ```bash
    firecube chunks compact status \
      --target "file://${PWD}/out/old.zarr"
    ```

    ```text
    Product:    quickstart_plugin
    Checkpoint: 2
    Head:       2
    Tail:       0
    Age:        1s
    Manifest:   file:///tmp/firecube-docs/out/old.zarr/.firecube/checkpoint/manifests/00000000/00000000000000000002.json
    ```

=== "Python"

    {{ python_example("ProductChunkCompact.status", "status-upgraded-store") }}

The upgrade removes the directories `active/` and `compact/`. The directory `snapshots/` stays, and Firecube ignores it.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `The upgrade of … was interrupted after its fence` (exit 1) | The upgrade stopped while a 0.1.8 writer ended a run. | Do not repeat the command. Follow [Finish An Interrupted Control-Plane Upgrade](recover-interrupted-upgrade.md). |
| `Unsupported event schema version in …: v3` (exit 1) | A Firecube 0.1.8 writer met the upgraded store. | Run the command with this version of Firecube. |
| `The runs of … cannot all be read, so its control plane is not upgraded` | A run record is unreadable, so the upgrade wrote nothing. | Read the runs that the message lists. See [Abandon A Damaged Run](abandon-a-damaged-run.md). |

## What's Next

- **Next task:** [Rebuild The Checkpoint](rebuild-the-checkpoint.md) writes the checkpoint again after damage.
- **Task:** [Finish An Interrupted Control-Plane Upgrade](recover-interrupted-upgrade.md) recovers a store whose upgrade stopped.
- **Concept:** [Ledger And Checkpoint](../../concepts/ledger-and-checkpoint.md) explains the layout that the upgrade writes.
- **Reference:** [Upgrade](../../reference/control-plane-spec.md#upgrade) lists the steps and the request bound.
