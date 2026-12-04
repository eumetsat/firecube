# Finish An Interrupted Control-Plane Upgrade

Operators use this task to recover a store whose upgrade of the control plane stopped after its fence. After it, the next write of this version upgrades the store. Use it when a command refuses with the message that names an interrupted upgrade. The examples show a store that a SIGKILL stopped during the upgrade.

## Before You Begin

- Stop every writer of both versions.
- Do not repeat the refused command before you finish the recovery.
- Open a shell on the machine that holds the store. The commands below delete files.

The refusal reads as follows. A v0.1.8 writer ended a run after the fence of the upgrade, so Firecube does not change the store.

```text
Error: The upgrade of quickstart_plugin was interrupted after its fence, and run quickstart_plugin-host-302c4b8059ad4689addb53de97799790 of an older release ended after that. The schema.json still names the old layout. Do not repeat the command. Follow the recovery on the page docs/operations/recover/recover-interrupted-upgrade.md.
```

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The steps use `jq`.

## Step 1: Copy The Control Plane

In the steps below, `R` is the `.firecube/` directory of the product. Copy it to a place outside the product.

```bash
R="${PWD}/out/interrupted.zarr/.firecube"
cp -a "$R" "${PWD}/out/interrupted.firecube.backup"
```

## Step 2: Read The Layout

Read `R/schema.json`. If it names `"layout": "ledger-v1"`, stop. The upgrade finished and this task does not apply.

```bash
cat "$R/schema.json"
```

```text
{"schema_version": "v2", "layout": "chunkmanager-v2", "created_at": 1796383265.377779}
```

## Step 3: List The Ledger Entries

The `op` of each entry must be `upgrade-fence` or `upgrade:<run id>`. If another `op` appears, stop and report the entry.

```bash
jq -r '[.n, .op] | @tsv' "$R"/ledger/*/*.json
```

```text
1	upgrade:quickstart_plugin-host-8b2d8466f8364ef9a6f9de5a1581e43f
2	upgrade-fence
```

## Step 4: Read The Fence Run Id

The fence run id is the `run_id` of the entry whose `op` is `upgrade-fence`. Its usual value is `ledger-upgrade`.

```bash
FENCE=$(jq -r 'select(.op == "upgrade-fence") | .run_id' "$R"/ledger/*/*.json); echo "$FENCE"
```

```text
ledger-upgrade
```

## Step 5: Delete The Checkpoint Files

!!! warning "These steps delete files from the store"
    Complete step 1 before you delete a file.

Delete every file under `R/checkpoint/` except the guard file `.firecube-claims.lock`.

```bash
find "$R/checkpoint" -type f ! -name .firecube-claims.lock -delete
```

## Step 6: Delete The Attempt Markers Of The Old Runs

Delete the files that match `R/attempts/*~ffffffffffffffffffffffffffffffff.json`.

```bash
rm -f "$R"/attempts/*~ffffffffffffffffffffffffffffffff.json
```

## Step 7: Delete The Fence Run

Delete the directory of the fence run.

```bash
rm -r "$R/runs/$FENCE"
```

## Step 8: Delete The Ledger Entries

Delete the files `R/ledger/*/*.json` from the highest number down. Keep every `.firecube-claims.lock` file and `R/product.json`.

```bash
for f in $(ls -r "$R"/ledger/*/*.json); do rm "$f"; done
```

If an interruption stops the deletions, finish the procedure from step 1.

## Step 9: Run The Command Again

The first write upgrades the store. Rebuild the checkpoint with it. In Python, the upgrade writes the checkpoint, so `written` reads `False`.

=== "CLI"

    ```bash
    firecube chunks compact rebuild \
      --target "file://${PWD}/out/interrupted.zarr"
    ```

    ```text
    Rebuilt checkpoint for quickstart_plugin: checkpoint=3 head=3 repaired_blocks=0
    ```

=== "Python"

    {{ python_example("ProductChunkCompact.rebuild", "rebuild-interrupted-upgrade") }}

## Step 10: Verify The Upgrade

Read `schema.json` again. List the runs.

```bash
cat "$R/schema.json"
```

```text
{"schema_version": "v3", "layout": "ledger-v1", "created_at": 1796383268.703935}
```

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/interrupted.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Skipped
    ---------------------------------------------------------------------------------------
    quickstart_plugin-host-8b2d8466f8364ef9a6f9de5a1581e43f complete   active   2     3      0      
    ledger-upgrade                       complete   active   1     0      0      
    quickstart_plugin-host-302c4b8059ad4689addb53de97799790 complete   active   2     3      2      
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-runs-after-upgrade-recovery") }}

The layout is `ledger-v1`. The listing holds the runs of the old layout, the run that ended after the fence, and the run `ledger-upgrade`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| Step 2 shows `"layout": "ledger-v1"` | The upgrade finished. | Run the command again. This task does not apply. |
| Step 3 finds an `op` that is neither `upgrade:<run id>` nor `upgrade-fence` | The ledger holds an entry that this task does not cover. | Stop. Report the entry. |
| Step 5 prints `No such file or directory` | The crash came before the checkpoint. | Go to step 6. |

## What's Next

- **Task:** [Upgrade A Store Of The Old Layout](upgrade-a-store-of-the-old-layout.md) pays the upgrade of a store from Firecube 0.1.8 once.
- **Task:** [Recover After A Crash](recover-after-a-crash.md) sweeps the stale runs and claims of a crash.
- **Reference:** [Upgrade](../../reference/control-plane-spec.md#upgrade) lists the steps of the upgrade.
