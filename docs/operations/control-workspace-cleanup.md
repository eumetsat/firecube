# Control Workspace Cleanup

Operators of a staged run use this task to set the scratch directory and to delete it when the run ends. After it, a run leaves no workspace on the host.

## Before You Begin

- Run in staged mode. A staged run writes a copy in a local workspace and publishes it after the pipeline ends.
- Choose a directory on a disk with enough space for the product.
- Choose a directory that holds nothing else.

If you set no `workspace`, Firecube creates a directory in the system temporary directory. The run leaves it in place.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

## Step 1: Run With A Workspace And Cleanup

!!! warning "Cleanup deletes the whole workspace directory"
    Name a directory that holds only the workspace of this run.

Set `workspace` to the directory. Set `cleanup_workspace` to `true`. Firecube then deletes the directory after a failed run as well as after a successful run.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/cube.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option workspace="${PWD}/scratch" \
      --option cleanup_workspace=true 2>job.log | jq -r .stored_at
    ```

    ```text
    file:///tmp/firecube-docs/out/cube.zarr
    ```

=== "Python"

    {{ python_example("Product.ingest", "cleanup-workspace") }}

## Step 2: Verify The Workspace Is Gone

List the workspace directory:

```bash
ls scratch
```

```text
ls: cannot access 'scratch': No such file or directory
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The log has `Workspace … left in place` | Closing the run state failed, so Firecube kept the workspace. The writes of the run can still be in flight. | Read the warning `Closing the run state failed` above it. Delete the directory when no process uses it. |
| The workspace of a failed run is missing | `cleanup_workspace` deleted it with the failed run. | Run again without `cleanup_workspace` to keep the files for inspection. |
| Files of another task vanished from the workspace directory | Cleanup deletes the whole directory. | Name a directory that holds only the workspace. |

## What's Next

- **Next task:** [Speed Up Staged Upload](tune-performance/speed-up-staged-upload.md) sets the upload workers of a staged run.
- **Next task:** [Reduce Memory Use](tune-performance/reduce-memory-use.md) lowers the peak memory of a run.
- **Concept:** [Product Storage](../concepts/storage.md#the-write-mode) explains the write modes.
- **Reference:** [`EngineConfig`][firecube.plugin_sdk.EngineConfig] lists the defaults of `workspace` and `cleanup_workspace`.
