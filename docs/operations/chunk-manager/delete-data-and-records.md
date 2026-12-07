# Delete Span Records

Operators use this task to delete the span records of a product. After it, `firecube chunks list` shows none of the deleted records. The command keeps the data that the records describe. To delete that data, see [Delete The Data Of A Span](delete-the-data-of-a-span.md).

## Before You Begin

- Stop every writer of the product. The command refuses while a run holds an attempt marker. See [Attempt Markers](../../concepts/runs-and-claims.md#attempt-markers).
- Keep the `.firecube/` directory with the product. Removing it discards the run history and the claim state.
- If the product is on S3, make the storage credentials available to the command.

The examples run in the directory of the learning path. The product is `out/scratch.zarr`, a scratch copy. This command writes it:

```bash
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/scratch.zarr" \
  --product-name quickstart_plugin \
  --write-mode direct
```

## Step 1: Preview The Deletion

Pass exactly one of `--target` and `--all-products`. A dry run reads only. It leaves the store unchanged and asks no confirmation.

=== "CLI"

    ```bash
    firecube chunks delete \
      --target "file://${PWD}/out/scratch.zarr" \
      --dry-run
    ```

    ```text

    DRY RUN - Would delete:
      Chunks: 1
      Products: quickstart_plugin
    Records without storage objects: 1 (their data stays in storage; use firecube chunks delete-span to delete span data)
    ```

=== "Python"

    {{ python_example("ProductChunks.delete_plan", "preview") }}

Add a filter to narrow the deletion. Run the preview again to see its effect.

| Option | Selects |
|---|---|
| `--pattern <glob>` | Records whose key matches the glob. Repeat the option for more globs. |
| `--range <start>,<end>` | Records written between two dates, as `YYYY-MM-DD`. |
| `--start-date`, `--end-date` | Records written after or before one date. |
| `--time-range <start>:<end>` | Spans whose data time overlaps the range, in ISO 8601. |
| `--type <type>` | Records of the type `chunk` or `meta`. |
| `--meta <key>=<value>` | Records whose metadata holds the value. |

Two options change what the command deletes from each match. Current writers record no storage objects in span records, so the storage part deletes nothing. `--storage-only` and the storage part of `chunks delete` act on span records that name storage objects.

| Option | Deletes |
|---|---|
| `--manifest-only` | The records. The storage objects stay. |
| `--storage-only` | The storage objects. The records stay. |

To act on every product under the storage base, pass `--all-products` instead of `--target`. Set `type` and a base in the `[storage]` section of `config.toml`. Then the preview lists each product with its URI.

## Step 2: Delete The Records

!!! warning "A deleted record cannot return"
    Read the counts of step 1 before this step.

Run the command again without `--dry-run`. Add `--yes-i-really-mean-it` to skip the question. Off a terminal, the command reads the answer from standard input. It exits 130 when the input is empty.

=== "CLI"

    ```bash
    firecube chunks delete \
      --target "file://${PWD}/out/scratch.zarr" \
      --yes-i-really-mean-it
    ```

    ```text

    Deleted 1 chunks
    Records without storage objects: 1 (their data stays in storage; use firecube chunks delete-span to delete span data)
    ```

=== "Python"

    {{ python_example("ProductChunks.delete", "run") }}

## Step 3: Verify The Result

List the records of the product. The deleted records are gone.

=== "CLI"

    ```bash
    firecube chunks list --target "file://${PWD}/out/scratch.zarr"
    ```

    ```text
    No chunks found matching criteria.
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "list-deleted") }}

List the arrays of the group. The data of the deleted span stays in the store.

```bash
ls out/scratch.zarr/default
```

```text
firecube_timestamp_state
humidity_pct
latitude
longitude
temperature_c
timestamp
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Provide exactly one of --target or --all-products.` (exit 2) | The command has neither option, or both. | Pass `--target <product URI>` or `--all-products`. |
| `--all-products scans the base URI of the [storage] configuration, and none is set.` (exit 2) | The configuration names no storage base. | Define `[storage]` in `config.toml`, or pass `--target`. |
| `Confirmation required: --all-products deletes across all products.` (exit 2) | The shell has no terminal and the command lacks the flag. | Preview with `--dry-run`. Then add `--yes-i-really-mean-it`. |
| `Aborted!` (exit 130) | The question had no answer. | Add `--yes-i-really-mean-it`. |
| `Cannot specify both --manifest-only and --storage-only` (exit 1) | The two options exclude each other. | Pass one of them. |
| `No chunks found matching the given criteria.` | No record matches the filters. The note names the time axis that the option filters. | Use `--range` for the time of the record. Use `--time-range` for the data time. |
| `Cannot run delete_chunks for product …: run(s) hold an attempt marker` (exit 1) | A run that has not ended holds a marker. | Run the command that the message prints, after you stop the writer. See [Recover After A Crash](../recover/recover-after-a-crash.md). |
| Access denied on an `s3://` product | The URI carries no credentials. | Make the credentials available to the command. |

## What's Next

- **Next task:** [Delete The Data Of A Span](delete-the-data-of-a-span.md) deletes the data that a span wrote.
- **Task:** [List Records](list-records.md) finds the records before a deletion.
- **Task:** [Rebuild The Checkpoint](../recover/rebuild-the-checkpoint.md) writes the checkpoint at once after a cleanup.
- **Concept:** [Control Plane](../../concepts/control-plane.md) explains the kinds of record.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `chunks delete`.
