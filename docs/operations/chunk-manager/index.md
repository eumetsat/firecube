# ChunkManager Operations

This page is for operators who run the `.firecube/` control plane of one product. After it, you know which page covers your situation.
ChunkManager commands inspect and change product-local run history, span
records, write claims, and the checkpoint. See
[Control Plane (ChunkManager)](../../concepts/control-plane.md) for the record kinds.

## Command Groups

| Command group | Use it for |
|---|---|
| `firecube chunks list` | Inspect ChunkManager records and span coverage. |
| `firecube chunks runs` | Inspect or abandon ingestion runs. |
| `firecube chunks claims` | Inspect or clear write-coordination claims. |
| `firecube chunks delete` | Delete tracked records, and the storage objects of records that have them. |
| `firecube chunks delete-span` | Delete storage chunks described by span records. |
| `firecube chunks compact` | Check or rebuild the checkpoint. |

## Find The Page For Your Situation

| Situation | Page |
|---|---|
| You want to see runs, claims, records or the checkpoint. | [Inspect ChunkManager State](inspect.md) |
| A kill stopped a command, or a claim blocks a command. | [Recover Runs And Claims](recover.md) |
| A run recorded `failed` and you want to run it again. | [Resume After A Failed Batch](../recover/resume-after-a-failed-batch.md) |
| A crash left many stale runs and claims. | [Post-Crash Recovery](post-crash-recovery.md) |
| `chunks runs list` shows a run with the status `damaged`. | [Abandon A Damaged Run](../recover/abandon-a-damaged-run.md) |
| A command refuses because an upgrade stopped while an older writer ran. | [Finish An Interrupted Upgrade](../recover/recover-interrupted-upgrade.md) |
| You want to delete tracked records or storage objects. | [Delete Records And Data](delete-data-and-records.md) |
| You want to delete the data of a span or write a range again. | [Delete Spans And Reingest A Range](delete.md) |
| The checkpoint is missing or damaged. | [Checkpoint](compact.md) |

For the meaning of a run, a claim and the word stale, see [Runs, Claims And Staleness](../../concepts/runs-and-claims.md).

## Locate The Product

Pass the product URI through `-t/--target` so the command locates the product
directly. Every ChunkManager command reads the product label back from the store.
If the store records no label, the command exits 2 and names `firecube adopt`.

```bash
firecube chunks list --target "file:///data/products/MY_PRODUCT.zarr"
```

`firecube chunks` may also print storage-configuration log lines when logging
is enabled. The command result is the table or JSON payload.

## Choose A Scope

`chunks list`, `chunks claims list` and `chunks delete` take `--target` or `--all-products`. A run with neither flag exits 2. A run with both flags exits 2 too. Both runs print `Provide exactly one of --target or --all-products.`

Every other `chunks` command takes `--target` and no `--all-products`. Without `--target`, such a command exits 2 and prints `Error: Missing option '-t' / '--target'.`

A `chunks` command with `--target` reads the endpoint and keys only if `FIRECUBE_STORAGE_TYPE` is set or `config.toml` has a `[storage]` section.

`--all-products` needs a storage configuration. For the setup, see [Storage Setup For `--all-products`](delete-data-and-records.md#preflight).

## Next Steps

- **Task:** [Inspect ChunkManager State](inspect.md). List records, runs, claims, or the checkpoint.
- **Task:** [Recover Runs And Claims](recover.md). Recover a stuck run or stale claim.
- **Task:** [Delete Records And Data](delete-data-and-records.md). Delete tracked records and storage objects.
- **Task:** [Delete Spans And Reingest A Range](delete.md). Delete the data of a span or write a range again.
- **Task:** [Checkpoint](compact.md). Check or rebuild the checkpoint that readers start from.
