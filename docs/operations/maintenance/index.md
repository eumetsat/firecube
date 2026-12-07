# Before You Run A Maintenance Command

Operators read this page once before they run a command that changes a finished product. After it, you know the rules that every such command shares.

A maintenance command changes a product that already holds data. The table names each command and the task that owns it.

## Before You Begin

- Install Firecube. Activate its virtual environment with `source .venv/bin/activate`.
- Make sure that you can write to the product.
- Stop every writer of the product. [Exclusive Maintenance](../../concepts/maintenance-runs.md) names the writers that the claim refuses and the writers it cannot stop.
- Pass the product URI with `--target`. If the product is on S3, configure the storage credentials first.
- Make sure that the store records a product label. See [Product Label](#product-label).

## Commands

Each command changes a finished product. Every command of the table takes `--target`, except `firecube zarr metadata revisions`.

| Command | Use it to |
|---|---|
| `firecube adopt` | Give a store that Firecube did not write a control plane and a label. |
| `firecube snapshot` | Capture the metadata documents of a product, compare two captures and restore one. |
| `firecube zarr metadata` | Change attributes in the metadata documents, or list the installed Zarr metadata revisions. |
| `firecube zarr index` | Show, verify and rebuild the resolved index. |
| `firecube zarr upgrade` | Convert a Zarr v2 store to Zarr v3 in place. |
| `firecube zarr rechunk` | Copy a product into a new layout. |
| `firecube zarr multires` | Add coarser layers for viewers. |
| `firecube zarr consolidate-time-coord` | Rewrite the time coordinate into dense chunks. |
| `firecube release` | Name one state of the metadata and detect later whether it changed. |
| `firecube archive` | Pack a product into an archive and restore it. |

**Pages:** [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md) · [Take A Snapshot](../snapshots/take.md) · [Change Zarr Metadata](../zarr/change-metadata.md) · [Rebuild The Resolved Index](../zarr/resolved-index/rebuild.md) · [Run The Zarr v2 To v3 Upgrade](../zarr/upgrade/run.md) · [Plan And Run A Rechunk](../zarr/rechunk/plan-and-run.md) · [Build Multiresolution Layers](../zarr/multires.md) · [Consolidate The Time Coordinate](../zarr/consolidate-time-coord.md) · [Create A Copied Release](../releases/create-a-copied-release.md) · [Create A Full Archive](../archive/create-a-full-archive.md)

## Product Label

A command that changes the product reads its label back from the store. If the store records none, the command exits 2 and leaves the store unchanged. The message names `firecube adopt` as the fix.

These commands need no recorded label:

- `firecube adopt`, which records the label
- `firecube zarr index rebuild`
- `firecube archive create` and `firecube archive restore`

`firecube adopt` and `firecube zarr index rebuild` require `--product-name`. [Product Label](../../concepts/product-label.md) owns the rules of the label.

## Dry Runs

A dry run reads the product and reports the plan. The store stays unchanged. `--dry-run` runs the same admission as the real run for these commands:

- `adopt`, `snapshot restore` and `release create`
- `zarr metadata set`, `zarr metadata apply` and `zarr metadata consolidate`
- `zarr upgrade`, `zarr rechunk` and `zarr multires`
- `archive create` and `archive restore`

If another claim, an unfinished run or a damaged run blocks the real run, the dry run exits 1. The message names the claim owner or the run. A command that has nothing to do reports it only after the admission.

`snapshot take`, `zarr consolidate-time-coord` and `zarr index rebuild` take `--dry-run` too.

## Confirmation

These commands ask for confirmation before they change the store:

- `adopt` and `release create`
- `zarr metadata set` and `zarr metadata apply`
- `snapshot restore` and `zarr upgrade`

On a terminal, the command asks a question. Off a terminal, the command exits 2 until you add `--yes-i-really-mean-it`. `--dry-run` skips the question.

`archive create` and `archive restore` ask only when you enable overwrite. `--overwrite` enables it for both. For `archive create`, the key `overwrite` in the `[archive]` configuration also enables it. `--dry-run` does not skip the question for these two commands.

## What's Next

- **Concept:** [Exclusive Maintenance](../../concepts/maintenance-runs.md) explains how a maintenance run keeps other writers away.
- **Task:** [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md) frees a product after a kill.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option.
