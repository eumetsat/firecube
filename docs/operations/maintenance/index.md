# Maintenance Operations

This page holds the prerequisites and the rules that the commands share when they change a finished product. These commands cover metadata, layout, snapshot, release and archive. The pages that own each family are [Zarr Products](../zarr/index.md), [Snapshot Metadata](../zarr/snapshots/index.md), [Releases](../releases/index.md) and [Archive Operations](../archive/index.md).

The metadata, snapshot and release commands do not write a chunk. Two options of `release create` read chunk objects: `--output` reads them to
copy them, and `--retain-versions` lists their versions.

Most maintenance commands read the product label back from the store. `adopt`, `archive create`, `archive restore` and `zarr index rebuild` need none. If the store records no label, the other commands exit 2. Run `firecube adopt` on such a store first. [Product Label](../../concepts/product-label.md) owns the rules of the label.

## Prerequisites

- Install Firecube, then activate its virtual environment:

  ```bash
  source .venv/bin/activate
  ```

- Make sure that you can write to the product.
- Stop every writer of the product before you run one of these commands:
  - `adopt`, `snapshot restore` and `release create`
  - `zarr metadata set`, `zarr metadata apply` and `zarr metadata consolidate`
  - `zarr upgrade`, `zarr rechunk`, `zarr multires` and `zarr consolidate-time-coord`

## Exclusive Maintenance Claim

A maintenance run takes the exclusive maintenance claim of the product. The commands that take it, the writers that it refuses and its limits are in [Exclusive Maintenance](../../concepts/maintenance-runs.md#the-exclusive-maintenance-claim). If a crash leaves the claim in place, follow [Recover Runs And Claims](../chunk-manager/recover.md).

## Command Groups

| Command group | Use it for |
|---|---|
| `firecube snapshot` | Capture the metadata documents of a product and compare two captures. |
| `firecube adopt` | Give a foreign store a control plane and a product label. |
| `firecube zarr metadata` | Change attributes in the metadata documents with a recorded Zarr metadata revision, and list the ones a product records. |
| `firecube zarr upgrade` | Convert a Zarr v2 store to Zarr v3 in place. See [Upgrade A Zarr v2 Store To v3](../zarr/upgrade/index.md). |
| `firecube zarr rechunk` | Copy a product into a new layout. See [Rechunk A Zarr Product](../zarr/rechunk/index.md). |
| `firecube zarr multires`, `firecube zarr consolidate-time-coord` | Add coarse layers, or rewrite the time coordinate into dense chunks. See [Build Multiresolution Layers](../zarr/multires.md) and [Consolidate The Time Coordinate Of A Zarr Product](../zarr/consolidate-time-coord.md). |
| `firecube zarr index` | Show, verify and rebuild the resolved index. See [Adopt And Index](../zarr/adopt-and-index.md). |
| `firecube release` | Name one state of the metadata, and detect later whether it changed. Keep the chunk bytes of the state in a copied artifact with `--output`, or as object versions on S3 with `--retain-versions`. See [Releases](../releases/index.md). |

Every command of the table except `firecube zarr metadata revisions` needs `-t/--target`.
`firecube adopt` and `firecube zarr index rebuild` also need `--product-name`.
`firecube adopt` records the label with it. `firecube zarr rechunk` takes `--product-name` as an option.

## Dry Runs And Confirmation

This section lists the commands that preview their work and the commands that ask before they change the store. For what Ctrl-C and a kill leave behind, see [Interrupt And Kill](../../concepts/maintenance-runs.md#interrupt-and-kill).

### Dry Runs

Thirteen maintenance commands take `--dry-run`:

- `snapshot take`, `snapshot restore` and `adopt`
- `zarr metadata set`, `zarr metadata apply` and `zarr metadata consolidate`
- `zarr upgrade`, `zarr rechunk` and `zarr multires`
- `zarr consolidate-time-coord`
- `archive create` and `archive restore`
- `release create`

A dry run writes nothing. It makes the refusals that the page of that command lists. `zarr index rebuild` takes `--dry-run` too. See [Rebuild The Resolved Index](../zarr/resolved-index/rebuild.md).

Ten commands run on one shared lifecycle:

- `release create`, `snapshot restore` and `adopt`
- `zarr metadata set`, `zarr metadata apply` and `zarr metadata consolidate`
- `zarr upgrade` and `zarr rechunk`
- `archive create` and `archive restore`

A dry run of such a command goes through the same admission as the real run. A held claim, an unfinished run or a damaged run refuses the dry run with exit 1. The message names the claim owner or the run. A command that has nothing to do reports it only after the admission.

The dry run of `zarr preallocate` ignores a held exclusive maintenance claim. It exits 0 while the real run exits 1. A clean preview of that command does not prove that the product is free.

### Confirmation

Six commands always ask for confirmation:

- `zarr metadata set` and `zarr metadata apply`
- `adopt` and `release create`
- `snapshot restore` and `zarr upgrade`

On a terminal, the command asks a question. Off a terminal, the command exits 2 until you add `--yes-i-really-mean-it`. `--dry-run` skips the question.

`archive create` and `archive restore` ask for confirmation only when overwrite is enabled. `--overwrite` enables it for both. For `archive create`, the key `overwrite` in the `[archive]` configuration also enables it. `--dry-run` does not skip the question for these two commands.

## Next Steps

- **[Exclusive Maintenance](../../concepts/maintenance-runs.md)** — learn how a maintenance run keeps other writers away
- **[Snapshot Metadata](../zarr/snapshots/index.md)** — capture, list, show and compare snapshots
- **[Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md)** — give a store that Firecube did not write a control plane
- **[Change Zarr Metadata](../zarr/change-metadata.md)** — change an attribute with a Zarr metadata revision
- **[Releases](../releases/index.md)** — name a state of the product, keep its bytes and detect drift since a release
- **[Change Metadata Of An Adopted Store](../zarr/change-metadata-of-an-adopted-store.md)** — tutorial: create an xarray store, adopt it, change its metadata and compare snapshots
- **[Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md)** — plugin authors: ship your own Zarr metadata revision
