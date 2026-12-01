# Maintenance Operations

Use maintenance operations to change the metadata of a finished Zarr product
and to keep a record of each state you hand over. They do not write a chunk.
Two options of `release create` read chunk objects: `--output` reads them to
copy them, and `--retain-versions` lists their versions.

Every maintenance command reads the product label back from the store. A store
that Firecube did not write records no label, and the command exits 2. Run
`firecube adopt` on such a store first. A real `zarr metadata set`,
`zarr metadata apply` and `release create` also need the control plane that
adoption writes.

## Prerequisites

- Install Firecube, then activate its virtual environment:

  ```bash
  source .venv/bin/activate
  ```

- Make sure that you can write to the product.
- Stop every writer of the product before you run `adopt`,
  `zarr metadata set`, `zarr metadata apply`, `zarr metadata consolidate`,
  `snapshot restore` or `release create`.

## Exclusive Maintenance Claim

A maintenance run takes the exclusive maintenance claim of the product. The claim keeps other Firecube writers away from the product. While another owner holds the claim, the writers below refuse to start. A stale claim also blocks them.

These commands take the claim: `adopt`, `zarr metadata set`, `zarr metadata apply`, `zarr metadata consolidate`, `snapshot restore`, `release create`, `zarr upgrade` and `zarr rechunk`. `archive create` and chunk deletion take their own maintenance claim.

These writers refuse while another owner holds the claim:

- ingest of every kind
- preallocate, with or without coordinate arrays
- archive restore
- index rebuild
- archive create and chunk deletion

The check runs at three points:

1. The check runs when a run starts.
2. It runs when archive create or chunk deletion takes its own maintenance claim.
3. It runs when a writer ensures the resolved index.

A writer that loses the race for the resolved-index claim checks the exclusive claim first. It reads and writes nothing before that check.

Firecube tries to record a refused ingest or preallocate as a failed run. If it cannot write that record, it logs the error and the run stays started. Maintenance admission records no run. A refused archive restore, archive create, chunk deletion or index rebuild therefore leaves no run. Ingest, preallocate and index rebuild raise `ProductUnderMaintenanceError`. Archive create and archive restore raise `ArchiveClaimError`. Chunk deletion raises `ManifestError`.

`firecube zarr multires` and `firecube zarr consolidate-time-coord` check the claim once, when they start. Neither command takes a claim. `zarr consolidate-time-coord` records its run when it records a seal. `zarr multires` records no run. `zarr consolidate-time-coord --dry-run` skips the check.

The claim does not stop these writers:

- a process that already writes, including the process of an abandoned run
- a command that a plugin adds under `firecube plugins`
- any process outside Firecube

If you mark a run abandoned while its process still writes, the claim does not exclude that run. If a crash leaves the claim in place, follow
[Recover Runs And Claims](../chunk-manager/recover.md).

## Command Groups

| Command group | Use it for |
|---|---|
| `firecube snapshot` | Capture the metadata documents of a product and compare two captures. |
| `firecube adopt` | Give a foreign store a control plane and a product label. |
| `firecube zarr metadata` | Change attributes in the metadata documents with a recorded Zarr metadata revision, and list the ones a product records. |
| `firecube release` | Name one state of the metadata, and detect later whether it changed. Keep the chunk bytes of the state in a copied artifact with `--output`, or as object versions on S3 with `--retain-versions`. |

Every command except `firecube zarr metadata revisions` needs `-t/--target`.
Only `firecube adopt` also needs `--product-name`, because it records the
label.

## Preview And Ask For Confirmation

Thirteen maintenance commands take `--dry-run`:

- `snapshot take`, `snapshot restore`, `adopt`
- `zarr metadata set`, `zarr metadata apply`, `zarr metadata consolidate`
- `zarr upgrade`, `zarr rechunk`, `zarr multires`
- `zarr consolidate-time-coord`
- `archive create`, `archive restore`
- `release create`

A dry run writes nothing. It makes the refusals that the page of that command lists. `zarr index rebuild` takes
`--dry-run` too. See
[Inspect And Manage The Resolved Index](../firecube-index.md).

Ten commands run on one shared lifecycle:

- `release create`, `snapshot restore`, `adopt`
- `zarr metadata set`, `zarr metadata apply`, `zarr metadata consolidate`
- `zarr upgrade`, `zarr rechunk`
- `archive create`, `archive restore`

A dry run of such a command goes through the same admission as the real run. A held claim, an unfinished run or
a damaged run refuses the dry run with exit 1. The message names the claim owner
or the run. A command that has nothing to do reports it only after the
admission.

The dry run of `zarr preallocate` does not check for a held exclusive
maintenance claim. It exits 0 while the real run exits 1. A clean preview of
that command is no proof that the product is free.

If you press Ctrl-C during a real run of such a command, the command exits 130.
Firecube records the run as failed and releases the claim. Run the command again.
A hard kill leaves the run started and the claim held. A hard kill during
`archive create` leaves the claim held and no run record. Follow
[Recover Runs And Claims](../chunk-manager/recover.md). For `archive create`,
clear the claim with `chunks claims clear`.

Six commands always ask for confirmation: `zarr metadata set`, `zarr metadata apply`,
`adopt`, `release create`, `snapshot restore` and `zarr upgrade`. On a terminal, the command asks a question. Off a terminal,
the command exits 2 until you add `--yes-i-really-mean-it`. `--dry-run` skips
the question.

`archive create` and `archive restore` ask for confirmation only when overwrite is
enabled. `--overwrite` enables it for both. For `archive create`, the key
`overwrite` in the `[archive]` configuration also enables it. `--dry-run` does not
skip the question for these two commands.

## Next Steps

- **[Snapshot Metadata](snapshot.md)** — capture, list, show and compare snapshots
- **[Adopt A Foreign Store](adopt-a-foreign-store.md)** — give a store that Firecube did not write a control plane
- **[Change Zarr Metadata](zarr-metadata.md)** — change an attribute with a Zarr metadata revision
- **[Create A Release](create-a-release.md)** — name a state of the metadata
- **[Verify A Release](verify-a-release.md)** — detect drift since a release
- **[Change Metadata Of An Adopted Store](change-metadata-of-an-adopted-store.md)** — tutorial: take an adopted xarray store through a change and a release
- **[Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md)** — plugin authors: ship your own Zarr metadata revision
