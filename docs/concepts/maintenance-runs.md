# Exclusive Maintenance

Operators who run maintenance beside ingest jobs read this page to learn how a maintenance run excludes other writers.

## The Exclusive Maintenance Claim

A maintenance run takes the exclusive maintenance claim of the product. While another owner holds the claim, the writers below refuse to start. A stale claim blocks them too.

These commands take the claim:

- `adopt`
- `zarr metadata set`, `zarr metadata apply` and `zarr metadata consolidate`
- `snapshot restore`
- `release create`
- `archive restore`
- `zarr upgrade` and `zarr rechunk`

`archive create` and chunk deletion take a maintenance claim of their own.

These writers refuse while another owner holds the claim:

- ingest of every kind
- preallocate, with or without coordinate arrays
- archive restore
- index rebuild
- archive create and chunk deletion

### Example: A Dry Run And A Refusal

A dry run of a maintenance command goes through the same admission as the real run. The first command below is a dry run of `adopt` on a store that no run holds. It writes nothing:

```console
firecube adopt --target file:///data/products/v.zarr --product-name MY_PRODUCT --dry-run
echo $?
```

```text
would adopt the store as product MY_PRODUCT in one adopt run (Zarr format 3); nothing is written
product label MY_PRODUCT would be recorded
0
```

The next store holds an ingest that a `kill -9` stopped. The killed ingest left a claim and an attempt marker, and its run is `started`. The same dry run now refuses and exits 1. The message names the claim, the run and the two commands that clear them:

```console
firecube adopt --target file:///data/products/y.zarr --product-name e2e_zarr --dry-run
echo $?
```

```text
Error: Cannot run adopt for product e2e_zarr: active write claim(s) exist: e2e_zarr:zarr_append:default (owner=e2e_zarr-host-4110b5d2349347db9b3752d5805c46a8:default); run(s) hold an attempt marker: e2e_zarr-host-4110b5d2349347db9b3752d5805c46a8 (status=started).
If no process of e2e_zarr-host-4110b5d2349347db9b3752d5805c46a8:default is running, clear the claim e2e_zarr:zarr_append:default:
  firecube chunks claims clear --target file:///data/products/y.zarr --domain e2e_zarr:zarr_append:default --force
or abandon run e2e_zarr-host-4110b5d2349347db9b3752d5805c46a8 (status: started), which releases the claims it alone owns:
  firecube chunks runs abandon --target file:///data/products/y.zarr --run-id e2e_zarr-host-4110b5d2349347db9b3752d5805c46a8 --reason "<reason>" --yes-i-really-mean-it
1
```

In this example, a write claim of an ingest blocks the command. A held exclusive maintenance claim of another maintenance run blocks it in the same way. The refusal raises `ExclusiveMaintenanceRefusedError`.

## When The Check Runs

The check runs at three points:

- When a run starts.
- When archive create or chunk deletion takes its own maintenance claim.
- When a writer ensures the resolved index.

A writer that loses the race for the resolved-index claim checks the exclusive claim first. It reads and writes nothing before that check.

## The Record After A Refusal

Firecube tries to record a refused ingest or preallocate as a failed run. If it cannot write that record, it logs the error and the run stays `started`.

A refused archive restore, archive create, chunk deletion or index rebuild leaves no run. Maintenance admission records no run.

Each refusal raises an error:

- Ingest, preallocate and index rebuild raise `ProductUnderMaintenanceError`.
- Archive create and archive restore raise `ArchiveClaimError`.
- Chunk deletion raises `ManifestError`.
- A maintenance command that takes the claim raises `ExclusiveMaintenanceRefusedError`. It does so when another claim, a started run, a damaged run or an unreadable run blocks it.

The classes are in the [error reference](../reference/errors.md).

## Commands That Only Check

[`firecube zarr multires`](../operations/zarr/multires.md) and [`firecube zarr consolidate-time-coord`](../operations/zarr/consolidate-time-coord.md) check the claim once, when they start. Neither command takes a claim. `zarr consolidate-time-coord` records its run when it records a seal. `zarr multires` records no run. `zarr consolidate-time-coord --dry-run` skips the check.

## Interrupt And Kill

Ctrl-C and a kill leave different records. The commands of the [shared lifecycle](../operations/maintenance/index.md#dry-runs-and-confirmation) follow these rules. `snapshot take` is the exception. It records no run and takes no claim.

If you press Ctrl-C during the work, the command exits 130. Firecube records the run as `failed` and releases the claim. A new run is then admitted.

An interrupt during the final release behaves differently. By then the run has recorded its completion, and the run stays `complete`. The command still exits 130. Firecube tries the release 3 times. A claim that it cannot release stops renewing its heartbeat and goes stale.

A hard kill leaves the run `started` and the claim held. A hard kill during `archive create` leaves the claim held and no run record. See [Recover After A Killed Maintenance Run](../operations/chunk-manager/recover.md#recover-after-a-killed-maintenance-run).

!!! note "Limits"
    The claim does not stop these writers:

    - a process that already writes, including the process of an abandoned run
    - a command that a plugin adds under `firecube plugins`
    - any process outside Firecube

    Stop every writer of the product before you start a maintenance command. If you abandon a run while its process still writes, the claim does not exclude that process.

## Next Steps

- **Task:** [Maintenance Operations](../operations/maintenance/index.md) names the command group for your task and the rules for dry runs and confirmation.
- **Task:** [Recover Runs And Claims](../operations/chunk-manager/recover.md) clears a claim that a kill left behind.
- **Next concept:** [Runs, Claims And Staleness](runs-and-claims.md) explains when a claim counts as stale.
- **Next concept:** [Product Label](product-label.md) explains the label that the claim binds.
