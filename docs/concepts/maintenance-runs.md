# Exclusive Maintenance

Operators who run maintenance beside ingest jobs learn here how a maintenance run excludes other writers. After this page, you can say which writers a maintenance run refuses.

A maintenance command changes a finished product, for example an upgrade or a release. It takes the exclusive maintenance claim of the product first. While another owner holds the claim, the writers below refuse to start.

<figure markdown="span">
  ![Time line of one product. A maintenance run holds the exclusive claim for a span of time. An ingest, a preallocate, an index rebuild and an archive restore that start inside the span are refused. An ingest that starts after the release is admitted.](../assets/images/firecube-maintenance-timeline-light.svg#only-light){ width="860" }
  ![Time line of one product. A maintenance run holds the exclusive claim for a span of time. An ingest, a preallocate, an index rebuild and an archive restore that start inside the span are refused. An ingest that starts after the release is admitted.](../assets/images/firecube-maintenance-timeline-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Inside the span of the claim, writers are refused. After the release, they are admitted again.</figcaption>
</figure>

## The Exclusive Maintenance Claim

The claim is the record `<product>:maintenance:exclusive` in `.firecube/claims/`. A stale claim blocks writers too. See [Staleness](staleness.md).

These commands take the claim:

- `adopt`
- `zarr metadata set`, `zarr metadata apply` and `zarr metadata consolidate`
- `snapshot restore`, `release create`, `archive restore`, `zarr upgrade` and `zarr rechunk`

`archive create` and chunk deletion take a maintenance claim of their own.

These writers refuse while another owner holds the claim:

- ingest of every kind
- preallocate and index rebuild
- archive restore, archive create and chunk deletion

The example starts an ingest while an `adopt` run of the same store holds the claim. The refusal is the last line of the output:

```console
firecube ingest quickstart_plugin --input-data "file://${PWD}/sample_data" --target "file://${PWD}/out/foreign.zarr" --write-mode direct
```

```text
Error: Product quickstart_plugin is under exclusive maintenance by adopt-783d3315-e88b-4ed6-9b97-b3aea2a4bfc7 (claim quickstart_plugin:maintenance:exclusive), so quickstart_plugin-host-d2c5aaa008b1444681129bcfb9808cc5 is refused. Retry when that maintenance has finished.
```

A dry run of a maintenance command goes through the same admission as the real run and writes nothing.

## When The Check Runs

The check runs at three points:

- When a run starts.
- When archive create or chunk deletion takes its own maintenance claim.
- When a writer ensures the resolved index.

A refusal leaves the store as it was. A refused ingest or preallocate tries to record a failed run. A refused archive, deletion or index rebuild leaves no run.

## Interrupt And Kill

Ctrl-C and a kill leave different records. If you press Ctrl-C during the work, the command exits 130. Firecube records the run as `failed` and releases the claim. A kill leaves the run `started` and the claim held.

!!! note "Limits"
    The claim does not stop these writers:

    - a process that already writes, including the process of an abandoned run
    - a command that a plugin adds under `firecube plugins`
    - any process outside Firecube

    Stop every writer of the product before you start a maintenance command.

## What's Next

- **Task:** [Before You Run A Maintenance Command](../operations/maintenance/index.md) names the rules for dry runs and confirmation.
- **Task:** [Recover After A Killed Maintenance Command](../operations/recover/recover-after-a-killed-maintenance-command.md) clears a claim that a kill left.
- **Next concept:** [Staleness](staleness.md) explains when a claim counts as stale.
- **Next concept:** [Product Label](product-label.md) explains the label that the claim binds.
- **Reference:** [Errors](../reference/errors.md) lists the error classes that a refusal raises.
