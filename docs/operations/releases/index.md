# Releases

This page is for operators who name one state of a finished product, keep its bytes and later verify that the state still holds.

[Releases](../../concepts/versioning/releases.md) explains what a release names. [Snapshots, Releases And Archives](../../concepts/versioning/index.md) explains how a release differs from a snapshot and an archive.

Give exactly one of `--output` and `--retain-versions` to `firecube release create`. The option `--output` makes a copied release. The option `--retain-versions` makes a pinned release.

[Releases](../../concepts/versioning/releases.md) explains the files that a release writes and the artifact of a copied release. [Pinned Releases](../../concepts/versioning/pinned-releases.md) explains the pinned kind and its status.

## Actions

The table lists the actions in the order that a reader meets them.

| Action | Command | Page |
|---|---|---|
| Create a release | `firecube release create` | [Create A Release](create.md) |
| List and show releases | `firecube release list`, `firecube release show` | [List And Show Releases](list-and-show.md) |
| Verify a release | `firecube release verify` | [Verify A Release](verify.md) |
| Compare releases | `firecube release diff` | [Compare Releases](compare.md) |
| Export a pinned release | `firecube release export` | [Export A Pinned Release](export.md) |
| Read a pinned release from Python | `product.release.open_store(version)` | [Read A Pinned Release From Python](read-a-pinned-release.md) |
| Read a copied release or a backup with xarray | `firecube archive info`, `firecube archive restore` | [Read A Release With Xarray](../archive/read-a-release-with-xarray.md) |

Only `release create` changes the store of the cube. `release export` writes a new artifact and nothing else. The other `firecube release` subcommands read only and take no claim.

## Recover After A Kill

If a kill stops `release create`, sweep the claim and the run first. Follow [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run). Then follow [Inspect The Release After A Kill](create.md#inspect-the-release-after-a-kill).

## Next Steps

- **Next task:** [Create A Release](create.md) builds a release and states its limits.
- **Task:** [Maintenance Operations](../maintenance/index.md) states the claim, dry-run and confirmation rules that `release create` follows.
- **Task:** [Snapshot Metadata](../snapshots/take.md) pins the metadata, with or without an inventory.
- **Task:** [Archive Operations](../archive/index.md) writes a portable `.zip` file of a product.
