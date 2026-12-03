# List And Show Releases

Operators use `firecube release list` and `firecube release show` to find the releases of a product and to read one record.

## Prerequisites

- Make sure that the store records a product label. If it records none, the
  command exits 2. See the row `records no product label` of
  [Failure Recovery](create.md#failure-recovery).

Both commands read only. They take no claim and write nothing.

## List The Releases

```bash
firecube release list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

The command prints one line per release, oldest first. A `*` marks the current
release:

```text
* 2.0.0  2026-11-11T16:23:36+00:00  kind=copied  snapshot=6071b204800edd1a…
```

A product with no release prints `No releases` and exits 0.

With `-f json`, the keys are `current` and `releases`. The value of `current` is
the current version, or `null`. Each entry of `releases` holds `version`,
`created_at`, `created_at_iso`, `kind`, `snapshot`, `inventory`, `artifact`,
`metadata_revisions`, `note` and `created_by_run`. For a product with no
release, `current` is `null` and `releases` is empty.

## Show One Release

Show one release with its note and its metadata revisions:

```bash
firecube release show 2.0.0 \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output:

```text
Release:      2.0.0
Created:      2026-11-11T16:23:36+00:00
Kind:         copied
Snapshot:     6071b204800edd1a…
Inventory:    32ffcef45cf65a7c…
Artifact:     file:///data/releases/MY_PRODUCT-2.0.0.zip
Run:          release-b07646db-…
Note:         units fixed
Metadata revisions: 0
```

Without a version, the command shows the current release. It exits 1 when the
release does not exist. With `-f json`, the command prints the fields of one
entry of the list above.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `product … has no release '…'` (exit 1) | The version does not exist. | Run `firecube release list`. Name a version from its output. |
| `product … has no current release` (exit 1) | The product has no release, or no release is current. | Run `firecube release list`. Create a release, or name a version. |

The rows hold for `release show`, `release verify`, `release diff` and
`release export`.

## Next Steps

- **Next task:** [Create A Release](create.md) builds a release.
- **Next task:** [Verify A Release](verify.md) verifies a release against its inventory.
- **Next task:** [Compare Releases](compare.md) shows what differs between releases.
- **Task:** [Releases](index.md) lists the actions.
