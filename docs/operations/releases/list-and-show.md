# List And Show Releases

Operators use this task to find the releases of a product and to read one release record. After it, you know the current release and the artifact of each release.

## Before You Begin

- Make sure that the store records a product label. The cube of [Run Ingestion](../../getting-started/learn/run-an-ingest.md) does.

The commands read the release records and leave the product unchanged. The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The cube is `out/quickstart_plugin_out.zarr`. It holds the releases `1.0.0` and `1.1.0`. On S3, substitute your target URI.

## Step 1: List The Releases

The command prints one line for each release, oldest first. The `*` mark names the current release. A product with no release prints `No releases` and exits 0.

=== "CLI"

    ```bash
    firecube release list --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
      1.0.0  2026-12-04T11:26:53+00:00  kind=copied  snapshot=ed14fad6dde9795abc43d8007cfd0f7ecfcb12e9829bb0213b4660b215d8c132
    * 1.1.0  2026-12-04T11:26:53+00:00  kind=copied  snapshot=95dfb455d367bcf65e5a1f121fcca43064d578a9394291ee2e2356221fc7cfa9
    ```

=== "Python"

    {{ python_example("ProductRecords.list_releases", "list-two-releases") }}

## Step 2: Show One Release

Name the version to read its record. Without a version, the command shows the current release.

=== "CLI"

    ```bash
    firecube release show 1.0.0 --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Release:      1.0.0
    Created:      2026-12-04T11:26:53+00:00
    Kind:         copied
    Snapshot:     ed14fad6dde9795abc43d8007cfd0f7ecfcb12e9829bb0213b4660b215d8c132
    Inventory:    5030e04003635bc1852b3555822f3fbb5afd459b767743ee7e02f43f6fbb5c96
    Artifact:     file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
    Run:          release-56002815-d95b-4189-ad1a-6d5f26280627
    Note:         first release
    Metadata revisions: 0
    ```

=== "Python"

    {{ python_example("ProductRecords.read_release", "show-first-release") }}

The field `Artifact` names the zip file of a copied release. A pinned release shows `-`. The field `Metadata revisions` counts the Zarr metadata revisions that the product applied before the release.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `product … has no release '…'` (exit 1) | The version does not exist. | Run step 1. Name a version from its output. |
| `product … has no current release` (exit 1) | The product has no release, or no release is current. | Run step 1. Create a release, or name a version. |
| `records no product label` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md). |

The first two rows hold for `release show`, `release verify`, `release diff` and `release export`.

## What's Next

- **Next task:** [Verify A Release](verify-a-release.md) verifies the artifact of a release.
- **Next task:** [Compare Releases](compare.md) shows what differs between releases.
- **Task:** [Create A Copied Release](create-a-copied-release.md) writes a release.
- **Concept:** [Releases](../../concepts/versioning/releases.md) explains what a release names.
