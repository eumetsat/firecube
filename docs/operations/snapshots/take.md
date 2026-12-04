# Take A Snapshot

Operators use this task to capture the Zarr metadata documents of a product. After it, the product has a snapshot that `snapshot diff` and `snapshot restore` can use.

## Before You Begin

- Stop every writer of the product. A snapshot takes no claim, so a running writer can make it mix states. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Make sure that the store records a product label. If it records none, see [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `out/cube.zarr`. On S3, substitute your target URI.

## Step 1: Preview The Snapshot

Add `--dry-run` to see what the snapshot records. A dry run reads the documents and leaves the store unchanged.

=== "CLI"

    ```bash
    firecube snapshot take \
      --target "file://${PWD}/out/cube.zarr" \
      --dry-run
    ```

    ```text
    Dry run: nothing is written.
    Label:        quickstart_plugin (recorded)
    Documents:    8
    Parent:       -
    Manifest:     7b4bca350c922185ddbe59be340c00a7e152f20edcf7be693e6bd23645c93969
    Would write:  up to 7 blobs, one manifest, one record and refs/latest.json; an existing blob is kept
    ```

=== "Python"

    {{ python_example("ProductSnapshot.take", "preview") }}

The line `Documents` counts the metadata documents. The line `Parent` names the newest snapshot of the product. It reads `-` when the product has none.

## Step 2: Take The Snapshot

!!! warning "A writer outside Firecube mixes the states of a snapshot"
    Stop every writer of the product before this step.

Run the command without `--dry-run`. The command reads no chunk. It writes the documents and the record under `.firecube/metadata/`.

=== "CLI"

    ```bash
    firecube snapshot take --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    Snapshot:     c9cc59ea58570fe00337208df8e9b5e0a8ff7d681a8d2d09c7134bac1304fb0a
    Parent:       -
    Manifest:     7b4bca350c922185ddbe59be340c00a7e152f20edcf7be693e6bd23645c93969
    Taken:        2026-12-04T11:24:25+00:00
    Consistency:  observation
    Trigger:      cli
    Run:          -
    Inventory:    none
    ```

=== "Python"

    {{ python_example("ProductSnapshot.take", "take") }}

The command always makes an `observation`. A maintenance run makes a `coherent` snapshot. See [Metadata Snapshots](../../concepts/versioning/metadata-snapshots.md#the-consistency-of-a-snapshot).

To pin the source of a rechunk, add `--inventory`. See [Prepare A Source For A Rechunk](../zarr/rechunk/prepare-a-source.md).

## Step 3: Verify The Snapshot

List the snapshots of the product. The new snapshot is the last line.

=== "CLI"

    ```bash
    firecube snapshot list --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    c9cc59ea58570fe00337208df8e9b5e0a8ff7d681a8d2d09c7134bac1304fb0a  2026-12-04T11:24:25+00:00  observation  cli  run=-
    ```

=== "Python"

    {{ python_example("ProductRecords.list_snapshots", "list") }}

The line holds the identifier, the time, the consistency, the trigger and the run. A snapshot that no run took shows `run=-`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. The command wrote nothing. | Run `firecube adopt`. See [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md). |
| A snapshot holds old and new values together | A writer ran while the command read the documents. | Stop the writers. Take the snapshot again. |

## What's Next

- **Next task:** [List And Show Snapshots](list-and-show.md) reads the record and the documents of a snapshot.
- **Next task:** [Compare Two Snapshots](compare.md) shows which documents differ between two snapshots.
- **Task:** [Prepare A Source For A Rechunk](../zarr/rechunk/prepare-a-source.md) pins a source with a snapshot that holds an inventory.
- **Concept:** [Metadata Snapshots](../../concepts/versioning/metadata-snapshots.md) explains the content and the consistency of a snapshot.
- **Reference:** [`firecube snapshot take`](../../reference/cli.md) lists every option.
