# List And Show Snapshots

Operators use this task to find the snapshots of a product and to read one of them. After it, you know each identifier, its consistency and the documents that it holds.

## Before You Begin

- Make sure that the store records a product label. If it records none, see [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md).
- Take a snapshot. A product with none has nothing to list. See [Take A Snapshot](take.md).

Both commands read the snapshot records and leave the product unchanged.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `out/cube.zarr`. It holds the snapshot that a metadata change took before it wrote, and a snapshot taken after the change. See [Change Zarr Metadata](../zarr/change-metadata.md). On S3, substitute your target URI.

## Step 1: List The Snapshots

The command prints one line per snapshot, oldest first.

=== "CLI"

    ```bash
    firecube snapshot list --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    f9df8604e90bbbe91fd88d2917d4a72dc5d60f9401be838979b761444be36dd1  2026-12-04T11:24:30+00:00  coherent  zarr-metadata-revision-before  run=zarr-metadata-revision-1d4b352a-0238-4620-b7f4-56dc46a62feb
    96b87d59742d6731f78dda7ef6b8f94866b244441b04542459d0e84813f10e58  2026-12-04T11:24:31+00:00  observation  cli  run=-
    ```

=== "Python"

    {{ python_example("ProductRecords.list_snapshots", "list-after-a-change") }}

Each line holds the identifier, the time, the consistency, the trigger and the run. The identifier has 64 lowercase hexadecimal digits.

## Step 2: Show One Snapshot

Pass the full identifier from step 1, or `latest` for the newest snapshot.

=== "CLI"

    ```bash
    firecube snapshot show latest --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    Snapshot:     96b87d59742d6731f78dda7ef6b8f94866b244441b04542459d0e84813f10e58
    Parent:       f9df8604e90bbbe91fd88d2917d4a72dc5d60f9401be838979b761444be36dd1
    Manifest:     0842d4ba1e235db707c33fb533c3b6b03aba98914d11798c73936ed9e8a90088
    Taken:        2026-12-04T11:24:31+00:00
    Consistency:  observation
    Trigger:      cli
    Run:          -
    Inventory:    none
    Documents:    8
      default/firecube_timestamp_state/zarr.json  v3_array  735 B  sha256:8106893da742
      default/humidity_pct/zarr.json  v3_array  768 B  sha256:0dcbbc12d79c
      default/latitude/zarr.json  v3_array  698 B  sha256:2738762c6c97
      default/longitude/zarr.json  v3_array  699 B  sha256:3b5c017a0843
      default/temperature_c/zarr.json  v3_array  768 B  sha256:0dcbbc12d79c
      default/timestamp/zarr.json  v3_array  737 B  sha256:5d2013233c52
      default/zarr.json  v3_group  118 B  sha256:8183741169fe
      zarr.json  v3_group  446 B  sha256:d0b85b5aa391
    ```

=== "Python"

    {{ python_example("ProductRecords.read_snapshot", "show-latest") }}

The line `Parent` names the snapshot that was newest when Firecube took this one. The line `Inventory` shows `none` or the identifier of an inventory. Each document line shows the path, the kind, the size and the first characters of the digest.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `No metadata snapshots` | The product has no snapshot. `list` exits 0. | Run `snapshot take`. See [Take A Snapshot](take.md). |
| `no metadata snapshot exists under …` (exit 1) | `show latest` found no snapshot. | Run `snapshot take`. See [Take A Snapshot](take.md). |
| `is not a snapshot id: expected 64 lowercase hex digits` (exit 1) | The argument is a prefix or holds a capital letter. | Copy the full identifier from `snapshot list`, or pass `latest`. |
| `no metadata snapshot <id> under …` (exit 1) | The identifier names no snapshot of this product. | Run `snapshot list` and copy an identifier. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md). |

## What's Next

- **Next task:** [Compare Two Snapshots](compare.md) shows which documents differ between two snapshots.
- **Next task:** [Restore A Snapshot](restore.md) puts the documents of a snapshot back.
- **Concept:** [Metadata Snapshots](../../concepts/versioning/metadata-snapshots.md) explains what a snapshot holds.
- **Reference:** [`firecube snapshot show`](../../reference/cli.md) lists every option.
