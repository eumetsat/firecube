# Compare Two Snapshots

Operators use this task to see which metadata documents and node attributes differ between two snapshots of a product. After it, you know what a change wrote or what a restore would put back.

## Before You Begin

- Make sure that the store records a product label. If it records none, see [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md).
- Take two snapshots. A metadata change takes a snapshot before it writes and none after. Take one after the change. See [Change Zarr Metadata](../zarr/change-metadata.md).

The command reads only. It takes no claim and leaves the store unchanged.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `out/cube.zarr`. It holds the snapshot from before the change and the snapshot from after it. On S3, substitute your target URI.

## Step 1: Find The Identifiers

List the snapshots. Copy the identifier of the earlier snapshot.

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

## Step 2: Compare The Snapshots

Pass the two identifiers. Each argument is a full identifier or `latest`. Replace `<before-id>` with the identifier from step 1.

=== "CLI"

    ```bash
    firecube snapshot diff <before-id> latest \
      --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    Before:  f9df8604e90bbbe91fd88d2917d4a72dc5d60f9401be838979b761444be36dd1
    After:   96b87d59742d6731f78dda7ef6b8f94866b244441b04542459d0e84813f10e58
    ~ zarr.json
    Nodes:
      Node: (root)
        attribute added: firecube_last_modifier = {"at": "2026-12-04T11:24:30.849890+00:00", "distribution": "firecube", "operation": "zarr_metadata_revision", "run_id...
        attribute added: title = "Daily temperature"
    ```

=== "Python"

    {{ python_example("ProductSnapshot.diff", "diff-after-a-change") }}

The first block lists the changed documents. `+` marks an added document, `-` a removed document and `~` a changed document.

The block `Nodes:` lists the changes inside each node document. The command shortens a long value.

If the snapshots are equal, the command prints `No differences`. The command exits 0 whether or not the snapshots differ.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `is not a snapshot id: expected 64 lowercase hex digits` (exit 1) | The argument is a prefix or holds a capital letter. | Copy the full identifier from `snapshot list`, or pass `latest`. |
| `no metadata snapshot <id> under …` (exit 1) | The identifier names no snapshot of this product. | Run `snapshot list` and copy an identifier. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md). |

## What's Next

- **Next task:** [Restore A Snapshot](restore.md) puts the documents of a snapshot back.
- **Task:** [List And Show Snapshots](list-and-show.md) reads the documents of one snapshot.
- **Concept:** [Metadata Snapshots](../../concepts/versioning/metadata-snapshots.md) explains what a snapshot holds.
- **Reference:** [`firecube snapshot diff`](../../reference/cli.md) lists every option.
