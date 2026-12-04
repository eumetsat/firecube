# Compare Releases

Operators use this task to see what differs between a release and the live cube, or between two releases. After it, you know which metadata documents, arrays and data objects changed.

## Before You Begin

- Make sure that each release that you name exists. See [List And Show Releases](list-and-show.md).

The command reads only. It takes no claim and hashes no data. The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The cube is `out/quickstart_plugin_out.zarr`. The release `1.0.0` predates the attribute `title` of the cube. The release `1.1.0` holds the attribute. On S3, substitute your target URI.

## Step 1: Compare A Release With The Live Cube

Name one version. The later side is the live cube. The command exits 0 whether or not the sides differ.

=== "CLI"

    ```bash
    firecube release diff 1.0.0 --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Release:  1.0.0
    Compared: the live cube
    Metadata:
    Before:  d49f8bf8a2644124885f720dce1b009142334a34211eaed9c4542b19f536771a
    After:   live
    ~ zarr.json
    Nodes:
      Node: (root)
        attribute added: firecube_last_modifier = {"at": "2026-12-04T11:27:00.864177+00:00", "distribution": "firecube", "operation": "zarr_metadata_revision", "run_id...
        attribute added: title = "Daily temperature"
    Metadata revisions:
      + firecube:ad-hoc-d8dde9d5-7ebd-49de-819f-275a927e7450  firecube ad-hoc  run=zarr-metadata-revision-f697f956-eede-468c-978b-b13f2a1be436
    Data extent:
      no array changed shape
    Data objects:
      not compared: the live cube has no inventory
    ```

=== "Python"

    {{ python_example("ProductRelease.diff", "diff-live-cube") }}

The output has four sections: the metadata documents, the metadata revisions, the data extent and the data objects. Firecube compares the data objects only when both sides carry an inventory of the same kind. The live cube has none.

## Step 2: Compare Two Releases

Name a second version. The later side is that release. The output begins with these lines.

=== "CLI"

    ```bash
    firecube release diff 1.0.0 1.1.0 --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Release:  1.0.0
    Compared: release 1.1.0
    Metadata:
    Before:  d49f8bf8a2644124885f720dce1b009142334a34211eaed9c4542b19f536771a
    After:   bc6d650aebb0c5ab7316423424fbbe8bf1f1ef6e56ff88949dd2ba928eeab171
    ~ zarr.json
    Nodes:
      Node: (root)
        attribute added: firecube_last_modifier = {"at": "2026-12-04T11:27:00.864177+00:00", "distribution": "firecube", "operation": "zarr_metadata_revision", "run_id...
        attribute added: title = "Daily temperature"
    Metadata revisions:
      + firecube:ad-hoc-d8dde9d5-7ebd-49de-819f-275a927e7450  firecube ad-hoc  run=zarr-metadata-revision-f697f956-eede-468c-978b-b13f2a1be436
    Data extent:
      no array changed shape
    Data objects:
      + .firecube/ledger/00000000/00000000000000000002.json
      + .firecube/ledger/00000000/00000000000000000003.json
      + .firecube/metadata/blobs/sha256/81/8149f32f2806833c173de5547e63b51896d8a433f7276e59fc1846afd52cea8a
      + .firecube/metadata/manifests/b578ce6e9a66110d667b0851663161d422611e8df4571c4e25a265aa123b31c2.json
      + .firecube/metadata/records/a63f696dfa69ca0b3d7d199aa4d5b7ca1ac1123ab03c42a475d6e4931686c903.json
      + .firecube/metadata/records/bc6d650aebb0c5ab7316423424fbbe8bf1f1ef6e56ff88949dd2ba928eeab171.json
      + .firecube/releases/1.0.0.json
    ```

=== "Python"

    {{ python_example("ProductRelease.diff", "diff-two-releases") }}

The list of data objects includes the keys under `.firecube/`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `product … has no release '…'` (exit 1) | A named release does not exist. | See [List And Show Releases](list-and-show.md). |
| `Data objects:` shows `not compared: the live cube has no inventory` | The later side is the live cube. | Compare two releases. |
| `Data objects:` shows `not compared: the two inventories record different kinds of object identity` | One release is copied and the other is pinned. | Compare two releases of one kind. |

## What's Next

- **Next task:** [Verify A Release](verify-a-release.md) verifies a release against its inventory.
- **Task:** [Compare Two Snapshots](../snapshots/compare.md) compares two snapshots of the metadata.
- **Concept:** [Releases](../../concepts/versioning/releases.md) explains what a release names.
