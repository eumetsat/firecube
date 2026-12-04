# Rebuild A Record Without A Backup

Operators use this task when a Zarr product lost its resolved-index record and no backup of the record exists. After it, the product holds a new record whose hash equals the hash that the root attribute saved.

The task needs the root document `zarr.json`, which still holds the saved hash. If the root document holds no hash, run `firecube zarr index rebuild` only when you are sure of the plugin, its version and its options.

## Before You Begin

- Stop every writer of the product. See [Before You Run A Maintenance Command](../../maintenance/index.md).
- Know the plugin that wrote the data, with its original version and options.
- Make sure that the store is Zarr format 3 and local. The steps edit the root `zarr.json`. A store in S3 needs the same edits made through your S3 client.
- Install `jq`.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or in any directory built the same way. They recover `out/indexed.zarr`, a product whose record is gone.

The name `my_plugin` stands for your own plugin that declares [`index_spec()`][firecube.plugin_sdk.DirectZarrIngestor.index_spec]. The outputs come from an example run.

!!! warning "A wrong plugin replaces the identity"
    Compare the hash of the plugin with the saved hash in step 5 before step 6.

## Step 1: Save The Root Document

Copy the root document to a safe place. The command prints nothing.

```bash
cp out/indexed.zarr/zarr.json zarr.json.saved
```

## Step 2: Read The Saved Hash

```bash
jq -r .attributes.firecube_resolved_index_identity_hash zarr.json.saved
```

```text
e005a8267701c3fe617b7b3107cd2e6d195bbb0c5f549e22ce656e472742bf2f
```

## Step 3: Remove The Record And The Root Attributes

Remove the record file, if it exists. Remove the keys `firecube_resolved_index_identity_hash` and `firecube_resolved_index` from the `attributes` object. The commands print nothing.

```bash
rm -f out/indexed.zarr/.firecube/index/current.json
jq 'del(.attributes.firecube_resolved_index_identity_hash, .attributes.firecube_resolved_index)' out/indexed.zarr/zarr.json > zarr.json.new
mv zarr.json.new out/indexed.zarr/zarr.json
```

## Step 4: Preview The Rebuild

Run the rebuild with `--dry-run`, the original plugin and the original options. The command leaves the store unchanged.

=== "CLI"

    ```bash
    firecube zarr index rebuild \
      --target "file://${PWD}/out/indexed.zarr" \
      --plugin my_plugin \
      --product-name indexed \
      --dry-run
    ```

    ```text
    Dry run: would write the index record and mirror it on the root attributes (identity_hash=e005a8267701c3fe) and record one rebuild run; nothing is written
    ```

=== "Python"

    {{ python_example("ProductZarrIndex.rebuild", "preview") }}

## Step 5: Compare The Hashes

Print the first 16 characters of the saved hash. They must equal the `identity_hash=` value of step 4.

```bash
jq -r .attributes.firecube_resolved_index_identity_hash zarr.json.saved | cut -c1-16
```

```text
e005a8267701c3fe
```

## Step 6: Rebuild The Record

Run the command of step 4 without `--dry-run`.

=== "CLI"

    ```bash
    firecube zarr index rebuild \
      --target "file://${PWD}/out/indexed.zarr" \
      --plugin my_plugin \
      --product-name indexed
    ```

    ```text
    Rebuilt index record: identity_hash=e005a8267701c3fe
    ```

=== "Python"

    {{ python_example("ProductZarrIndex.rebuild", "rebuild") }}

## Step 7: Verify The Product

=== "CLI"

    ```bash
    firecube zarr index verify \
      --target "file://${PWD}/out/indexed.zarr" \
      --plugin my_plugin
    ```

    ```text
    VERIFIED resolved index e005a8267701c3fe
    ```

=== "Python"

    {{ python_example("ProductZarrIndex.verify", "verify-plugin") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The `identity_hash=` value of step 4 differs from the value of step 5. For example `identity_hash=fdcce8bb2ca4e636`. | The plugin does not declare the index that wrote the data. | Do not run step 6. Copy the saved document back with `cp zarr.json.saved out/indexed.zarr/zarr.json`. Find the plugin version and the options that give the saved hash. |
| Step 2 prints `null`. | The root document holds no hash. Nothing proves the declaration. | Run step 3 to step 7 only if you are sure of the plugin, its version and its options. |
| `Product … is under exclusive maintenance by …` (exit 1) | Another process holds the maintenance claim. | Wait for it to finish. If no process runs, see [Clear A Blocking Claim](../../recover/clear-a-blocking-claim.md). |

## What's Next

- **Next task:** [Show The Resolved Index](show.md) prints the new record.
- **Task:** [Recover A Missing Record With A Root Hash](recover-a-missing-record-with-a-root-hash.md) restores the record from a backup.
- **Concept:** [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md) explains why a rebuild trusts the plugin.
- **Reference:** [`ProductZarrIndex.rebuild`][firecube.ProductZarrIndex.rebuild] lists the keywords and the exceptions.
