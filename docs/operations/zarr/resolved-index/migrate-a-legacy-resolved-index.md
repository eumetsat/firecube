# Migrate A Legacy Resolved Index

Operators use this task to migrate a cube that holds only the legacy slot-index record. After it, the cube holds a resolved-index record, and every command that reads the record works.

Firecube v0.1.4.post1 and earlier wrote the legacy record to `.firecube/slot_index/current.json`.

## Before You Begin

- Stop every writer of the cube. See [Before You Run A Maintenance Command](../../maintenance/index.md).
- Know the plugin that wrote the cube. The plugin must declare its index with [`index_spec()`][firecube.plugin_sdk.DirectZarrIngestor.index_spec].
- Know the product label.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or in any directory built the same way. They migrate `out/indexed.zarr`, a cube that holds the legacy record. On S3, substitute your target URI.

The name `my_plugin` stands for your own plugin that declares [`index_spec()`][firecube.plugin_sdk.DirectZarrIngestor.index_spec]. The outputs come from an example run.

## Step 1: Detect The Legacy Record

Pass `--plugin` to the verification. The command exits 1 and names the legacy file. Without `--plugin`, the printed rebuild command names the product label as the plugin.

=== "CLI"

    ```bash
    firecube zarr index verify \
      --target "file://${PWD}/out/indexed.zarr" \
      --plugin my_plugin
    ```

    ```text
    Legacy index record detected at file:///tmp/firecube-docs/out/indexed.zarr/.firecube/slot_index/current.json. Run `firecube zarr index rebuild --target file:///tmp/firecube-docs/out/indexed.zarr --plugin my_plugin --product-name indexed` to migrate.
    ```

=== "Python"

    {{ python_example("ProductZarrIndex.verify", "verify-legacy-record") }}

## Step 2: Write The Current Record

Run the rebuild that the message names. The command writes `.firecube/index/current.json`, mirrors the hash on the root attributes and records one `rebuild` run.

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

## Step 3: Verify The Migration

Verify the record against the plugin. The hash that the plugin declares must equal the hash of the record.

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
| `Refusing to rebuild: persisted legacy slot-index identity hash (…) differs from plugin's declared hash (…)` (exit 2) | The plugin declares another index than the plugin that wrote the cube. | Use the plugin that wrote the cube, with its original options. |
| `zarr root attrs have resolved-index identity hash but no control-plane record` (exit 1) | The root attributes hold a resolved-index hash and the record is gone. | See [Recover A Missing Record With A Root Hash](recover-a-missing-record-with-a-root-hash.md). |
| `Product label '…' is refused` (exit 2) | `--product-name` differs from the recorded label. | Pass the recorded label. |

## What's Next

- **Next task:** [Show The Resolved Index](show.md) prints the migrated record.
- **Task:** [Rebuild The Resolved Index](rebuild.md) writes a record for a store that holds none.
- **Concept:** [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md) explains the record and its comparison with the plugin.
- **Reference:** [`ProductZarrIndex.verify`][firecube.ProductZarrIndex.verify] lists the verdicts of [`IndexVerification`][firecube.IndexVerification].
