# Verify The Resolved Index

Operators use this task to verify that the resolved-index record of a Zarr product is sound. After it, they can read each verdict of `firecube zarr index verify` and compare the record with a plugin.

## Before You Begin

- Make sure that the store records a product label. See [Adopt A Foreign Store](../adopt-a-foreign-store.md).
- Know the plugin that owns the product, to compare the record with its declaration in step 2.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or in any directory built the same way. They verify `out/indexed.zarr`, a product that `firecube zarr preallocate` created. On S3, substitute your target URI.

The name `my_plugin` stands for your own plugin that declares [`index_spec()`][firecube.plugin_sdk.DirectZarrIngestor.index_spec]. The outputs come from an example run.

## Step 1: Verify The Record

The command verifies that the record can be read, is not in the legacy format and matches the root attributes of the product. It leaves the store unchanged and takes no claim.

=== "CLI"

    ```bash
    firecube zarr index verify --target "file://${PWD}/out/indexed.zarr"
    ```

    ```text
    VERIFIED resolved index e005a8267701c3fe
    ```

=== "Python"

    {{ python_example("ProductZarrIndex.verify", "verify") }}

## Step 2: Compare The Record With A Plugin

Pass `--plugin` to name the plugin that owns the product. The command compares the hash that the plugin declares with the hash of the record. If the plugin needs an option to declare its index, add `--option <name>=<value>`. The option `--option` needs `--plugin`.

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

Each row names a verdict of the command.

| Symptom | Meaning | Recovery |
|---|---|---|
| `No index record found` (exit 1) | The store holds no record and no root attribute hash. | See [Rebuild The Resolved Index](rebuild.md). |
| `resolved-index record is not valid JSON` (exit 1) | The file `.firecube/index/current.json` is corrupt. | See [Recover A Corrupted Record](recover-a-corrupted-record.md). |
| `Legacy index record detected at …` (exit 1) | Only the legacy slot-index record exists. | See [Migrate A Legacy Resolved Index](migrate-a-legacy-resolved-index.md). |
| `attrs drift — root attr has resolved-index identity hash but no on-disk record` (exit 1) | The root attribute holds a hash and the record is gone. | See [Recover A Missing Record With A Root Hash](recover-a-missing-record-with-a-root-hash.md). |
| `attrs drift — root attr diverges from on-disk record` (exit 1) | The root attribute differs from the record. | See [Recover From Attrs Drift](recover-from-attrs-drift.md). |
| `index drift — plugin resolved-index identity hash fdcce8bb differs from on-disk record e005a826` (exit 1) | The plugin declares another index than the record holds. | Use the plugin that wrote the product, with its original options. |
| `root attr will be re-mirrored on next `ensure` …` (exit 0) | The record is sound and the root attributes hold no hash. | Run `firecube zarr index rebuild` to write the mirror. See [Rebuild The Resolved Index](rebuild.md). |
| `Plugin '…' does not opt into parallel ingestion (index_spec() returned None). Nothing to verify.` (exit 2) | The plugin declares no index. | Name the plugin that wrote the product. |
| `Unknown plugin '…'.` (exit 1) | No plugin has that name. | Run `firecube plugins list`. |
| `--option requires --plugin` (exit 2) | The command received `--option` without `--plugin`. | Add `--plugin`. |
| `records no product label` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../adopt-a-foreign-store.md). |

## What's Next

- **Next task:** [Rebuild The Resolved Index](rebuild.md) writes a record that the store lacks.
- **Task:** [Show The Resolved Index](show.md) prints the record.
- **Concept:** [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md) explains why a run refuses a changed declaration.
- **Reference:** [`ProductZarrIndex.verify`][firecube.ProductZarrIndex.verify] lists the verdicts of [`IndexVerification`][firecube.IndexVerification].
