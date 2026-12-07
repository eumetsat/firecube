# Rebuild The Resolved Index

Operators use this task to write the resolved-index record of a Zarr product from a plugin. After it, the store holds the record, the root attributes mirror its hash and Firecube records one `rebuild` run.

## Before You Begin

- Stop every writer of the product. See [Before You Run A Maintenance Command](../../maintenance/index.md).
- Know the plugin that wrote the data, with its original version and options.
- Know the product label. The command requires `--product-name` and exits 2 if the store records another label.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or in any directory built the same way. They rebuild `out/indexed.zarr`, a store that xarray wrote and `firecube adopt` adopted under the label `indexed`. On S3, substitute your target URI.

The name `my_plugin` stands for your own plugin that declares [`index_spec()`][firecube.plugin_sdk.DirectZarrIngestor.index_spec]. The outputs come from an example run.

!!! warning "The rebuild changes a Zarr format 2 store"
    Upgrade the store first. See [Run The Zarr v2 To v3 Upgrade](../upgrade/run.md).

## Step 1: Preview The Rebuild

Add `--dry-run` to see the outcome. The preview makes the same refusals as the rebuild. It writes no claim, record, attribute or run.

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

## Step 2: Rebuild The Record

Run the command without `--dry-run`. The command loads the plugin and calls [`index_spec()`][firecube.plugin_sdk.DirectZarrIngestor.index_spec]. It writes the record to `.firecube/index/current.json`, mirrors the hash on the root attributes and records one `rebuild` run. If the plugin needs an option to declare its index, add `--option <name>=<value>` for each option.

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

## Step 3: Verify The Record

Verify the record against the root attributes.

=== "CLI"

    ```bash
    firecube zarr index verify --target "file://${PWD}/out/indexed.zarr"
    ```

    ```text
    VERIFIED resolved index e005a8267701c3fe
    ```

=== "Python"

    {{ python_example("ProductZarrIndex.verify", "verify") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Index record unchanged: identity_hash=e005a8267701c3fe` (exit 0) | The store held a record and a mirror that match the plugin. The command recorded one `rebuild` run. | None. |
| `plugin declares incompatible resolved index:` (exit 1) | The record differs from the declaration. The output lists each differing field. | Use the plugin that wrote the data, with its original options. |
| `zarr root attrs have resolved-index identity hash but no control-plane record` (exit 1) | The root attribute holds a hash and the record is gone. | See [Recover A Missing Record With A Root Hash](recover-a-missing-record-with-a-root-hash.md). |
| `zarr root attrs have drifted from authoritative resolved-index record` (exit 1) | The root attribute differs from the record. | See [Recover From Attrs Drift](recover-from-attrs-drift.md). |
| `resolved-index record is not valid JSON` (exit 1) | The file `.firecube/index/current.json` is corrupt. | See [Recover A Corrupted Record](recover-a-corrupted-record.md). |
| `Refusing to rebuild: persisted legacy slot-index identity hash` (exit 2) | A legacy cube holds a hash that the plugin does not declare. | Use the plugin that wrote the cube. See [Migrate A Legacy Resolved Index](migrate-a-legacy-resolved-index.md). |
| `Product label '…' is refused` (exit 2) | `--product-name` differs from the recorded label. | Pass the recorded label. |
| `Plugin '…' does not opt into parallel ingestion (index_spec() returned None). Nothing to rebuild.` (exit 2) | The plugin declares no index. | Name the plugin that wrote the data. |
| `Plugin '…' failed to resolve index_spec` (exit 2) | The plugin raised an error, or its declaration does not resolve. | Review the plugin and its `--option` values. |
| `Unknown plugin '…'.` (exit 1) | No plugin has that name. | Run `firecube plugins list`. |
| `Product … is under exclusive maintenance by …` (exit 1) | Another process holds the maintenance claim. | Wait for it to finish. If no process runs, see [Clear A Blocking Claim](../../recover/clear-a-blocking-claim.md). |

## What's Next

- **Next task:** [Show The Resolved Index](show.md) prints the record that the rebuild wrote.
- **Task:** [Verify The Resolved Index](verify.md) compares the record with a plugin.
- **Task:** [Migrate A Legacy Resolved Index](migrate-a-legacy-resolved-index.md) converts a slot-index record from an old cube.
- **Concept:** [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md) explains which commands write the record.
- **Reference:** [`ProductZarrIndex.rebuild`][firecube.ProductZarrIndex.rebuild] lists the keywords and the exceptions.
