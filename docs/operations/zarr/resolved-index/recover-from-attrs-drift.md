# Recover From Attrs Drift

Operators use this task when `firecube zarr index verify` reports attrs drift. After it, the root attribute of the product matches the record again. The record stays as it is.

Attrs drift means that the root attribute `firecube_resolved_index_identity_hash` differs from the record in `.firecube/index/current.json`. The record is the authority.

## Before You Begin

- Stop every writer of the product. See [Before You Run A Maintenance Command](../../maintenance/index.md).
- Know the plugin that wrote the data, with its original version and options.
- Make sure that the store is Zarr format 3 and local. The steps edit the root `zarr.json`. A store in S3 needs the same edits made through your S3 client.
- Install `jq`.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or in any directory built the same way. They recover `out/indexed.zarr`, a product with a wrong root attribute.

The name `my_plugin` stands for your own plugin that declares [`index_spec()`][firecube.plugin_sdk.DirectZarrIngestor.index_spec]. The outputs come from an example run.

## Step 1: Read The Verdict

=== "CLI"

    ```bash
    firecube zarr index verify --target "file://${PWD}/out/indexed.zarr"
    ```

    ```text
    attrs drift — root attr diverges from on-disk record; `firecube zarr index rebuild --target file:///tmp/firecube-docs/out/indexed.zarr --plugin <plugin> --product-name indexed` refuses this state. Remove the root attr `firecube_resolved_index_identity_hash`, then run `firecube zarr index rebuild --target file:///tmp/firecube-docs/out/indexed.zarr --plugin <plugin> --product-name indexed`: it writes the attr again from the record.
    ```

    The command exits 1.

=== "Python"

    {{ python_example("ProductZarrIndex.verify", "verify-attrs-drift") }}

## Step 2: Save The Root Document

Copy the root document to a safe place. The command prints nothing.

```bash
cp out/indexed.zarr/zarr.json zarr.json.saved
```

## Step 3: Remove The Root Attribute

Remove the key `firecube_resolved_index_identity_hash` from the `attributes` object. The command prints nothing.

```bash
jq 'del(.attributes.firecube_resolved_index_identity_hash)' out/indexed.zarr/zarr.json > zarr.json.new
mv zarr.json.new out/indexed.zarr/zarr.json
```

## Step 4: Rebuild The Mirror

Run `rebuild` with the plugin that wrote the data. The command reads the record and writes the attribute again from it.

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

## Step 5: Verify The Product

Verify the record against the root attribute and the plugin.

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
| `zarr root attrs have drifted from authoritative resolved-index record: cp_hash=… attrs_hash=…` (exit 1) | The rebuild ran before step 3. The attribute still differs from the record. | Run step 3. Then run the rebuild again. |
| `plugin declares incompatible resolved index:` (exit 1) | The plugin declares another index than the record holds. The command wrote nothing. | Copy the saved document back with `cp zarr.json.saved out/indexed.zarr/zarr.json`. Find the plugin that wrote the data. |
| `index drift — plugin resolved-index identity hash … differs from on-disk record …` (exit 1) | The plugin of step 5 declares another index than the record. | Use the plugin that wrote the data, with its original options. |

## What's Next

- **Next task:** [Show The Resolved Index](show.md) prints the record.
- **Task:** [Recover A Corrupted Record](recover-a-corrupted-record.md) restores a record file that is not valid JSON.
- **Task:** [Recover A Missing Record With A Root Hash](recover-a-missing-record-with-a-root-hash.md) restores a record that is gone.
- **Concept:** [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md) explains why the record is the authority.
- **Reference:** [`IndexVerification`][firecube.IndexVerification] lists every verdict of the verification.
