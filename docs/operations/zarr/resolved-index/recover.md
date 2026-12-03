# Recover The Resolved Index

This page is for operators whose `zarr index verify` or `zarr index rebuild` reported attrs drift or a corrupt record. After it, you can recover the record of a Zarr format 3 product without losing its identity.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Stop every writer of the product. See [Maintenance Operations](../../maintenance/index.md#prerequisites).
- Know the plugin that wrote the data, with its original version and options.
- Make sure that the store is Zarr format 3. The steps edit the root `zarr.json`.

## Choose The Recovery

| Symptom | State of the store | Recovery |
|---|---|---|
| `attrs drift — root attr diverges from on-disk record` | The record exists. The root attribute differs from it. | [Recover From Attrs Drift](#recover-from-attrs-drift) |
| `attrs drift — root attr has resolved-index identity hash but no on-disk record` | The root attribute holds a hash. The record is gone. | [Recover A Missing Record With A Root Hash](#recover-a-missing-record-with-a-root-hash) |
| `resolved-index record is not valid JSON` | The record file exists and is corrupt. | [Recover A Corrupted Record](#recover-a-corrupted-record) |
| `No index record found` | Neither the record nor the root attribute exists. | [Rebuild The Resolved Index](rebuild.md) |

The message of `verify` for the second row tells you to remove the root attributes and run `rebuild`. Do not follow that advice alone. `rebuild` then writes the declaration of the plugin without a comparison. Follow the procedure in [Rebuild Without A Backup](#rebuild-without-a-backup).

## Recover From Attrs Drift

`verify` reports attrs drift when the root attribute differs from the record. `rebuild` refuses this state. Here the record is the authority, and `rebuild` compares the plugin with it.

1. Remove the key `firecube_resolved_index_identity_hash` from the `attributes` object of the root `zarr.json`.
2. Run `rebuild` with the plugin that wrote the data:

   ```bash
   firecube zarr index rebuild \
     --target file:///data/products/my_product.zarr \
     --plugin my_plugin \
     --product-name my_product
   ```

   If the declared hash differs from the record, the command exits 1 and writes nothing. Stop and find the plugin that wrote the data.

3. Verify the result:

   ```bash
   firecube zarr index verify \
     --target file:///data/products/my_product.zarr
   ```

   Expected output resembles `VERIFIED resolved index e005a8267701c3fe`.

## Recover A Missing Record With A Root Hash

`rebuild` refuses this state and exits 1. The message reads `zarr root attrs have resolved-index identity hash but no control-plane record`.

If a backup of the record exists, restore it to `.firecube/index/current.json`. Then run `firecube zarr index verify`. If no backup exists, follow [Rebuild Without A Backup](#rebuild-without-a-backup).

## Recover A Corrupted Record

If the file `.firecube/index/current.json` exists and is not valid JSON, `show`, `verify` and `rebuild` exit 1. If a backup of the record exists, restore it. Then run `firecube zarr index verify`. If no backup exists, follow [Rebuild Without A Backup](#rebuild-without-a-backup).

## Rebuild Without A Backup

When neither the record nor the root attributes exist, `rebuild` does not compare the declaration with the stored data. A wrong declaration then replaces the identity of the product. The steps below keep the old hash as the reference.

1. Copy `zarr.json` in the root of the store to a safe place.
2. If the file `.firecube/index/current.json` exists, copy it to the safe place too.
3. Read the value of `firecube_resolved_index_identity_hash` in the copy of `zarr.json`. This is the saved hash.
4. Remove `.firecube/index/current.json`.
5. Remove the keys `firecube_resolved_index_identity_hash` and `firecube_resolved_index` from the `attributes` object of the root `zarr.json`.
6. Run `rebuild` with `--dry-run`, the original plugin and the original options:

   ```bash
   firecube zarr index rebuild \
     --target file:///data/products/my_product.zarr \
     --plugin my_plugin \
     --product-name my_product \
     --dry-run
   ```

   The command prints `identity_hash=` and the first 16 characters of the declared hash. It writes nothing.

7. Compare that value with the first 16 characters of the saved hash.
8. If the values match, run the same command without `--dry-run`.
9. If the values differ, do not run `rebuild`. Copy the saved `zarr.json` back. The plugin does not declare the index that wrote the data. Find the plugin version and the options that give the saved hash.
10. Run `firecube zarr index verify` to verify the result.

If the copy of `zarr.json` holds no hash, nothing proves the declaration. Run `rebuild` only if you are sure of the plugin, its version and its options.

## Respond To A Slots Warning

If `firecube zarr slots` warns that the plugin resolved index differs from the record, use the plugin that wrote the product, or a new target. `rebuild` does not change the record in that case.

## Next Steps

- **Next task:** [Verify The Resolved Index](verify.md) — read each verdict of the command
- **Task:** [Rebuild The Resolved Index](rebuild.md) — write a record when the store holds none
- **Concept:** [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md) — why `rebuild` trusts the plugin when nothing else exists
- **Task:** [Chunk Manager Operations](../../chunk-manager/index.md) — inspect and recover the wider control plane
