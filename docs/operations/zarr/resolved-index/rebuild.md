# Rebuild The Resolved Index

This page is for operators who must write the resolved-index record of a Zarr product from a plugin. After it, you can write a missing record, preview the write and migrate a legacy slot-index record.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Stop every writer of the product. See [Maintenance Operations](../../maintenance/index.md#prerequisites).
- Know the plugin that wrote the data, with its original version and options.
- Know the product label. The command requires `--product-name`. If the store records another label, the command exits 2.
- Make sure that the store is Zarr format 3. See [Zarr Format 2 Stores](#zarr-format-2-stores).

## Rebuild The Record

```bash
firecube zarr index rebuild \
  --target file:///data/products/my_product.zarr \
  --plugin my_plugin \
  --product-name my_product
```

The command loads the plugin, calls `index_spec()` and resolves the declaration. It writes the record to `.firecube/index/current.json` and mirrors the hash on the root attributes. It records one `rebuild` run. See [Which Commands Write The Record](../../../concepts/output-formats/zarr/resolved-index.md#which-commands-write-the-record).

Expected output when the store held no record:

```text
Rebuilt index record: identity_hash=e005a8267701c3fe
```

If the store holds a record with the same hash, the record stays unchanged. If the mirror on the root attributes is missing, the command writes it again and prints the first message. The command still records one `rebuild` run:

```text
Index record unchanged: identity_hash=e005a8267701c3fe
```

If the store holds a record with another hash, the command exits 1 and prints the difference. A plugin of another version or with other options can cause it. Use the plugin that wrote the data.

## Preview The Rebuild

Add `--dry-run` to see the outcome. The preview makes the same refusals and writes no claim, record, attribute or run. For a store with no record, the output resembles:

```text
Dry run: would write the index record and mirror it on the root attributes (identity_hash=e005a8267701c3fe) and record one rebuild run; nothing is written
```

For a matching record, the output resembles:

```text
Dry run: would keep the index record, which matches (identity_hash=e005a8267701c3fe) and record one rebuild run; nothing is written
```

## Pass Plugin Options

If the plugin needs an option to declare its index, pass `--option KEY=VALUE`. Repeat the flag for each option:

```bash
firecube zarr index rebuild \
  --target file:///data/products/my_product.zarr \
  --plugin mtg_fci_l1c \
  --product-name my_product \
  --option product_type=FDHSI \
  --option time_epoch=2024-01-01 \
  --option time_slots=3
```

[`firecube zarr index rebuild`](../../../reference/cli.md#firecube-zarr-index-rebuild) lists every option.

## Migrate A Legacy Record

Cubes that Firecube v0.1.4.post1 and earlier wrote hold a legacy slot-index record. To migrate such a cube, follow these steps:

1. Detect the legacy format. The command exits 1 and names the legacy file:

   ```bash
   firecube zarr index verify \
     --target file:///data/products/my_product.zarr \
     --plugin my_plugin
   ```

2. Write the current record:

   ```bash
   firecube zarr index rebuild \
     --target file:///data/products/my_product.zarr \
     --plugin my_plugin \
     --product-name my_product
   ```

3. Read the record. The identity hash must match the current `index_spec()` declaration of the plugin:

   ```bash
   firecube zarr index show \
     --target file:///data/products/my_product.zarr
   ```

If the legacy hash on the root attributes differs from the declared one, the command refuses and exits 1. The message names the two steps that override it.

## Zarr Format 2 Stores

Do not run `rebuild` on a Zarr format 2 store. The command writes a `zarr.json` group document beside `.zgroup` and mirrors the hash in that document. It leaves `.zattrs` unchanged. The store then holds documents of two Zarr formats.

Run `firecube zarr upgrade` first. See [Upgrade A Zarr v2 Store To v3](../upgrade/index.md).

## Exit Codes

| Code | Meaning |
|---|---|
| `0` | The command rebuilt the record, found it unchanged or finished a dry run. |
| `1` | The existing record conflicts with the declaration. Or the root attributes hold a hash and no record. Or the record file is not valid JSON. Or no plugin has that name. |
| `2` | `--product-name` differs from the recorded label, or the plugin fails to resolve its `index_spec()`. |

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `plugin declares incompatible resolved index` (exit 1) | The record differs from the declaration. | Use the plugin that wrote the data, with its original options. |
| `zarr root attrs have resolved-index identity hash but no control-plane record` (exit 1) | The root attributes hold a hash and the record is gone. | See [Recover The Resolved Index](recover.md#recover-a-missing-record-with-a-root-hash). |
| `zarr root attrs have drifted from authoritative resolved-index record` (exit 1) | The root attribute differs from the record. | See [Recover The Resolved Index](recover.md#recover-from-attrs-drift). |
| `resolved-index record is not valid JSON` (exit 1) | The file `.firecube/index/current.json` is corrupt. | See [Recover The Resolved Index](recover.md#recover-a-corrupted-record). |
| `Product label '…' is refused` (exit 2) | `--product-name` differs from the recorded label. | Pass the recorded label. |
| `Plugin '…' failed to resolve index_spec` (exit 2) | The plugin declares no index, or it fails. | Review the plugin and its `--option` values. |

## Next Steps

- **Next task:** [Verify The Resolved Index](verify.md) — verify the record after the rebuild
- **Task:** [Show The Resolved Index](show.md) — read the record
- **Task:** [Recover The Resolved Index](recover.md) — recover from attrs drift or a corrupt record
- **Task:** [Adopt And Index](../adopt-and-index.md) — choose the next command
