# Verify The Resolved Index

This page is for operators who must verify that the resolved-index record of a Zarr product is sound. After it, you can run `firecube zarr index verify`, read each verdict and compare the record with a plugin.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Make sure that the store records a product label. See [Adopt A Foreign Store](../adopt-a-foreign-store.md).
- Know the plugin that owns the product, if you want to compare the record with its declaration.

## Verify The Record

```bash
firecube zarr index verify \
  --target file:///data/products/my_product.zarr
```

Expected output resembles:

```text
VERIFIED resolved index e005a8267701c3fe
```

The command verifies that the record can be read, is not in the legacy format and matches the root attributes of the product. It writes nothing and takes no claim. See [Comparisons Of Verify](../../../concepts/output-formats/zarr/resolved-index.md#comparisons-of-verify).

If the root attributes hold no hash, the command prints one line before the verdict and exits 0:

```text
root attr will be re-mirrored on next `ensure` — this is the expected repair path when only the on-disk record exists, not drift
VERIFIED resolved index e005a8267701c3fe
```

The line is not an error. `zarr index rebuild` writes the mirror again. See [Rebuild The Resolved Index](rebuild.md).

## Compare The Record With A Plugin

Pass `--plugin` to name the plugin that owns the product:

```bash
firecube zarr index verify \
  --target file:///data/products/my_product.zarr \
  --plugin my_plugin
```

The command compares the hash that the plugin declares with the record. A difference is index drift, and the command exits 1:

```text
index drift — plugin resolved-index identity hash fdcce8bb differs from on-disk record e005a826
```

If the plugin needs an option to declare its index, pass each option once with `--option KEY=VALUE`. `--option` needs `--plugin`. Without the option, a plugin such as `mtg_fci_l1c` refuses:

```text
Error: Plugin 'mtg_fci_l1c' failed to resolve index_spec: product_type is required. Pass --option product_type=FDHSI or --option product_type=HRFI.
```

```bash
firecube zarr index verify \
  --target file:///data/products/my_product.zarr \
  --plugin mtg_fci_l1c \
  --option product_type=FDHSI \
  --option time_epoch=2024-01-01 \
  --option time_slots=3
```

[`firecube zarr index verify`](../../../reference/cli.md#firecube-zarr-index-verify) lists every option.

## Read The Verdict

| Output | Exit | Meaning | Recovery |
|---|---|---|---|
| `VERIFIED resolved index <hash>` | 0 | The record is sound. | None. |
| `No index record found` | 1 | The store holds no record and no root attribute hash. | Run `zarr index rebuild`. See [Rebuild The Resolved Index](rebuild.md). |
| `resolved-index record is not valid JSON` | 1 | The file `.firecube/index/current.json` is corrupt. | See [Recover The Resolved Index](recover.md#recover-a-corrupted-record). |
| `Legacy index record detected at …` | 1 | Only the legacy slot-index record exists. | See [Migrate A Legacy Record](rebuild.md#migrate-a-legacy-record). |
| `attrs drift — root attr has resolved-index identity hash but no on-disk record` | 1 | The root attribute holds a hash and the record is gone. | See [Recover The Resolved Index](recover.md#recover-a-missing-record-with-a-root-hash). |
| `attrs drift — root attr diverges from on-disk record` | 1 | The root attribute differs from the record. | See [Recover The Resolved Index](recover.md#recover-from-attrs-drift). |
| `index drift — plugin resolved-index identity hash … differs from on-disk record …` | 1 | The plugin declares another index than the record holds. | Use the plugin that wrote the product, with its original options. |
| `Plugin '…' failed to resolve index_spec` | 2 | The plugin declares no index or fails to resolve it. | Review the plugin and its `--option` values. |
| `Unknown plugin '…'` | 1 | No plugin has that name. | Run `firecube plugins list`. |
| `--option requires --plugin` | 2 | The command received `--option` without `--plugin`. | Add `--plugin`. |
| `records no product label` | 2 | The store records no label. | Run `firecube adopt`. |

## Next Steps

- **Next task:** [Rebuild The Resolved Index](rebuild.md) — write a missing record or migrate a legacy one
- **Task:** [Recover The Resolved Index](recover.md) — recover from attrs drift or a corrupt record
- **Task:** [Show The Resolved Index](show.md) — read the record
- **Task:** [Adopt And Index](../adopt-and-index.md) — choose the next command
