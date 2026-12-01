# Inspect And Manage The Resolved Index

The `firecube zarr index` commands let you inspect, verify, and rebuild the
resolved-index control-plane record that Firecube writes to
`.firecube/index/current.json` after the first successful ingestion run.

The record stores the `identity_hash` of the resolved `IndexSpec`. Subsequent
runs read it back and refuse to write if the declared spec produces a different
hash, protecting the cube from silent schema drift.

## Commands

### `firecube zarr index show`

Print the current resolved-index record for a product.

```bash
firecube zarr index show \
  --target file:///data/products/my_product.zarr
```

Output includes the schema version, the timestamp the record was written, the
run that wrote it, the identity hash, and a table of groups with their axis
kind and size.

Add `-f json` to receive the raw record as JSON, suitable for scripting:

```bash
firecube zarr index show \
  --target file:///data/products/my_product.zarr \
  -f json
```

The command reads the product label from the store. If the store records no
label, the command exits 2 and names `firecube adopt`.

Add `--derived` to see the full list of timestamps for a `RegularTimeAxis` group:

```bash
firecube zarr index show \
  --target file:///data/products/my_product.zarr \
  --derived
```

The command computes the timestamps from the stored epoch, cadence and size. It
writes no file. For an `integer` group, or an `irregular_time` group with a
Gregorian calendar, the command prints a note to stderr instead.

[`firecube zarr index show`](../reference/cli.md#firecube-zarr-index-show) lists
every option.

**Exit codes:**

| Code | Meaning |
|---|---|
| `0` | Record found and printed. |
| `1` | No index record found, or a storage or manifest error. |
| `2` | The store records no product label. |

### `firecube zarr index verify`

Verify that the resolved-index record can be read, is not a legacy format, and
matches the root attributes of the product.

```bash
firecube zarr index verify \
  --target file:///data/products/my_product.zarr
```

Pass `--plugin` to name the plugin that owns the product. The command uses the
plugin name to check for legacy slot-index records that predate the current
`IndexSpec` format. It also compares the hash that the plugin declares with the
record. A difference is index drift, and the command exits 1.

```bash
firecube zarr index verify \
  --target file:///data/products/my_product.zarr \
  --plugin my_plugin
```

If the plugin needs an option to declare its index, pass the option with
`--option KEY=VALUE`. The command configures the plugin before it reads the
index spec. Without the option, a plugin such as `mtg_fci_l1c` refuses:

```text
Error: Plugin 'mtg_fci_l1c' failed to resolve index_spec: product_type is required. Pass --option product_type=FDHSI or --option product_type=HRFI.
```

Pass each option once:

```bash
firecube zarr index verify \
  --target file:///data/products/my_product.zarr \
  --plugin mtg_fci_l1c \
  --option product_type=FDHSI \
  --option time_epoch=2024-01-01 \
  --option time_slots=3
```

Expected output resembles:

```text
VERIFIED resolved index 7998667a5eba8d09
```

[`firecube zarr index verify`](../reference/cli.md#firecube-zarr-index-verify)
lists every option. `--option` needs `--plugin`.

**Exit codes:**

| Code | Meaning |
|---|---|
| `0` | Record verified. |
| `1` | No record, an unreadable or legacy record, drift from the root attributes or the plugin, or a plugin that cannot resolve its spec. |
| `2` | The command received `--option` without `--plugin`, or the store records no product label. |

### `firecube zarr index rebuild`

Rebuild the resolved-index record from a plugin's `index_spec()` declaration.
Use this command when the record is missing, or when the product holds only a
legacy slot-index record. If the root attrs of the product still hold the
resolved-index hash, the command refuses. See
[Recover From Attrs Drift](#recover-from-attrs-drift). If the record file
exists and is not valid JSON, the command refuses and exits 1. Restore the file
from a backup. Without a backup, see
[Recover A Corrupted Record Without A Backup](#recover-a-corrupted-record-without-a-backup).

```bash
firecube zarr index rebuild \
  --target file:///data/products/my_product.zarr \
  --plugin my_plugin \
  --product-name my_product
```

The command loads the named plugin, calls `index_spec()`, resolves the spec,
and writes the resulting record to `.firecube/index/current.json`. If a record
already exists with the same identity hash, the command reports "unchanged" and
exits cleanly. If the existing record has a different hash, the command exits
with code `1` and prints the conflict.

If the plugin needs an option to declare its index, pass it with
`--option KEY=VALUE`. Repeat the flag for each option:

```bash
firecube zarr index rebuild \
  --target file:///data/products/my_product.zarr \
  --plugin mtg_fci_l1c \
  --product-name my_product \
  --option product_type=FDHSI \
  --option time_epoch=2024-01-01 \
  --option time_slots=3
```

Expected output when the record already matches:

```text
Index record unchanged: identity_hash=7998667a5eba8d09
```

Add `--dry-run` to see the outcome without a write. For a matching record the
output resembles:

```text
Dry run: would keep the index record, which matches (identity_hash=81b87699c4d6c5e1) and record one rebuild run; nothing is written
```

The command requires `--target`, `--plugin` and `--product-name`. The store
refuses a `--product-name` that differs from its recorded label.
[`firecube zarr index rebuild`](../reference/cli.md#firecube-zarr-index-rebuild)
lists every option.

**Exit codes:**

| Code | Meaning |
|---|---|
| `0` | Record rebuilt or unchanged. |
| `1` | The plugin failed to resolve the spec, the existing record conflicts, or the record file is not valid JSON. |
| `2` | `--product-name` differs from the label that the store records. |

## When To Use Each Command

| Situation | Command |
|---|---|
| Check what index a product was written with | `show` |
| Confirm a product is ready for a new ingest run | `verify` |
| Recover a missing index record, with no root attrs hash | `rebuild` |
| Recover a corrupted index record | Restore the file from a backup. Without a backup, see [Recover A Corrupted Record Without A Backup](#recover-a-corrupted-record-without-a-backup) |
| Recover a state that `verify` reports as attrs drift | [Recover From Attrs Drift](#recover-from-attrs-drift) |
| Migrate a cube that has only a legacy slot-index record | `rebuild` |

## Recover From Attrs Drift

`verify` exits with code 1 and reports attrs drift when the root attrs of the
product disagree with the record. `rebuild` refuses both states below. Each
state has its own recovery.

1. If the root attr holds the hash and `.firecube/index/current.json` is
   absent, restore the file from a backup. Or remove the root attrs
   `firecube_resolved_index_identity_hash` and `firecube_resolved_index`,
   then run `firecube zarr index rebuild` with the plugin that wrote the data.
2. If the record exists and the root attr
   `firecube_resolved_index_identity_hash` differs from it, remove that attr.
   Then run `firecube zarr index rebuild`. The command writes the attr again
   from the record.
3. Run `firecube zarr index verify` to confirm the result.

If `firecube zarr slots` warns that the plugin resolved index differs from the
record, use the plugin that wrote the product, or a new target.
`rebuild` does not change the record in that case.

## Recover A Corrupted Record Without A Backup

If a backup of the record exists, restore it. Use the steps below only without a backup.
When neither the record nor the root attrs exist, `rebuild` does not compare the
declaration with the stored data. A wrong declaration then replaces the identity
of the product. Use the plugin that wrote the data, with its original version and
options. Check the identity hash before the write.

1. Copy `zarr.json` in the root of the store to a safe place.
2. Read the value of the root attr `firecube_resolved_index_identity_hash` in
   the copy. This is the saved hash.
3. Remove `.firecube/index/current.json`. Remove the root attrs
   `firecube_resolved_index_identity_hash` and `firecube_resolved_index`.
4. Run `firecube zarr index rebuild` with `--dry-run`, the original plugin and
   the original options. The command prints `identity_hash=` and the first 16
   characters of the declared hash. It writes nothing.
5. Compare that value with the first 16 characters of the saved hash.
6. If the values match, run the same command without `--dry-run`.
7. If the values differ, do not run `rebuild`. Copy the saved `zarr.json` back,
   and restore the record from a backup.

## Migration From v0.1.4.post1

Cubes written by Firecube v0.1.4.post1 and earlier used a legacy slot-index
format. Run `firecube zarr index verify` to detect the legacy format, then
`firecube zarr index rebuild` to write the current record:

```bash
firecube zarr index verify \
  --target file:///data/products/my_product.zarr \
  --plugin my_plugin

firecube zarr index rebuild \
  --target file:///data/products/my_product.zarr \
  --plugin my_plugin \
  --product-name my_product
```

After rebuilding, run `firecube zarr index show` to confirm the record is present
and the identity hash matches the plugin's current `index_spec()` declaration.

## See Also

- **[Index Specification Reference](../reference/parallelism.md)** - `IndexSpec`, `IntegerAxis`, `IrregularTimeAxis`, `RegularTimeAxis`, and `ResolvedIndexRecord` types
- **[Declare The Schema And Index](../guides/plugins/direct-zarr.md)** - declare an `IndexSpec` in a plugin
- **[ChunkManager Operations](chunk-manager/index.md)** - inspect and recover the broader control plane
