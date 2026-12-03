# Show The Resolved Index

This page is for operators who must read the resolved-index record of a Zarr product. After it, you can print the record, read it as JSON and list the derived timestamps of a time axis.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Make sure that the store records a product label. If it records none, run `firecube adopt` first. See [Adopt A Foreign Store](../adopt-a-foreign-store.md).
- Make sure that the store holds a record. `ingest`, `zarr preallocate` and `zarr index rebuild` write it. See [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md#which-commands-write-the-record).

## Print The Record

```bash
firecube zarr index show \
  --target file:///data/products/my_product.zarr
```

Expected output resembles:

```text
schema_version: v1
recorded_at: 2026-12-01T13:11:35.810648Z
recorded_by_run_id: rebuild-99b70081-e19c-4ff0-aaa1-0b27df7a3724
identity_hash: e005a8267701c3fe617b7b3107cd2e6d195bbb0c5f549e22ce656e472742bf2f
groups:
  group kind size
  data regular_time 12
```

The output names the schema version, the time of the write, the run that wrote the record and the identity hash. The table lists each group with its axis kind and size.

The command reads only. It takes no claim.

## Read The Record As JSON

Add `-f json` to print the raw record:

```bash
firecube zarr index show \
  --target file:///data/products/my_product.zarr \
  -f json
```

## List The Timestamps Of A Time Axis

Add `--derived` to list the timestamps of a group with a `regular_time` axis:

```bash
firecube zarr index show \
  --target file:///data/products/my_product.zarr \
  --derived
```

The command computes the timestamps from the stored epoch, the cadence and the size. It writes no file. Expected output after the table:

```text
derived_coordinates['data']:
  2024-01-01T00:00:00Z
  2024-01-01T00:05:00Z
```

An `integer` group prints a note on stderr and no timestamps. So does an `irregular_time` group with a Gregorian calendar. [`firecube zarr index show`](../../../reference/cli.md#firecube-zarr-index-show) lists every option.

## Exit Codes

| Code | Meaning |
|---|---|
| `0` | The command found the record and printed it. |
| `1` | No record exists, or a storage error or an unreadable record stopped the command. |
| `2` | The store records no product label. |

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `No index record found` (exit 1) | The store holds no record. A store that you adopted has none. | Run `ingest` or `zarr preallocate`. Or run `zarr index rebuild`. See [Rebuild The Resolved Index](rebuild.md). |
| `resolved-index record is not valid JSON` (exit 1) | The file `.firecube/index/current.json` is corrupt. | See [Recover The Resolved Index](recover.md#recover-a-corrupted-record). |
| `records no product label` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../adopt-a-foreign-store.md). |

## Next Steps

- **Next task:** [Verify The Resolved Index](verify.md) — verify the record against the root attributes and the plugin
- **Task:** [Rebuild The Resolved Index](rebuild.md) — write a missing record
- **Task:** [Adopt And Index](../adopt-and-index.md) — choose the next command
