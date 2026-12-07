# Show The Resolved Index

Operators use this task to read the resolved-index record of a Zarr product. After it, they can print the record, read it as JSON and list the timestamps of a time axis.

## Before You Begin

- Make sure that the store records a product label. If it records none, adopt the store. See [Adopt A Foreign Store](../adopt-a-foreign-store.md).
- Make sure that the store holds a record. The commands `ingest`, `zarr preallocate` and `zarr index rebuild` write it. See [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md#which-commands-write-the-record).

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or in any directory built the same way. They read `out/indexed.zarr`, a product that `firecube zarr preallocate` created. On S3, substitute your target URI.

The outputs come from an example run. The index name in the JSON output belongs to that run.

## Step 1: Print The Record

The command reads only. It takes no claim.

=== "CLI"

    ```bash
    firecube zarr index show --target "file://${PWD}/out/indexed.zarr"
    ```

    ```text
    schema_version: v1
    recorded_at: 2026-12-04T10:18:32.586031Z
    recorded_by_run_id: preallocate:27fa88edce12402d
    identity_hash: e005a8267701c3fe617b7b3107cd2e6d195bbb0c5f549e22ce656e472742bf2f
    groups:
      group kind size
      data regular_time 12
    ```

=== "Python"

    {{ python_example("ProductRecords.find_index_record", "show") }}

The output names the schema version, the time of the write, the run that wrote the record and the identity hash. The table lists each group with its axis kind and size.

## Step 2: Read The Record As JSON

Add `-f json` to print the record as one JSON document.

=== "CLI"

    ```bash
    firecube zarr index show --target "file://${PWD}/out/indexed.zarr" -f json
    ```

    ```text
    {"identity_hash":"e005a8267701c3fe617b7b3107cd2e6d195bbb0c5f549e22ce656e472742bf2f","index":{"groups":{"data":{"kind":"regular_time","params":{"cadence_s":300,"epoch":"2024-01-01T00:00:00Z","mode":"exact"},"size":12}},"name":"index_spec_single_v1","schema_version":"v1"},"recorded_at":"2026-12-04T10:18:32.586031Z","recorded_by_run_id":"preallocate:27fa88edce12402d","schema_version":"v1"}
    ```

=== "Python"

    {{ python_example("ProductRecords.find_index_record", "show-json") }}

## Derived Timestamps Of A Time Axis

Add `--derived` to list the timestamps of each group with a `regular_time` axis. The command computes them from the stored epoch, the cadence and the size. It writes no file.

```bash
firecube zarr index show --target "file://${PWD}/out/indexed.zarr" --derived
```

```text
schema_version: v1
recorded_at: 2026-12-04T10:18:32.586031Z
recorded_by_run_id: preallocate:27fa88edce12402d
identity_hash: e005a8267701c3fe617b7b3107cd2e6d195bbb0c5f549e22ce656e472742bf2f
groups:
  group kind size
  data regular_time 12
derived_coordinates['data']:
  2024-01-01T00:00:00Z
  2024-01-01T00:05:00Z
  2024-01-01T00:10:00Z
  2024-01-01T00:15:00Z
  2024-01-01T00:20:00Z
  2024-01-01T00:25:00Z
  2024-01-01T00:30:00Z
  2024-01-01T00:35:00Z
  2024-01-01T00:40:00Z
  2024-01-01T00:45:00Z
  2024-01-01T00:50:00Z
  2024-01-01T00:55:00Z
```

A group with an `integer` axis prints a note on stderr and no timestamps. So does an `irregular_time` group with a Gregorian calendar.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `No index record found` (exit 1) | The store holds no record. An adopted store holds none. | Run `firecube ingest` or `firecube zarr preallocate`. Or see [Rebuild The Resolved Index](rebuild.md). |
| `resolved-index record is not valid JSON` (exit 1) | The file `.firecube/index/current.json` is corrupt. | See [Recover A Corrupted Record](recover-a-corrupted-record.md). |
| `records no product label` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../adopt-a-foreign-store.md). |

## What's Next

- **Next task:** [Verify The Resolved Index](verify.md) compares the record with the root attributes and a plugin.
- **Task:** [Rebuild The Resolved Index](rebuild.md) writes a record that the store lacks.
- **Concept:** [The Resolved Index](../../../concepts/output-formats/zarr/resolved-index.md) explains the record and the commands that write it.
- **Reference:** [`ProductRecords.find_index_record`][firecube.ProductRecords.find_index_record] returns the record from Python.
