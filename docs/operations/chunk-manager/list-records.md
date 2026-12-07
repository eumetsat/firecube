# List Records

Operators use this task to read the span records of a product. After it, you can filter the records by data time and list the spans of failed runs.

## Before You Begin

- Make sure that the store records a product label. The cube of [Run Ingestion](../../getting-started/learn/run-an-ingest.md) does.

The commands read the records and leave the product unchanged. The examples run in the directory of the learning path. They read `out/quickstart_plugin_out.zarr`, a cube whose first run failed and whose second run resumed it. On S3, use your target URI.

## Step 1: List The Records

A span record names the batch that a run wrote. The default listing holds the spans of completed runs only, newest first. The table cuts a key after 60 characters.

=== "CLI"

    ```bash
    firecube chunks list --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Product           Key                                                          Type   Size (MB)  Date                Meta                                    
    -------------------------------------------------------------------------------------------------------------------------------------------------------------
    quickstart_plugin span_quickstart_plugin-host-2790fa444fb041078b01e69bf3943... span   0.0        2026-12-04 12:12:16 {"plugin":"quickstart_plugin","run_id...
    quickstart_plugin span_quickstart_plugin-host-2790fa444fb041078b01e69bf3943... span   0.0        2026-12-04 12:12:16 {"plugin":"quickstart_plugin","run_id...

    Summary: 2 chunks, 0.0 MB total
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "list-spans") }}

[`ProductRecords.list_spans`][firecube.ProductRecords.list_spans] returns the same records, oldest first.

## Step 2: Filter By Data Time

Pass `--time-range START:END` with ISO 8601 times. The command lists the spans whose `time_min` to `time_max` window overlaps the range. A span record without both fields never matches.

=== "CLI"

    ```bash
    firecube chunks list \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --time-range 2024-07-01T12:00:00:2024-07-01T18:00:00
    ```

    ```text
    Product           Key                                                          Type   Size (MB)  Date                Meta                                    
    -------------------------------------------------------------------------------------------------------------------------------------------------------------
    quickstart_plugin span_quickstart_plugin-host-2790fa444fb041078b01e69bf3943... span   0.0        2026-12-04 12:12:16 {"plugin":"quickstart_plugin","run_id...

    Summary: 1 chunks, 0.0 MB total
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "list-spans-time-range") }}

If no span overlaps the range, the command prints `No chunks found matching criteria.`

## Step 3: Include Failed And Replaced Spans

Add `--include-replaced` to list every recorded span. The listing then holds the spans that a later run replaced and the spans of failed runs.

=== "CLI"

    ```bash
    firecube chunks list \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --include-replaced
    ```

    ```text
    Product           Key                                                          Type   Size (MB)  Date                Meta                                    
    -------------------------------------------------------------------------------------------------------------------------------------------------------------
    quickstart_plugin span_quickstart_plugin-host-2790fa444fb041078b01e69bf3943... span   0.0        2026-12-04 12:12:16 {"plugin":"quickstart_plugin","run_id...
    quickstart_plugin span_quickstart_plugin-host-2790fa444fb041078b01e69bf3943... span   0.0        2026-12-04 12:12:16 {"plugin":"quickstart_plugin","run_id...
    quickstart_plugin span_quickstart_plugin-host-4d2d7df8b2ee45f79cff9ff6874de... span   0.0        2026-12-04 12:12:15 {"plugin":"quickstart_plugin","run_id...
    quickstart_plugin span_quickstart_plugin-host-4d2d7df8b2ee45f79cff9ff6874de... span   0.0        2026-12-04 12:12:15 {"plugin":"quickstart_plugin","run_id...

    Summary: 4 chunks, 0.0 MB total
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "list-spans-include-replaced") }}

## Step 4: Read The Records As JSON

Use `--format json` in a script. The option `--limit` keeps the newest records. The output holds the full key, the size, the time and the metadata of each record.

=== "CLI"

    ```bash
    firecube chunks list \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --limit 1 \
      --format json
    ```

    ```json
    [
      {
        "product": "quickstart_plugin",
        "key": "span_quickstart_plugin-host-2790fa444fb041078b01e69bf39430da_quickstart_plugin_batch_0001_default",
        "type": "span",
        "size": 0,
        "size_mb": 0.0,
        "timestamp": 1796382736.1146266,
        "datetime": "2026-12-04T12:12:16.114627",
        "manifest": "file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr/.firecube",
        "meta": {
          "plugin": "quickstart_plugin",
          "run_id": "quickstart_plugin-host-2790fa444fb041078b01e69bf39430da",
          "time_min": "2024-07-01T12:00:00",
          "time_max": "2024-07-01T18:00:00",
          "group": "default",
          "batch_id": "quickstart_plugin_batch_0001"
        }
      }
    ]
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "read-newest-span") }}

Each item of the Python result is a [`SpanInfo`][firecube.SpanInfo].

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Provide exactly one of --target or --all-products.` (exit 2) | The command got both options or neither. | Pass `--target`. |
| `--all-products scans the base URI of the [storage] configuration, and none is set.` (exit 2) | The option reads the base URI from the `[storage]` section. | Define `[storage]` in `config.toml`, or pass `--target`. See [Configuration Model](../../concepts/configuration.md). |
| `records no product label` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md). |
| `Invalid value: Expected START:END format` (exit 2) | The value of `--time-range` has no start and end. | Write the range as `START:END`. |
| `Cannot apply a time-range filter` | A span records bounds that are not Gregorian dates, such as Feb 30 of a `360_day` calendar. | Omit `--time-range`. Select with `--pattern` or `--meta`. |
| `No chunks found matching criteria.` | No record passes the filters. | Widen the filters. Add `--include-replaced` to see failed runs. |
| `Warning: duplicate active spans in group …` | Two active spans of one group cover the same slots. | Ingest the slots again with `--option force_reingest=true`. |

## What's Next

- **Next task:** [List Runs And Claims](list-runs-and-claims.md) reads the status of the run that wrote each span.
- **Next task:** [Delete Span Records](delete-data-and-records.md) deletes the records that the list names.
- **Concept:** [Runs And Claims](../../concepts/runs-and-claims.md) explains why a failed run puts no span in effect.
- **Reference:** [`ProductRecords.list_spans`][firecube.ProductRecords.list_spans] lists every filter of the Python call.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `firecube chunks list`.
