# Ingest From A STAC Catalog

Operators use this task to ingest the data assets of one STAC collection. After it, the product holds the assets that the search selected.

## Before You Begin

- Install the `stac` extra into the environment of the plugin with `uv pip install 'firecube[stac]'`.
- Use a STAC API that supports item search.
- Use a plugin that opens the asset locations that the API publishes.

Firecube acts on the scheme of each asset location:

| Scheme | Action |
|---|---|
| `https://` or `http://` | Downloads the file anonymously into the workspace of the run, when the plugin first opens it. |
| `s3://` | Reads the object with the storage settings of the run. |
| Any other scheme | Refuses the location. |

A public `s3://` bucket needs `--storage-anonymous`. See [Access A Public Bucket Anonymously](access-a-public-bucket-anonymously.md). A private bucket uses the credentials of [Configure S3 Access](s3-access.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. They use `quickstart_plugin`. Put your own STAC API in place of `https://stac.example.com/v1`, and a collection of it in place of `example-collection`. The output below comes from an example catalog with four items.

## Step 1: Ingest The Collection

Name the collection as a `stac://` URI. Take the landing page URL of your API, replace `https://` with `stac://` and append `/collections/<id>`.

| Landing page | Collection | Source |
|---|---|---|
| `https://stac.example.com/v1` | `example-collection` | `stac://stac.example.com/v1/collections/example-collection` |

The URI has no `?` and no `#`. Pass one collection in each URI.

`--stac-search` takes one JSON object with any of the keys `datetime`, `bbox`, `intersects` and `ids`. Firecube reads every result page. It keeps each asset whose roles contain `data`. The default file-suffix list does not apply. [`Product.ingest`][firecube.Product.ingest] takes the same filter as `stac_search`.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data stac://stac.example.com/v1/collections/example-collection \
      --stac-search '{"datetime": "2024-07-01T00:00:00Z/2024-07-01T06:00:00Z"}' \
      --target "file://${PWD}/out/stac.zarr" \
      --write-mode direct
    ```

    The summary begins with these lines:

    ```text
    {
      "plugin": "quickstart_plugin",
      "output_format": "zarr",
      "stored_at": "/tmp/firecube-docs/out/stac.zarr",
      "files": null,
      "bytes": null,
      "duration_s": null,
      "schema_version": "v1",
    ```

=== "Python"

    {{ python_example("Product.ingest", "stac") }}

Instead of the flag, set a `stac_search` table in the plugin configuration. The table takes the same keys. The commands `firecube ingest`, `firecube zarr preallocate` and `firecube zarr slots` read it. The flag replaces the whole table.

To read several sources, repeat `--input-data`. The filter applies to every `stac://` source. Firecube ingests an asset once. The collection, the item id and the asset key identify the asset.

## Step 2: Narrow The Assets With Filters

`--input-filters` matches the last segment of each asset location. A pattern keeps only the assets that match it. A pattern with a leading `!` excludes the assets that match it, and an exclusion wins. This command keeps the assets `sample03.nc` and `sample04.nc`.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data stac://stac.example.com/v1/collections/example-collection \
      --input-filters '["sample0[34].nc"]' \
      --target "file://${PWD}/out/stac_filtered.zarr" \
      --write-mode direct
    ```

    The summary begins with these lines:

    ```text
    {
      "plugin": "quickstart_plugin",
      "output_format": "zarr",
      "stored_at": "/tmp/firecube-docs/out/stac_filtered.zarr",
      "files": null,
      "bytes": null,
      "duration_s": null,
      "schema_version": "v1",
    ```

=== "Python"

    {{ python_example("Product.ingest", "stac-filters") }}

## Step 3: Read The Discovery Record

The `run_started` event of the run holds the key `stac_discovery`. Its `sources` list the `stac://` URIs. Its `search` is the filter as given. Its `item_ids` list the `collection/item_id` of each item that discovery resolved. The command `firecube zarr preallocate` records the same key.

```bash
grep -h '"event_type":"run_started"' out/stac.zarr/.firecube/runs/*/events-*.jsonl \
  | grep -o '"stac_discovery":{[^]]*\],"search":{[^}]*},"item_ids":\[[^]]*\]}' \
  | head -n 1
```

```text
"stac_discovery":{"sources":["stac://stac.example.com/v1/collections/example-collection"],"search":{"datetime":"2024-07-01T00:00:00Z/2024-07-01T06:00:00Z"},"item_ids":["example-collection/example-2024-07-01T00","example-collection/example-2024-07-01T06"]}
```

## Step 4: Verify The Run

List the runs of the product. The run of step 1 has the status `complete`.

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/stac.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-70d4df8233054f0a92acbbfe5474c45c complete   active   2     3     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-stac-runs") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Error: No source files found after applying input filters.` (exit 2) | The search matched no item, or no asset with the `data` role passes the filters. | Widen `--stac-search` or `--input-filters`. Read the assets of the collection on the `/collections/<id>/items` page of the API. |
| `Invalid value for '--input-data': stac:// URI path must end in /collections/<id>` (exit 2) | The URI names the landing page, `/search` or an item. | Append `/collections/<id>` to the API root. |
| `Invalid value for '--stac-search': --stac-search accepts only the keys datetime, bbox, intersects, ids` (exit 2) | The filter holds another key, for example `collections` or `limit`. | Remove the key. The collection comes from the `stac://` URI. |
| `--stac-search applies to stac:// sources only, and no --input-data names one.` (exit 2) | No `--input-data` is a `stac://` URI. | Remove `--stac-search`, or add a `stac://` source. |
| `Cannot search STAC source stac://...` (exit 1) | The API did not answer, or it refused the search. | Open the landing page of the API. Read the host and the API root in the URI. Run the command again. |
| `Firecube cannot open ftp:// sources: ...` | The plugin opened an asset location whose scheme Firecube cannot open. | Use an API that publishes `https://` or `s3://` locations, or open the asset in the plugin. |
| `requires the stac extra` (exit 4) | The package `pystac-client` is not installed. | Run `uv pip install 'firecube[stac]'`. |
| `Unable to locate credentials` | Firecube read a public `s3://` asset without credentials. | Pass `--storage-anonymous`. |

## What's Next

- **Task:** [Access A Public Bucket Anonymously](access-a-public-bucket-anonymously.md) reads a public `s3://` asset.
- **Task:** [Configure S3 Access](s3-access.md) reads a private asset or writes the product to S3.
- **Next task:** [Run Parallel Zarr Writes](parallel-writes/run.md) uses the same `--input-data` and `--stac-search` options in `zarr preallocate` and `zarr slots`.
- **Next task:** [Ingest From Python](ingest-from-python.md) runs the ingest from a script.
- **Reference:** [`firecube ingest`](../reference/cli.md) lists every option.
