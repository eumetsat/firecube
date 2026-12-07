# Export A Zarr v2 Store

Operators use this task to write a Zarr v2 copy of a Zarr v3 product. After it, a reader that opens only Zarr v2 can read the copy, and you can verify that it holds the same values.

## Before You Begin

- Prepare the source. See [Prepare A Source For A Rechunk](rechunk/prepare-a-source.md).
- Stop every writer of the source.

The export is a rechunk with a Zarr v2 output. The output holds v2 documents only, and a consolidated `.zmetadata` at the root. It holds no `zarr.json`. The source stays as it is.

The examples run in the directory of the learning path. The source is `out/quickstart_plugin_out.zarr`, and the output is `out/export_v2.zarr`. On S3, substitute your target URI.

## Step 1: Preview The Export

Add `--zarr-format 2` to the rechunk command. A Zarr v2 layout follows these rules:

- A v2 array has no shards. Add `--shards none` when the source has shards.
- Every codec needs its parameters. Write `--codec zstd:level=3`. Firecube refuses a bare `--codec zstd`.
- A `blosc` codec needs `cname`, `clevel`, `shuffle` and `blocksize`. The parameter `typesize` is optional.
- A `crc32c` codec becomes a filter. A reader of zarr-python 2.18 needs the `crc32c` package to read such chunks.
- A v2 array of an integer type records a null fill. Firecube writes every chunk of such an array, including the chunks that the source leaves absent.

The command previews the export. A dry run leaves the store unchanged, takes no claim and creates no output.

=== "CLI"

    ```bash
    firecube zarr rechunk \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/out/export_v2.zarr" \
      --chunks timestamp=2,latitude=2,longitude=3 \
      --zarr-format 2 \
      --codec zstd:level=3 \
      --dry-run
    ```

    ```text
    memory budget 2147483648 bytes, 4 workers
    source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:ae3ca9f44acb6c6d34765f8e5fb2435861fa27ba9be9596b9474db004158351b; 4 workers
    array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
    array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
    array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
    array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
    plan: 4 workers, memory budget 2147483648 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:ae3ca9f44acb6c6d34765f8e5fb2435861fa27ba9be9596b9474db004158351b
    expected RSS: plan figure; source-side read buffers of the store library are not included
    would create the output; nothing is written
    ```

=== "Python"

    {{ python_example("ProductZarr.rechunk", "export-v2-preview") }}

## Step 2: Run The Export

Run the command again without `--dry-run`. The run id and the digests vary.

=== "CLI"

    ```bash
    firecube zarr rechunk \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/out/export_v2.zarr" \
      --chunks timestamp=2,latitude=2,longitude=3 \
      --zarr-format 2 \
      --codec zstd:level=3
    ```

    ```text
    memory budget 2147483648 bytes, 4 workers
    source file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr at snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3, held by its inventory; 6 arrays, layout sha256:ae3ca9f44acb6c6d34765f8e5fb2435861fa27ba9be9596b9474db004158351b; 4 workers
    array default/firecube_timestamp_state: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 154 bytes, scratch 0 bytes
    array default/humidity_pct: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
    array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
    array default/temperature_c: band_pull, 2 units of [2, 2, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1470 bytes, scratch 0 bytes
    array default/timestamp: band_pull, 2 units of [2], band [4], 1 decodes (1.00 per source chunk), expected RSS 350 bytes, scratch 0 bytes
    plan: 4 workers, memory budget 2147483648 bytes, expected RSS 1470 bytes, scratch 0 bytes, 6 decodes (1.00 per source chunk), bytes read unknown, layout sha256:ae3ca9f44acb6c6d34765f8e5fb2435861fa27ba9be9596b9474db004158351b
    expected RSS: plan figure; source-side read buffers of the store library are not included
    copied array default/firecube_timestamp_state: 2 units, band_pull
    copied array default/humidity_pct: 2 units, band_pull
    copied array default/latitude: 1 units, direct_pull
    copied array default/longitude: 1 units, direct_pull
    copied array default/temperature_c: 2 units, band_pull
    copied array default/timestamp: 2 units, band_pull
    wrote 17 of 17 documents, the root last
    verified: the output equals the source bit for bit on 6 arrays
    verified: the source matches snapshot 3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3
    after snapshot 2c937d76c1058a38141354bc62f9f7d8fb18c39116bbf05bb607fba17d154c91
    completeness record .firecube/runs/rechunked-d5c01e5b-816c-43a7-8e36-0c7fb08f855d/plan.json
    rechunked quickstart_plugin into file:///tmp/firecube-docs/out/export_v2.zarr in run rechunk-d5c01e5b-816c-43a7-8e36-0c7fb08f855d
    ```

=== "Python"

    {{ python_example("ProductZarr.rechunk", "export-v2") }}

If you run the same command again, the output already holds the copy. The command reports it, exits 0 and leaves the store unchanged.

## Step 3: Read The Documents Of The Output

The output has a `.zarray` and a `.zattrs` for each array, and one file for each stored chunk:

```bash
find out/export_v2.zarr -type f -not -path "*/.firecube/*" | sort
```

```text
out/export_v2.zarr/default/firecube_timestamp_state/0
out/export_v2.zarr/default/firecube_timestamp_state/1
out/export_v2.zarr/default/firecube_timestamp_state/.zarray
out/export_v2.zarr/default/firecube_timestamp_state/.zattrs
out/export_v2.zarr/default/humidity_pct/0.0.0
out/export_v2.zarr/default/humidity_pct/1.0.0
out/export_v2.zarr/default/humidity_pct/.zarray
out/export_v2.zarr/default/humidity_pct/.zattrs
out/export_v2.zarr/default/latitude/0
out/export_v2.zarr/default/latitude/.zarray
out/export_v2.zarr/default/latitude/.zattrs
out/export_v2.zarr/default/longitude/0
out/export_v2.zarr/default/longitude/.zarray
out/export_v2.zarr/default/longitude/.zattrs
out/export_v2.zarr/default/temperature_c/0.0.0
out/export_v2.zarr/default/temperature_c/1.0.0
out/export_v2.zarr/default/temperature_c/.zarray
out/export_v2.zarr/default/temperature_c/.zattrs
out/export_v2.zarr/default/timestamp/0
out/export_v2.zarr/default/timestamp/1
out/export_v2.zarr/default/timestamp/.zarray
out/export_v2.zarr/default/timestamp/.zattrs
out/export_v2.zarr/default/.zattrs
out/export_v2.zarr/default/.zgroup
out/export_v2.zarr/.zattrs
out/export_v2.zarr/.zgroup
out/export_v2.zarr/.zmetadata
```

The `.zarray` of `temperature_c` records the codec with all its parameters:

```bash
python -m json.tool out/export_v2.zarr/default/temperature_c/.zarray
```

```text
{
    "shape": [
        4,
        2,
        3
    ],
    "chunks": [
        2,
        2,
        3
    ],
    "dtype": "<f8",
    "fill_value": "NaN",
    "order": "C",
    "filters": null,
    "dimension_separator": ".",
    "compressor": {
        "id": "zstd",
        "level": 3,
        "checksum": false
    },
    "zarr_format": 2
}
```

## Step 4: Compare The Output With The Source

`--strict` proves that the values are bit-identical. The format, the chunks, the codecs and the key encoding differ, so the command prints a warning and exits 0. The warning begins with these lines:

```bash
firecube zarr compare --strict \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/out/export_v2.zarr"
```

```text
WARNING: layout differences only (values are bit-identical).
layout /: consolidated False != True
layout default/firecube_timestamp_state: zarr_format 3 != 2
layout default/firecube_timestamp_state: chunks (4,) != (2,)
layout default/firecube_timestamp_state: codecs ({'name': 'bytes'}, {'name': 'zstd', 'configuration': {'level': 0, 'checksum': False}}) != ({'name': 'bytes'}, {'name': 'zstd', 'configuration': {'level': 3, 'checksum': False}})
layout default/firecube_timestamp_state: chunk_key_encoding {'name': 'default', 'configuration': {'separator': '/'}} != {'name': 'v2', 'configuration': {'separator': '.'}}
layout default/humidity_pct: zarr_format 3 != 2
layout default/humidity_pct: chunks (4, 2, 3) != (2, 2, 3)
```

See [Compare Two Zarr Stores Bit For Bit](compare-strict.md).

## Failure Recovery

Every refusal before the first write leaves the source and the output as they were.

| Symptom | Meaning | Recovery |
|---|---|---|
| `cannot cross v3_to_v2` and `is not a valid zstd, blosc or crc32c codec` (exit 2) | A codec has no parameters. | Write the parameters, for example `--codec zstd:level=3`. |
| `cannot cross v3_to_v2` and `it is sharded` (exit 2) | The layout has shards. A v2 array has no shards. | Add `--shards none`. |
| `found the output unequal to its source` and `The fill of '…' differs in its bytes: 0 and null` (exit 1) | The source is a Zarr v2 store with an integer array that has a non-null fill. | Leave out `--zarr-format 2`. The output is then a Zarr v3 product. |

The other refusals are in [Prepare A Source For A Rechunk](rechunk/prepare-a-source.md#failure-recovery) and [Plan And Run A Rechunk](rechunk/plan-and-run.md#failure-recovery).

## What's Next

- **Task:** [Plan And Run A Rechunk](rechunk/plan-and-run.md) changes the layout and keeps Zarr v3.
- **Task:** [Compare Two Zarr Stores Bit For Bit](compare-strict.md) proves that two stores hold the same values.
- **Task:** [Run The Zarr v2 To v3 Upgrade](upgrade/run.md) converts a Zarr v2 store in place.

