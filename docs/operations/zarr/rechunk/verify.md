# Verify A Rechunked Product

Operators use this task to prove that the output of `firecube zarr rechunk` holds the values of the source. After it, you know the run is complete, and you can use the copy as a source.

## Before You Begin

- Run the rechunk to its end. The last line reads `rechunked … in run …`. See [Plan And Run A Rechunk](plan-and-run.md).

The examples run in the directory of the learning path. The source is `out/quickstart_plugin_out.zarr`, and the output is `out/series.zarr`. On S3, substitute your target URI.

## Step 1: Read The Run Status

The command verifies the copy before it ends. It prints the line `verified: the output equals the source bit for bit` and the line `verified: the source matches snapshot …`. If a verification fails, the command writes no completeness record and exits 1.

List the runs of the output. The rechunk run has the status `complete`:

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/series.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    rechunk-69d01a86-5efb-447b-b224-91ecffca3d4e complete   active   2     2     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-rechunk-runs") }}

## Step 2: Compare The Output With The Source

`firecube zarr compare --strict` repeats the value comparison on your command. Only the layout differs:

```bash
firecube zarr compare --strict \
  "file://${PWD}/out/quickstart_plugin_out.zarr" \
  "file://${PWD}/out/series.zarr"
```

```text
WARNING: layout differences only (values are bit-identical).
layout default/firecube_timestamp_state: chunks (4,) != (2,)
layout default/firecube_timestamp_state: codecs ({'name': 'bytes'}, {'name': 'zstd', 'configuration': {'level': 0, 'checksum': False}}) != ({'configuration': {}, 'name': 'bytes'}, {'configuration': {'checksum': False, 'level': 0}, 'name': 'zstd'})
layout default/humidity_pct: chunks (4, 2, 3) != (2, 2, 3)
layout default/temperature_c: chunks (4, 2, 3) != (2, 2, 3)
layout default/timestamp: chunks (4,) != (2,)
```

The command exits 0. See [Compare Two Zarr Stores Bit For Bit](../compare-strict.md) for each kind of difference.

## Step 3: Find The Completeness Record

The command writes the completeness record last, to `.firecube/runs/rechunked-<uuid>/plan.json` of the output. The `<uuid>` is the part of the run id after `rechunk-`. List the runs directory:

```bash
ls out/series.zarr/.firecube/runs
```

```text
rechunk-69d01a86-5efb-447b-b224-91ecffca3d4e
rechunked-69d01a86-5efb-447b-b224-91ecffca3d4e
```

Read the record:

```bash
python -m json.tool out/series.zarr/.firecube/runs/rechunked-*/plan.json | head -40
```

```text
{
    "after_snapshot": "60bace8d5458b67ac440722812559d2749c238e63765d1945b6f38c2ee762109",
    "documents": {
        "default/firecube_timestamp_state/zarr.json": "sha256:31f09dbf1eeff8fbb3b53f1bdd44650a81db2d5061f66e363428815d2d06a577",
        "default/humidity_pct/zarr.json": "sha256:09d73ebe7f3f023bcd73a7c91c767b905607fa65774bbcd29c175f90bc79714f",
        "default/latitude/zarr.json": "sha256:8872513e82664c29dfc22c7ba662830030ab7bdec839348c69d4398815713a17",
        "default/longitude/zarr.json": "sha256:ca254820a59e3cb85d38b1ae75981fe155768d9a427e68f95d686c4b8361407f",
        "default/temperature_c/zarr.json": "sha256:09d73ebe7f3f023bcd73a7c91c767b905607fa65774bbcd29c175f90bc79714f",
        "default/timestamp/zarr.json": "sha256:e0f9471697466d168a551a12baa0903a1f70ddb393ffd91cd04ac64aa4919305",
        "default/zarr.json": "sha256:8183741169fe23d6dd42612a7ade6216af8d4588b41323b39910ddb93f12b1a8",
        "zarr.json": "sha256:36615682d5be9646729635067a75185212eb0c48d708ef06ad34c1f58dd587d2"
    },
    "kind": "zarr-rechunk-complete",
    "layout_digest": "sha256:b6f23e21779c71106bfc9a396e5c12aee6f4f82b65353b39fa5c95a6f54d98bb",
    "record_id": "rechunked-69d01a86-5efb-447b-b224-91ecffca3d4e",
    "run_id": "rechunk-69d01a86-5efb-447b-b224-91ecffca3d4e",
    "schema_version": "v1",
    "source": {
        "guarantee": "inventory",
        "label": "quickstart_plugin",
        "release": "",
        "snapshot": "3ad462059fffc8f5ffdc7b60958788eedfc467f8e866bbc6017c4a06820b23d3",
        "uri": "file:///tmp/firecube-docs/out/quickstart_plugin_out.zarr"
    }
}
```

The record holds the layout digest, the source, the digest of every Zarr document and the after snapshot. An output without a matching record is not a finished copy. See [The Equality Gate And The Completeness Record](../../../concepts/zarr-products/rechunk-gates.md#the-equality-gate-and-the-completeness-record).

## Step 4: Pin The Copy

A finished copy that you did not change is a valid source. The rechunk of a source needs a pin, so pin the copy:

=== "CLI"

    ```bash
    firecube snapshot take \
      --target "file://${PWD}/out/series.zarr" \
      --inventory
    ```

    ```text
    Snapshot:     772ea153e34e8b7a255e7d3808d911fac1e55ccef925d1e7af061790603998c6
    Parent:       60bace8d5458b67ac440722812559d2749c238e63765d1945b6f38c2ee762109
    Manifest:     f282bd7acd875270ce34b2a6176698b25f3ea5d180bf9e4776444ccd40eab6e0
    Taken:        2026-12-04T10:17:24+00:00
    Consistency:  observation
    Trigger:      cli
    Run:          -
    Inventory:    f695c2535f09062af62d434c9beff475b664746339e476cb034a0d779a37cea8
    ```

=== "Python"

    {{ python_example("ProductSnapshot.take", "pin-copy") }}

## Step 5: Preview A Rechunk Of The Copy

Run `firecube zarr rechunk` with the copy as `--target`. The example joins the two chunks of the time axis into one:

=== "CLI"

    ```bash
    firecube zarr rechunk \
      --target "file://${PWD}/out/series.zarr" \
      --output "file://${PWD}/out/series_whole.zarr" \
      --chunks timestamp=4,latitude=2,longitude=3 \
      --dry-run
    ```

    ```text
    memory budget 2147483648 bytes, 4 workers
    source file:///tmp/firecube-docs/out/series.zarr at snapshot cdf813e9e9bfed3a8b99899ba82db1ba4b3f28eb2ec29a2e1b75c2bdc85b639b, held by its inventory; 6 arrays, layout sha256:b34ebf057c8e591a7d93eaae8365bf8b656bc93bed5027a2dd71c1adc9532c0c; 4 workers
    array default/firecube_timestamp_state: direct_pull, 1 units of [4], band [4], 2 decodes (1.00 per source chunk), expected RSS 81 bytes, scratch 0 bytes
    array default/humidity_pct: direct_pull, 1 units of [4, 2, 3], band [4, 2, 3], 2 decodes (1.00 per source chunk), expected RSS 927 bytes, scratch 0 bytes
    array default/latitude: direct_pull, 1 units of [2], band [2], 1 decodes (1.00 per source chunk), expected RSS 143 bytes, scratch 0 bytes
    array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
    array default/temperature_c: direct_pull, 1 units of [4, 2, 3], band [4, 2, 3], 2 decodes (1.00 per source chunk), expected RSS 927 bytes, scratch 0 bytes
    array default/timestamp: direct_pull, 1 units of [4], band [4], 2 decodes (1.00 per source chunk), expected RSS 207 bytes, scratch 0 bytes
    plan: 4 workers, memory budget 2147483648 bytes, expected RSS 927 bytes, scratch 0 bytes, 10 decodes (1.00 per source chunk), bytes read unknown, layout sha256:b34ebf057c8e591a7d93eaae8365bf8b656bc93bed5027a2dd71c1adc9532c0c
    expected RSS: plan figure; source-side read buffers of the store library are not included
    would create the output; nothing is written
    ```

=== "Python"

    {{ python_example("ProductZarr.rechunk", "preview-copy") }}

If the documents of the copy changed after the run, the record no longer matches, and the copy is no source. An ingest into the copy changes its documents. A completed `zarr upgrade` of the copy keeps the record valid. A copy that you edited before the upgrade does not match.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `found the output unequal to its source or the source unequal to its pin` (exit 1) | The comparison or the verification of the source found a difference. The command wrote no record. | Read the listed differences. Restore the changed objects. Choose a new output. |
| `was written by a rechunk that holds no completeness record matching its documents` (exit 1) | The source is a copy that is not finished, or its documents changed after the copy. | Run the rechunk that wrote the copy again. |
| `cannot be read under a stated guarantee` (exit 2) | The copy has no pin. | Take a snapshot of the copy with `--inventory`. |
| An ingest into the rechunked output raises [`SchemaDriftError`][firecube.errors.SchemaDriftError] | The plugin declares chunks that differ from the stored chunks. A stored sharded array refuses a spec with `shards=None`. | Declare the new layout in the plugin. See [Configure Zarr Chunking](../../../guides/plugins/configure-zarr-chunking.md). |

The output of a failed verification holds the data of a copy and no record. Firecube refuses it as a source. Delete the output or choose a new one.

## What's Next

- **Task:** [Resume A Rechunk](resume.md) finishes a copy that stopped before the record.
- **Task:** [Compare Two Zarr Stores Bit For Bit](../compare-strict.md) reads each difference of a strict comparison.
- **Task:** [Run The Zarr v2 To v3 Upgrade](../upgrade/run.md) upgrades a Zarr v2 export in place.
- **Concept:** [Rechunk Gates](../../../concepts/zarr-products/rechunk-gates.md) explains the record and the gates.

