# Plan And Run A Rechunk

Operators use this page to preview and run `firecube zarr rechunk`. After it, the output holds a verified copy of the source in the new layout. You can read the result of the run as text or as JSON.

The source must be ready and the layout chosen. See [Prepare A Source For A Rechunk](prepare-a-source.md) and [Choose The Layout Of A Rechunk](choose-a-layout.md).

The example copies a small product, `MY_PRODUCT`, into chunks of 4 time steps. The array `temperature` has the shape 8 by 6 by 6 and chunks of 2 by 3 by 3.

## Preview The Plan

Add `--dry-run` to the command. A dry run writes nothing, takes no claim and creates no output:

```bash
firecube zarr rechunk \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --output "file:///data/products/MY_PRODUCT_SERIES.zarr" \
  --chunks time=4,lat=3,lon=3 \
  --dry-run
```

Expected output. The snapshot and the layout digest vary:

```text
memory budget 2147483648 bytes, 4 workers
source file:///data/products/MY_PRODUCT.zarr at snapshot f29c21c4dd125dbba7de80189bf02506e7e381a7d279bc253a29a9aa90be6ea8, held by its inventory; 1 arrays, layout sha256:8e16c9726b24419b91da1337d5162a0b3dccd1d7f53f26a678e6d1ca42761d5d; 4 workers
array temperature: direct_pull, 8 units of [4, 3, 3], band [4, 3, 3], 16 decodes (1.00 per source chunk), expected RSS 2844 bytes, scratch 0 bytes
plan: 4 workers, memory budget 2147483648 bytes, expected RSS 2844 bytes, scratch 0 bytes, 16 decodes (1.00 per source chunk), bytes read unknown, layout sha256:8e16c9726b24419b91da1337d5162a0b3dccd1d7f53f26a678e6d1ca42761d5d
expected RSS: plan figure; source-side read buffers of the store library are not included
would create the output; nothing is written
```

The dry run reads the pin and the metadata. It refuses a source without a pin and a layout that the plan cannot build. It does not hash the source.

## Read The Plan

Each `array` line names the strategy for one array. The strategy is `direct_pull`, `band_pull` or `two_stage`. The plan picks the strategy that moves the fewest bytes. It counts the decoded source bytes and the scratch bytes.

- `units` is the number of shards, or of chunks for an unsharded array. Each unit is written by one worker.
- `decodes` is the number of source chunks that the copy decodes. `1.00 per source chunk` means that the copy decodes each source chunk once.
- `expected RSS` is the memory that the plan counts.
- `scratch` is the size of the scratch array of a two-stage copy.

`bytes read unknown` is always printed. The plan does not estimate the bytes read. See [What A Rechunk Does And What It Costs](../../../concepts/zarr-products/rechunk.md) for what each strategy reads.

## Set Workers And Memory

`--workers N` sets the number of writer threads. The default is 4. Unit `k` of an array belongs to worker `k` modulo `N`. No two workers write one unit. Any worker count writes the same bytes.

`--memory-budget` is the figure that the plan keeps below. The default is `2GiB`. Give a size such as `512MiB`, `8GiB` or `1000000`. The figure is a plan figure and not a limit on the process. The plan does not count the read buffers of the store library on the source side.

The plan costs each strategy that fits the budget and picks the lowest cost. A change of the budget can therefore change the strategy. See [How The Plan Chooses](../../../concepts/zarr-products/rechunk.md#how-the-plan-chooses). A two-stage copy writes an uncompressed scratch array and reads it back. The plan line shows the size as `scratch 320000000 bytes`.

Run the dry run again after each change of `--workers` or `--memory-budget`. If you resume a copy later, use the values of the first run. See [Resume A Rechunk](resume.md).

## Run The Copy

Remove `--dry-run`:

```bash
firecube zarr rechunk \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --output "file:///data/products/MY_PRODUCT_SERIES.zarr" \
  --chunks time=4,lat=3,lon=3
```

The command prints the same plan lines, then these lines. The run id, the snapshot and the record path vary:

```text
copied array temperature: 8 units, direct_pull
wrote 2 of 2 documents, the root last
verified: the output equals the source bit for bit on 1 arrays
verified: the source matches snapshot f29c21c4dd125dbba7de80189bf02506e7e381a7d279bc253a29a9aa90be6ea8
after snapshot ef87faf3575610c91735ed83d5c8d9b7663cd7f9e5eddd7cf5aeb27fd2be9d66
completeness record .firecube/runs/rechunked-6b7b0bea-0621-4dad-8383-9c3f2909d978/plan.json
rechunked MY_PRODUCT into file:///data/products/MY_PRODUCT_SERIES.zarr in run rechunk-6b7b0bea-0621-4dad-8383-9c3f2909d978
```

The line `verified: the source matches snapshot …` shows that the source did not change during the copy. The line `completeness record …` shows that the copy is finished. See [Verify A Rechunked Product](verify.md).

## Run The Command Again

If the output already holds the copy, the command reports it, exits 0 and writes nothing:

```text
output file:///data/products/MY_PRODUCT_SERIES.zarr already holds this copy
```

## Read The Result As JSON

Add `--format json` to print one JSON object on stdout. The progress lines go to stderr.

The object has these keys: `outcome`, `run_id`, `resumed_from`, `output`, `product`, `source_release`, `source_snapshot`, `guarantee`, `layout_digest`, `after_snapshot`, `completeness_record` and `plan`.

- `outcome` is `rechunked` for a real run, `already-complete` for a second run and `dry-run` for a dry run.
- `source_snapshot` is the snapshot of the pin.
- `guarantee` is `inventory` when a snapshot pins the source. It is `versions` when a pinned release pins it.
- `source_release` is an empty string when a snapshot pins the source.
- `plan` holds the plan of each array, with its strategy, `decodes`, `expected_rss` and `scratch_bytes`.

## Options

[`firecube zarr rechunk`](../../../reference/cli.md#firecube-zarr-rechunk) lists every option with its default. The command requires `--target` and `--output`. It takes no `--write-mode`, no `--yes-i-really-mean-it` and no `-i/--input-data`.

## Failure Recovery

Every refusal before the first write leaves the source and the output as they were.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `needs at least … bytes of buffers with … workers` | 2 | The budget is too small for the plan. | Raise `--memory-budget` or lower `--workers`. |
| A storage error, such as a full disk or a read-only store | 4 | The storage failed a read or a write during the copy. The command records a started run as `failed`. | Fix the storage. Run the same command again. |
| `Zstd decompression error` | 70 | A chunk of the source cannot be read. The run is `failed`. | Restore the chunk. Run the rechunk again. |

For a claim that blocks the command, see [Resume A Rechunk](resume.md#failure-recovery). For a failed comparison, see [Verify A Rechunked Product](verify.md#failure-recovery).

## Next Steps

- **[Verify A Rechunked Product](verify.md)** — compare the output with the source and reuse it
- **[Resume A Rechunk](resume.md)** — finish a copy that stopped
- **[Choose The Layout Of A Rechunk](choose-a-layout.md)** — change the layout options
- **[What A Rechunk Does And What It Costs](../../../concepts/zarr-products/rechunk.md)** — what each strategy reads
