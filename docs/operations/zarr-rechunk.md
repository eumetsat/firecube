# Rechunk A Zarr Product

## Purpose

Copy a Zarr product into a new product with another chunk size, shard size,
codec chain or chunk key encoding, with `firecube zarr rechunk`. The command
can also export the copy as Zarr v2. The source stays as it is. The command
proves that the copy equals the source bit for bit.

The copy is a new product at a new URI. The command has no option that replaces
the source. This page assumes a product on `file://` or `s3://` storage.

`--target` names the existing product, the source. `--output` names the new
product, the output.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Stop every writer of the source. The exclusive maintenance claim does not stop a
  process that already writes. See
  [Maintenance Operations](maintenance/index.md#prerequisites).
- Choose an `--output` URI that does not exist, on the same storage as the source.
  The output must not lie inside the source, and the source must not lie inside
  the output.
- Choose an output that lies outside every existing product. An output inside
  another product changes the documents of that product and invalidates it as a
  source. Firecube refuses such an output and exits 2 before it writes.
- A symlink to the whole tree of the source is a valid source. Firecube follows
  the symlinks of a local path and compares the real paths. It refuses an output
  or scratch location whose real path lies inside the source or inside another
  product, or holds the source. The message shows the real path.
- For an `s3://` product, configure credentials as in
  [Configure S3 Access](s3-access.md).

The source must record a product label. The source must also have a pin. A pin
is a metadata snapshot with an inventory, or a pinned release. Steps 1 and 2 of
the procedure create both the label and the pin.

## The Source Gate

The copy takes time. A writer outside Firecube can change an object of the
source during that time. The pin is the reference that detects such a change.

Two things pin a source:

- A snapshot taken with `firecube snapshot take --inventory`. The inventory
  records the size and the sha256 digest of every object. After the copy, the
  command hashes the source again and compares it with the inventory. This costs
  one extra read of the source. See
  [Take A Snapshot With An Inventory](maintenance/snapshot.md#take-a-snapshot-with-an-inventory).
- A pinned release, made with `firecube release create --retain-versions`. It
  records the version identifier of every object on a versioned S3 bucket. Every
  payload read during the copy names the recorded version. The checks of the
  metadata documents before and after the copy read the live source. The
  verification of the output also reads the live source.

A release is not needed. A release that copies the product with `--output`, to
a ZIP file or to a Zarr store, does not pin the source.

The command picks the pin in this way:

- The pin with the newest snapshot pins the source.
- A newer snapshot without an inventory does not remove an older pin.
- If the live metadata documents differ from the documents of the pin, the
  command refuses and exits 1. Take a new snapshot with `--inventory`.
- If the source has no pin, the command refuses and exits 2. The message names
  `firecube snapshot take --inventory`.

If the check after the copy fails, the command writes no completeness record and
exits 1.

## What The Command Does

The command runs these steps, in this order:

1. It refuses a source that has no label, no pin or changed metadata since its
   pin.
2. It plans the layout of every array and checks the plan against the memory
   budget.
3. It takes the exclusive maintenance claim of the source and of the output.
4. It writes a journal of the plan in the output, before the first chunk.
5. It writes the chunks, then every array and group document, the root last.
6. It compares the whole output with the source bit for bit.
7. It checks the source against its pin.
8. It takes a snapshot of the output and writes the completeness record last.

The run is one run in one process. A rechunk takes no `--write-mode`.

## Procedure

The example copies a small product, `MY_PRODUCT`, into chunks of 4 time steps.
The array `temperature` has the shape 8 by 6 by 6 and chunks of 2 by 3 by 3.

1. If the source records no label, adopt it. See
   [Adopt A Foreign Store](maintenance/adopt-a-foreign-store.md):

   ```bash
   firecube adopt \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --product-name MY_PRODUCT \
     --yes-i-really-mean-it
   ```

   Example output. The run id varies:

   ```text
   adopted the store as product MY_PRODUCT (run adopt-d7f163ea-94d6-4153-90e9-691dcad5623c, Zarr format 3)
   ```

2. Take a snapshot that records the digest of every object. See
   [Take A Snapshot With An Inventory](maintenance/snapshot.md#take-a-snapshot-with-an-inventory):

   ```bash
   firecube snapshot take \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --inventory
   ```

   On a versioned S3 bucket, you can create a pinned release instead. Use
   `release create --retain-versions` with `--storage-driver fsspec`. See
   [Retain As Object Versions](maintenance/create-a-release.md#retain-as-object-versions).

3. Preview the copy. A dry run writes nothing, takes no claim and creates no
   output:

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

   The dry run reads the pin and the metadata. It refuses a source without a
   pin and a layout that the plan cannot build. It does not hash the source.

4. Run the copy:

   ```bash
   firecube zarr rechunk \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --output "file:///data/products/MY_PRODUCT_SERIES.zarr" \
     --chunks time=4,lat=3,lon=3
   ```

   The command prints the same plan lines, then these lines. The run id, the
   snapshot and the record path vary:

   ```text
   copied array temperature: 8 units, direct_pull
   wrote 2 of 2 documents, the root last
   verified: the output equals the source bit for bit on 1 arrays
   verified: the source matches snapshot f29c21c4dd125dbba7de80189bf02506e7e381a7d279bc253a29a9aa90be6ea8
   after snapshot ef87faf3575610c91735ed83d5c8d9b7663cd7f9e5eddd7cf5aeb27fd2be9d66
   completeness record .firecube/runs/rechunked-6b7b0bea-0621-4dad-8383-9c3f2909d978/plan.json
   rechunked MY_PRODUCT into file:///data/products/MY_PRODUCT_SERIES.zarr in run rechunk-6b7b0bea-0621-4dad-8383-9c3f2909d978
   ```

5. Check the result. `firecube zarr compare --strict` proves that the values
   are bit-identical. Only the layout differs:

   ```bash
   firecube zarr compare --strict \
     file:///data/products/MY_PRODUCT.zarr \
     file:///data/products/MY_PRODUCT_SERIES.zarr
   ```

   ```text
   WARNING: layout differences only (values are bit-identical).
   layout temperature: chunks (2, 3, 3) != (4, 3, 3)
   ```

   The command exits 0. See [Compare Zarr Stores](zarr-compare.md).

The line `verified: the source matches snapshot …` shows that the source did not
change during the copy.

If you run the same command again, the output already holds the copy. The
command reports it, exits 0 and writes nothing:

```text
output file:///data/products/MY_PRODUCT_SERIES.zarr already holds this copy
```

The JSON result of a real run has the outcome `rechunked`. This second run has
the outcome `already-complete`. The dry run has the outcome `dry-run`.

## Choose The Layout

Each layout option applies to every array of the product. An option that you
omit keeps the layout that each array has, except `--chunk-key-encoding`.

- `--chunks time=4,lat=3,lon=3` sets the chunk size. Name every dimension of
  every array. A missing dimension is a plan refusal. A size is a count, `full`
  (or `-1`) for the whole extent, or hours such as `24h`. Hours work only on a
  regular time axis that Firecube describes.
- `--shards time=8,lat=6,lon=6` sets the shard size. Each size must be a
  multiple of its chunk size. `--shards none` writes unsharded arrays.
- `--codec zstd:level=3` sets the codecs that follow the little-endian `bytes`
  codec. The options are `zstd`, `blosc` and `crc32c`. Repeat the option for a
  chain. `bytes` alone stores raw values. On a sharded array, the chain
  applies to the chunks inside each shard.
- If you omit `--codec`, each array keeps its codecs. This includes the codecs
  that follow `sharding_indexed` in the array document, for example an outer
  `crc32c`. Only `zstd`, `blosc` and `crc32c` can follow `sharding_indexed`.
  Any other codec there exits 2.
- If you give `--codec`, the chain replaces all stored codecs.   The chain drops the codecs after
  `sharding_indexed`. To keep an outer `crc32c`, repeat it:
  `--codec zstd:level=3 --codec crc32c`. On a sharded array, the repeated
  `crc32c` is then a codec of the inner chunks.
- If the source has codecs after `sharding_indexed`, `--shards none` exits 2.
  Add `--codec` to declare the chain, or keep the shards.
- `--chunk-key-encoding default` or `v2` sets the key of each chunk. Add a
  separator with `default:/` or `v2:.`. If you omit the option, the output uses
  `default` with `/`. The output does not keep the encoding of the source.
- `--zarr-format 2` exports the copy as Zarr v2. See
  [Export A Zarr v2 Store](#export-a-zarr-v2-store).

Hours need a time axis that the resolved-index record of the source describes as
`regular_time` with a cadence. If the source has no such record, the plan refuses
and asks for a step count. The command exits 2:

```text
Error: Array 'count': 24 hours of chunks on 'time' need a regular, described time axis; give a step count instead. Array 'temp': 24 hours of chunks on 'time' need a regular, described time axis; give a step count instead.
```

## Export A Zarr v2 Store

Add `--zarr-format 2` to write the copy as Zarr v2. Use it on a Zarr v3 source
only. The output holds v2 documents only. It has no `zarr.json`. The root has a
consolidated `.zmetadata`.

A v2 source that you export with `--zarr-format 2` can fail. Firecube does not
support this case for an integer array with a non-null fill, for example 0. The
copy finishes, then the verification exits 1 and writes no completeness record:

```text
Error: Rechunk run rechunk-1c12c416-0f7b-4744-8dd8-4a83532ec5b9 found the output unequal to its source or the source unequal to its pin, and wrote no completeness record. The fill of 'count' differs in its bytes: 0 and null.
```

To change the layout of a v2 source, leave out `--zarr-format 2`. The output
then is a Zarr v3 product.

The export has these rules:

- The command refuses a sharded layout. Add `--shards none`, or leave the shards
  out when the source has none.
- Every codec needs its parameters. Write `--codec zstd:level=3`. The command
  refuses a bare `--codec zstd`.
- The `.zarray` of an integer array records `fill_value: null`. Firecube
  therefore writes every chunk of an integer array, including the chunks that the
  source leaves absent. A v2 source array with a null fill and a missing chunk is
  refused.
- A time-valued int64 array with a NaT fill keeps its fill.
- A crc32c codec becomes a filter. A zarr-python 2.18 reader needs the `crc32c`
  package to read such chunks.

Example for the product above. The command refuses a codec without its
parameters before it writes anything:

```text
Error: Zarr array 'temperature' cannot cross v3_to_v2: codec {"configuration": {}, "name": "zstd"} is not a valid zstd, blosc or crc32c codec.
```

The command exits 2. With `--codec zstd:level=3`, the output holds these
documents and one chunk file for each chunk:

```text
.zattrs
.zgroup
.zmetadata
temperature/.zarray
temperature/.zattrs
temperature/0.0.0
```

The `.zarray` of the array records the codec with all its parameters:

```json
"compressor": {"id": "zstd", "level": 3, "checksum": false}
```

## Set Workers And Memory

`--workers N` sets the number of writer threads. The default is 4. The command
splits the output into units, which are shards or, for an unsharded array,
chunks. Unit `k` of an array belongs to worker `k` modulo `N`. No two workers
write one unit. Any worker count writes the same bytes.

`--memory-budget` is the figure that the plan keeps below. The default is
`2GiB`. Give a size such as `512MiB`, `8GiB` or `1000000`. The plan counts the
encode buffers of the output and one decoded source chunk for each writer. The plan
does not count the read buffers of the store library on the source side. The
figure is a plan figure and not a limit on the process. The dry run prints the
same note:

```text
expected RSS: plan figure; source-side read buffers of the store library are not included
```

If the budget is too small for the number of workers, the command refuses before
it writes anything and exits 2:

```text
Error: Array 'temperature' needs at least 2844 bytes of buffers with 4 workers; --memory-budget is 10.
```

If the layout needs more memory than the budget allows for a direct copy, the
plan reads the source in bands. If a band does not fit either, the plan copies
the source in two stages. A two-stage copy writes an uncompressed scratch array
and reads it back. The plan line names the strategy of each array and its
scratch size, as `two_stage` and `scratch 1152 bytes`.

The scratch location is `<output URI>.rechunk-scratch`, on the storage of the
source. Each run keeps its scratch below its run id. The command removes the
scratch objects when the copy of the array ends. A scratch location cannot lie
inside the source, the output or any other product. It cannot hold the source.
A resume checks the scratch location that the journal records in the same way.
The command has no option that sets the scratch location. A resumed copy uses
the location that the journal saved.

## Resume After An Interrupt

The output records a journal of the plan before the first chunk. A rerun of the
same command carries on from the journal. The rerun uses the same source, the
same pin, the same layout, the same `--workers` and the same
`--memory-budget`. The pin is the one that the journal recorded, if the source
still has it. A newer snapshot with an inventory does not change it.

If you press Ctrl-C while the command works, it exits 130. It records the run as
`failed` and releases its claims. An interrupt during the final release can
leave the run `complete` with exit 130. Read the status of the run with
`chunks runs list` and the claims with `chunks claims list`. If the run is
`failed`, run the same command again. Steps 2 and 3 are not needed.

1. If the command stopped with an error, read the message and fix the cause.
2. If a kill stopped the process, list the runs of the output:

   ```bash
   firecube chunks runs list --target "file:///data/products/MY_PRODUCT_SERIES.zarr"
   ```

   ```text
   Run ID                               Status     State    Parts Events
   --------------------------------------------------------------------------------
   rechunk-51ea4407-e42e-4c73-9d0c-6b626939aa80 started    active   1     1
   ```

3. Make sure that no process of the run still runs. A hard kill leaves the
   exclusive claim on the source and on the output. Clear both:

   ```bash
   firecube chunks claims clear \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --domain MY_PRODUCT:maintenance:exclusive \
     --force --yes-i-really-mean-it
   firecube chunks claims clear \
     --target "file:///data/products/MY_PRODUCT_SERIES.zarr" \
     --domain MY_PRODUCT:maintenance:exclusive \
     --force --yes-i-really-mean-it
   ```

   The domain is the label of the source, followed by `:maintenance:exclusive`.
   The output uses the same domain unless you gave `--product-name`.

4. Run the same `firecube zarr rechunk` command again.

A run in the status `started` resumes under its own run id:

```text
resuming the plan of rechunk run rechunk-51ea4407-e42e-4c73-9d0c-6b626939aa80
copied array v: 2048 units, band_pull
wrote 2 of 2 documents, the root last
verified: the output equals the source bit for bit on 1 arrays
verified: the source matches snapshot f29c21c4dd125dbba7de80189bf02506e7e381a7d279bc253a29a9aa90be6ea8
```

Before the documents, the resumed run removes the write temporaries that the
kill left in a local output. If a file named like a write temporary remains, the
run fails and writes no record.

A run in the status `failed` or `abandoned` continues under a new run id. The new
run records the old one in `resumed_from`. To release the claims of such a run,
use `chunks runs abandon` on the output, then clear the claim on the source:

```bash
firecube chunks runs abandon \
  --target "file:///data/products/MY_PRODUCT_SERIES.zarr" \
  --run-id <run-id> \
  --reason "rechunk killed" \
  --yes-i-really-mean-it
```

The command releases the claims of the output and keeps a failed run `failed`.
A run in the status `started` becomes `abandoned`. A failed run normally holds
no claim, because the command releases both claims when it stops with an error.
See [Recover Runs And Claims](chunk-manager/recover.md).

These rules apply to an output that exists:

- If the output holds the complete copy of this source and layout, the command
  reports `already-complete` and exits 0.
- If the output holds another layout, another source or another pin, the
  command refuses and exits 1.
- If you change `--workers` or `--memory-budget`, the command refuses and exits
  1. Resume with the values of the first run.
- If the output holds objects and no journal, the command refuses and exits 1.

## Completeness Record

The command writes the completeness record last, in the journal of the output
at `.firecube/runs/rechunked-<run id>/plan.json`. The record holds the layout
digest, the source and the digest of every Zarr document. An output without a
matching record is not a finished copy.

The command refuses such an output as a source of a new rechunk:

```text
Error: The source file:///data/products/MY_PRODUCT_SERIES.zarr was written by a rechunk that holds no completeness record matching its documents: the copy stopped before it verified, or its documents changed since. Run the rechunk that writes it again.
```

Two cases cause this refusal. In the first case, the copy stopped before it
verified. In the second case, the documents of the output changed after the copy.
An ingest into the output changes its documents. Firecube then refuses the
output as a source. Rechunk the original source again into a new output.

A finished copy that you did not change is a valid source. Pin the copy first, as
for any other source: run `firecube snapshot take --inventory` on it.

After a completed `zarr upgrade` of the copy, the record still matches. Firecube
applies each completed upgrade to the documents of the record and compares the
result with the live documents. An upgrade applies only if the documents that it
replaced hold the digests that it recorded. A copy that you edited before the
upgrade does not match.

A v2 export records `zarr_format` 2 in its completeness record. If the export
holds v3 documents, Firecube accepts it as a source only after a completed
`zarr upgrade` that explains the change of format.

## Options

The options are those of `firecube zarr rechunk --help`, in the order it prints them.

| Option | Meaning |
|---|---|
| `-t, --target TEXT` | The URI of the existing product, the source (`file:///abs/path` or `s3://bucket/key`). Required. |
| `--output TEXT` | The URI of the new product, on the storage of `--target`. It must not exist, unless it holds an unfinished rechunk to resume. Required. |
| `--storage-type [local\|s3]` | The storage class. Firecube infers it from the URI scheme when you omit it. |
| `--storage-anonymous` | Use anonymous access for public S3 buckets. |
| `--storage-driver [fsspec\|obstore]` | The storage backend driver. |
| `-f, --format [table\|json]` | The output format. The default is `table`. |
| `--chunks DIM=SIZE,...` | The chunk size per dimension name for every array. Omitted: each array keeps its chunks. |
| `--shards DIM=SIZE,...\|none` | The shard size per dimension name, or `none` for unsharded arrays. Omitted: each array keeps its shards. |
| `--codec NAME[:KEY=VALUE,...]` | A codec after the `bytes` codec: `zstd`, `blosc` or `crc32c`, in the order given. Repeat for a chain. The chain replaces all stored codecs, those after `sharding_indexed` included. Omitted: each array keeps its codecs, those after `sharding_indexed` included. |
| `--chunk-key-encoding default\|v2[:SEP]` | The chunk key encoding of every array. Omitted: `default` with `/`. |
| `--zarr-format [2\|3]` | The format of the output, 2 or 3. The default is 3. A v2 export has no shards and needs every codec parameter stated. |
| `--memory-budget TEXT` | The bytes that the plan lets all writers hold together. The default is `2GiB`. |
| `--workers INTEGER` | The writer threads. The default is 4. The minimum is 1. |
| `--product-name TEXT` | The label of the output. Omitted: the output takes the label of the source. |
| `--dry-run` | Show what would happen without making any changes. |

The command takes no `--write-mode` and no `--yes-i-really-mean-it`. The output
inherits the label of the source. Use `--product-name` to record another label.
The command takes no `-i/--input-data`.

With `--format json`, the command prints one JSON object on stdout and sends the
progress lines to stderr. The object has the keys `outcome`, `run_id`,
`resumed_from`, `output`, `product`, `source_release`, `source_snapshot`,
`guarantee`, `layout_digest`, `after_snapshot`, `completeness_record` and
`plan`. `source_snapshot` is the snapshot of the pin. `guarantee` is `inventory`
when a snapshot pins the source, and `versions` when a pinned release pins it.
`source_release` is an empty string when a snapshot pins the source.

## Failure Recovery

Every refusal before the first write leaves the source and the output as they
were.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `records no product label. Record one with firecube adopt` | 2 | The source records no label. | Run `firecube adopt`. Run the rechunk again. |
| `cannot be read under a stated guarantee: it has no metadata snapshot with an inventory and no pinned release.` | 2 | The source has no pin. A release that copies the product does not pin. | Run `firecube snapshot take --inventory`. Run the rechunk again. |
| `the storage driver … cannot read an object by version` | 1 | The newest pin is a release that holds object versions, and the driver is `obstore`. | Use `--storage-driver fsspec`, or run `firecube snapshot take --inventory`. |
| `The metadata of … changed since its snapshot` or `… since its release` | 1 | A metadata document of the source differs from the pin. | Run `firecube snapshot take --inventory`. Run the rechunk again. |
| `The output … exists and …` | 1 | The output holds another copy, another layout, other values of `--workers` or `--memory-budget`, or objects with no journal. | Choose a new `--output`. Or run the first command again. |
| `The output … lies inside the source …` | 2 | The output and the source overlap. Firecube compares a local path by its real path. | Choose an output beside the source. |
| `The output … lies inside the product …` | 2 | The output lies inside another product. The message shows `(real path …)` when a symlink leads elsewhere. | Choose an output outside every product. |
| `The scratch location … lies inside the product …` | 2 | The scratch location lies inside a product. A fresh copy derives it from the output. A resume reads it from the journal. | The command derives the scratch location from the output and has no option to change it. For a fresh copy, choose a new output whose scratch location is safe. For a resume, restore a safe saved location, or start a new copy at a new output. |
| `The scratch location … holds the source …` | 2 | The scratch location contains the source. | Use the same recovery as the row above. |
| `The location … cannot be resolved` | 2 | Firecube cannot resolve the local path, for example because of a symlink loop. | Fix the path. |
| `Permission denied` or a transport error | 4 | The check for an enclosing product cannot read a label record. Only a missing record counts as no product. The command stops before it writes. The `obstore` driver exits 70 in this case. | Fix the credentials or the connection. Run the command again. |
| A storage error, such as a full disk or a read-only store | 4 | The storage failed a read or a write during the copy. The command records a started run as `failed`. | Fix the storage. Run the same command again. |
| `Array '…': the chunks declare no size for dimensions …` | 2 | `--chunks` names too few dimensions. | Name every dimension. |
| `each shard must be a multiple of its chunk` | 2 | A shard size is not a multiple of its chunk size. | Change `--shards` or `--chunks`. |
| `Array '…' keeps its stored codecs, but its codecs … after sharding_indexed need shards; declare the codecs or keep shards.` | 2 | `--shards none` meets a source with codecs after `sharding_indexed`, for example `crc32c`. The same holds with `--zarr-format 2`. The command writes nothing. | Remove `--shards none`. Or add `--codec` to declare the chain, for example `--codec crc32c`. |
| `Array '…': codecs … after sharding_indexed are outside zstd, blosc and crc32c.` | 2 | A codec after `sharding_indexed`, such as `gzip`, is none of the three that rechunk can keep. This holds when you omit `--codec`. The command writes nothing. | Declare the chain with `--codec`, for example `--codec zstd:level=3`. The chain replaces the `gzip` codec. |
| `needs at least … bytes of buffers with … workers` | 2 | The budget is too small for the plan. | Raise `--memory-budget` or lower `--workers`. |
| `cannot cross v3_to_v2` | 2 | A v2 export meets a shard, a codec without parameters or another node that has no v2 form. | Change the layout options. See [Export A Zarr v2 Store](#export-a-zarr-v2-store). |
| `was written by a rechunk that holds no completeness record matching its documents` | 1 | The source is a copy that is not finished or changed after the copy. | Run the rechunk that wrote it again. |
| `found the output unequal to its source or the source unequal to its pin` | 1 | The comparison or the source check found a difference. The command wrote no record. | Read the listed differences. Restore the changed objects. Choose a new output. |
| `Cannot run zarr_rechunk for product …: active write claim(s) exist: …:maintenance:exclusive (owner=…)` | 1 | A run holds the claim, or a kill left it. The dry run refuses the same way. The message ends with the `chunks claims clear` command or the `chunks runs abandon` command that removes the block. | Follow [Resume After An Interrupt](#resume-after-an-interrupt). |
| `Cannot run zarr_rechunk for product …: non-terminal or unreadable run(s) exist` | 1 | A started run or a damaged run of the product blocks the rechunk. `--status started` does not list a damaged run. | Run the `chunks runs abandon` command that the message prints. Run the rechunk again. |
| `Aborted!` | 130 | You pressed Ctrl-C. During the work, the command records the run as `failed` and releases its claim. An interrupt during the final release can leave the run `complete`. | Read the status with `chunks runs list` and the claims with `chunks claims list`. If the run is `failed`, run the same command again. See [Resume After An Interrupt](#resume-after-an-interrupt). |
| `Zstd decompression error` | 70 | A chunk of the source cannot be read. | Restore the chunk. The run is `failed`. Run the rechunk again. |

A message that starts with `found the output unequal` ends with one sentence for each
difference. Example:

```text
Error: Rechunk run rechunk-837fee78-b62d-4bff-9b5e-de716543efc1 found the output unequal to its source or the source unequal to its pin, and wrote no completeness record. The source object 'sparse/c/0/0' changed since snapshot f29c21c4dd125dbba7de80189bf02506e7e381a7d279bc253a29a9aa90be6ea8. Run firecube snapshot take --target file:///data/products/MY_PRODUCT.zarr --inventory for the source as it is, then rechunk again.
```

The output of a failed check holds the data of a copy but no record. Firecube
refuses it as a source. Remove the output or choose a new one.

## Operational Notes

### Limits

- A pinned release, made with `--retain-versions`, needs the `fsspec` storage
  driver. The `obstore` driver cannot read an object by version, and the command
  refuses it and names the driver. Use a snapshot with an inventory with
  `obstore`.
- A product with an array at the root has no root group. `adopt` refuses
  it, so such a product cannot be a source.
- The `obstore` driver keeps staging files inside `.firecube/` of the output.
  It also keeps them in the scratch directory of a two-stage copy. A hard kill
  leaves these files, and the cleanup on resume does not remove them.
- The `obstore` driver removes no directory, so a local scratch location keeps
  empty directories after a two-stage copy.
- The copy reads the whole source. Plan the run time by the size of the source.
  The inventory check reads it once more.

## See Also

- [Snapshot Metadata](maintenance/snapshot.md)
- [Create A Release](maintenance/create-a-release.md)
- [Adopt A Foreign Store](maintenance/adopt-a-foreign-store.md)
- [Upgrade A Zarr v2 Store To v3](zarr-upgrade.md)
- [Refresh The Consolidated Metadata Of A Zarr Product](zarr-metadata-consolidate.md)
- [Compare Zarr Stores](zarr-compare.md)
- [Recover Runs And Claims](chunk-manager/recover.md)
