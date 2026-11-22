# Upgrade A Zarr v2 Store To v3

## Purpose

Convert a Zarr v2 store to Zarr v3 in place, with `firecube zarr upgrade`. The
result is an ordinary Zarr v3 product that the Firecube data writers accept.
This page assumes a store that Firecube did not write, or a v2 store that you
want to write to again.

The command writes metadata documents only. It never moves a chunk or rewrites
a chunk. To change the chunk layout, use `firecube zarr rechunk` instead.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Make sure that you can write to the store.
- Stop every writer of the store. The exclusive maintenance claim does not stop a
  process that already writes. See [Maintenance Operations](maintenance/index.md#prerequisites).
- For an `s3://` store, configure credentials as in
  [Configure S3 Access](s3-access.md).

The upgrade needs the product label in `.firecube/product.json`. A store that
Firecube did not write records no label. Step 1 records it.

## What The Command Does

The command runs these steps, in this order:

1. It takes the exclusive maintenance claim and a snapshot of the metadata.
2. It builds one `zarr.json` for each v2 node from the v2 documents.
3. It builds the consolidated image of the root `zarr.json` from `.zmetadata`.
   It does this only if the store has a root `.zmetadata`.
4. It writes a journal of the plan, then writes the `zarr.json` documents.
5. It compares the v2 view of the store with the v3 view. The comparison is
   bit for bit and reads the chunk values through both views.
6. It deletes every v2 document. The root documents go last.
7. It takes a second snapshot and records the run as complete.

The v3 documents use the v2 chunk key encoding. No chunk is moved. If the
comparison finds a difference, the command deletes the v3 documents it wrote.
The store is then a v2 store again.

A store holds v2 and v3 documents together only while an upgrade is unfinished.

## What The Data Writers Refuse

Every data writer refuses a store that holds v2 documents. This applies to a v2
store and to a store that holds both formats. The refusal exits 2 and comes
before any write. The message names `firecube zarr upgrade`. These commands are
data writers:

- `firecube ingest`, also with `--dry-run`
- `firecube zarr preallocate` and `firecube zarr slots`
- `firecube zarr multires` and `firecube zarr consolidate-time-coord`

Example for `firecube ingest` on a v2 store:

```text
Error: The Zarr store file:///data/products/MY_PRODUCT.zarr holds Zarr v2 metadata, for example .zgroup, and this command writes Zarr v3 stores only. Upgrade the store with firecube zarr upgrade first; it also finishes an upgrade that stopped part way.
```

Example for `firecube ingest` on a store that holds both formats:

```text
Error: The Zarr store file:///data/products/MY_PRODUCT.zarr holds both Zarr v3 and v2 metadata, for example zarr.json and .zgroup, and this command writes Zarr v3 stores only. Finish or re-run the interrupted firecube zarr upgrade; a store that no upgrade wrote keeps one format only, so remove the documents of the other first.
```

The commands `firecube adopt`, `firecube release create` and
`firecube snapshot take` still work on a v2 store. A refusal does not stop a
writer that already runs. Stop every writer of the product before the upgrade
and until it finishes.

## Procedure

The example uses a small v2 store that holds one array, `temperature`. The
array has 4 chunks and a consolidated `.zmetadata`.

1. Adopt the store. The command gives the store a control plane and records the
   label:

   ```bash
   firecube adopt \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --product-name MY_PRODUCT \
     --yes-i-really-mean-it
   ```

   Example output. The run id varies:

   ```text
   adopted the store as product MY_PRODUCT (run adopt-b39f6dba-d289-433b-9b3a-e426ff0c704d, Zarr format 2)
   Warning: the store of product MY_PRODUCT is Zarr format 2. Firecube cannot append to it, so ingest and preallocate do not support this store. Upgrade it to Zarr format 3 with firecube zarr upgrade before you ingest into it.
   ```

   See [Adopt A Foreign Store](maintenance/adopt-a-foreign-store.md) for the
   options of `adopt`.

2. Preview the upgrade. A dry run writes nothing and takes no claim:

   ```bash
   firecube zarr upgrade \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --dry-run
   ```

   Expected output:

   ```text
   write temperature/zarr.json
   write zarr.json
   delete temperature/.zattrs
   delete temperature/.zarray
   delete .zmetadata
   delete .zattrs
   delete .zgroup
   would write 2 v3 documents, compare the v2 and v3 views, then delete 5 v2 documents; nothing is written
   ```

   The preview checks the metadata and the presence of the chunks. It also checks
   the admission of the exclusive maintenance claim, as the real run does. If
   another claim, an unfinished run or a damaged run blocks the upgrade, the
   preview refuses and exits 1. The refusal names the claim or the run. It does
   not run the comparison. A real run can therefore still refuse a store that
   the preview accepts. See [Failure Recovery](#failure-recovery).

3. Run the upgrade:

   ```bash
   firecube zarr upgrade \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --yes-i-really-mean-it
   ```

   In a terminal, the command asks for confirmation. Off a terminal, the command
   exits 2 until you add `--yes-i-really-mean-it`.

   Example output. The run id and the snapshot identifiers vary:

   ```text
   before snapshot c29cd5e8dc9d6866dd0671378e46e7e63e034661b9e9cebfd654b9ca360e034b
   write temperature/zarr.json
   write zarr.json
   delete temperature/.zattrs
   delete temperature/.zarray
   delete .zmetadata
   delete .zattrs
   delete .zgroup
   wrote 2 of 2 v3 documents
   verified: the v2 and v3 views are equal on 1 arrays
   deleted 5 of 5 v2 documents
   after snapshot 0f1a644f6397993569d7fc32dd226029cdb12faea230601eceb4b7dd04384b31
   upgraded product MY_PRODUCT to Zarr v3 in run upgrade-27c220c5-bfff-499b-bdf8-aeb10fbcdc29
   ```

4. Check the result. List the documents of the store. Only `zarr.json`
   documents remain, and the chunks are unchanged:

   ```text
   MY_PRODUCT.zarr/zarr.json
   MY_PRODUCT.zarr/temperature/zarr.json
   MY_PRODUCT.zarr/temperature/0.0
   MY_PRODUCT.zarr/temperature/0.1
   MY_PRODUCT.zarr/temperature/1.0
   MY_PRODUCT.zarr/temperature/1.1
   ```

   The root `zarr.json` now holds the consolidated image. The run keeps two
   snapshots, `upgrade-before` and `upgrade-after`. See
   [Snapshot Metadata](maintenance/snapshot.md).

   1. List the snapshots to get their identifiers:

      ```bash
      firecube snapshot list --target "file:///data/products/MY_PRODUCT.zarr"
      ```

      ```text
      719ac67a990ac2c3aacb79d740e0c2c4dc7f062acad16e4f9f6df435675ba2c2  2026-11-09T00:06:26+00:00  coherent  upgrade-before  run=upgrade-23d9a285-f845-42e6-b8b7-46b6b25bab6f
      0d4c3a0d1591ce4fe5eb7d5acbf0bcfd40aad8e761515282db528cd4818707e7  2026-11-09T00:06:26+00:00  coherent  upgrade-after  run=upgrade-23d9a285-f845-42e6-b8b7-46b6b25bab6f
      ```

   2. Compare the two snapshots. Put the `upgrade-before` identifier first:

      ```bash
      firecube snapshot diff <id-before> <id-after> \
        --target "file:///data/products/MY_PRODUCT.zarr"
      ```

      ```text
      + temperature/zarr.json
      + zarr.json
      - .zattrs
      - .zgroup
      - .zmetadata
      - temperature/.zarray
      - temperature/.zattrs
      Nodes:
        Node: temperature
          physical: chunk_grid: (absent) -> {"configuration": {"chunk_shape": [2, 2]}, "name": "regular"}
          physical: dtype: "<f4" -> (absent)
      ```

      The output above is shortened. The identifiers, the times and the run id
      differ on every upgrade.

5. Run the command again. Check that nothing is left to do. The command
   exits 0 and writes nothing:

   ```text
   product MY_PRODUCT holds Zarr v3 metadata only; nothing to upgrade
   ```

## After The Upgrade

The upgrade builds the consolidated image of the root `zarr.json` only if the v2
root holds a `.zmetadata`. If the image exists, a later ingest that appends data
does not refresh it. The default reader of zarr-python and xarray then returns
the old shape. Run `firecube zarr metadata consolidate` after the ingest. See
[Refresh The Consolidated Metadata Of A Zarr Product](zarr-metadata-consolidate.md).

## Options

The options are exactly those of `firecube zarr upgrade --help`.

| Option | Meaning |
|---|---|
| `-t, --target TEXT` | The product URI. Required. |
| `--storage-type [local\|s3]` | The storage class. Firecube infers it from the URI scheme when you omit it. |
| `--storage-anonymous` | Use anonymous access for a public S3 bucket. |
| `--storage-driver [fsspec\|obstore]` | The storage backend driver. |
| `-f, --format [table\|json]` | The output format. The default is `table`. |
| `--dry-run` | Show what would happen and change nothing. |
| `--yes-i-really-mean-it` | Skip the confirmation prompt. Required off a terminal. |

The command takes no `--write-mode`.

With `--format json`, the command prints one JSON object on stdout and sends
the progress lines to stderr. The object has the keys `outcome`, `run_id`,
`resumed_from`, `before_snapshot`, `after_snapshot`, `created` and `deleted`.
`outcome` is `upgraded`, `already-v3` or `dry-run`. Example for the store above:

```json
{
  "after_snapshot": "74bc9033fa3a4fc73b475311d183ba8eefc9f415f59de990dd9b3532a4a640f0",
  "before_snapshot": "bfbc040469063d9f97bf76117015647feea75f5b2394aa37af389db48d10c32d",
  "created": [
    "temperature/zarr.json",
    "zarr.json"
  ],
  "deleted": [
    "temperature/.zattrs",
    "temperature/.zarray",
    ".zmetadata",
    ".zattrs",
    ".zgroup"
  ],
  "outcome": "upgraded",
  "resumed_from": null,
  "run_id": "upgrade-1fcc71a5-eab6-4c83-989b-600fadef6a5f"
}
```

## Resume After An Interrupt

If the command stops before it finishes, run the same command again. The
journal of the first run holds the plan. The rerun writes the v3 documents that
are missing and deletes the v2 documents that remain. It does not plan again.

While the run is unfinished, the store can hold both formats. This is the only
state in which a store holds both. Every data writer refuses such a store.
Do not start a writer outside Firecube until the rerun completes.

A crash can leave the exclusive maintenance claim in place. Handle the claim by
the status of the run:

1. List the runs of the store:

   ```bash
   firecube chunks runs list --target "file:///data/products/MY_PRODUCT.zarr"
   ```

2. If the run is `started`, make sure that no process of the run still runs.
   Clear the claim as in
   [Recover From An Interrupted Run](maintenance/zarr-metadata.md#recover-from-an-interrupted-run).
   Do not abandon the run. Then rerun the upgrade.

3. If the run is `failed`, release its claims with `chunks runs abandon`. The
   command releases the claims and leaves the status `failed`:

   ```bash
   firecube chunks runs abandon \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --run-id <run-id> \
     --reason "upgrade failed" \
     --yes-i-really-mean-it
   ```

   A new upgrade run then carries on the plan of the failed run. The new run
   records the failed run in `resumed_from`.

An abandoned upgrade run is not resumed. If the abandoned run left v3 documents
beside the v2 documents, the store holds both formats. The command then refuses
the store. See [Failure Recovery](#failure-recovery).

If you edit a v3 document of an unfinished run by hand, the rerun refuses. It
names the documents whose bytes match neither the planned state before the run
nor the planned state after it. Restore the bytes of each named document, then
rerun the command.

## Failure Recovery

Every refusal before the first write leaves the store as it was.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `records no product label. Record one with firecube adopt` | 2 | The store records no label. | Run `firecube adopt`. Run the upgrade again. |
| `cannot cross v2_to_v3` | 2 | A node has no v3 form. The message lists every such node of the store. | Change each listed array outside Firecube, or rechunk it into a new store. Run the upgrade again. |
| `holds both v3 and v2 metadata` | 1 | The store holds both formats, and no unfinished upgrade run of this store planned them. | Delete the documents of one format. Keep the format you want. Run the upgrade again. |
| `has a null v2 fill_value and lacks N of M chunks` | 1 | An integer array has a null fill and a missing chunk. A v3 reader would read the missing chunk as a fill value. The message names the array and the first missing chunk key. | Write every chunk of the array. Run the upgrade again. |
| `holds its own consolidated image` | 1 | An array holds its own `.zmetadata`. No v3 document carries it. | Delete the `.zmetadata` of that array. Run the upgrade again. |
| `found the v3 view unequal to the v2 view` | 1 | The comparison found a difference. The command deleted the v3 documents it wrote. | Read the listed differences. Fix the v2 store. Run the upgrade again. |
| `hold bytes that are neither its before nor its after state` | 1 | A document of an unfinished run changed after the plan. | Restore the named documents. Rerun the command. |
| `non-terminal or unreadable run(s) exist` or `active write claim(s) exist` | 1 | A claim, an unfinished run or a damaged run blocks the upgrade. The preview refuses the same way. | Run the command that the message prints. Run the upgrade again. |
| A storage error, such as a full disk or a read-only store | 4 | The store failed a read or a write. The command records a started run as `failed`. | Fix the storage. Run the upgrade again. |
| `Aborted!` | 130 | You interrupted the command. During the work, it records the run as `failed` and releases its claims. An interrupt during the final release can leave the run `complete`. | Read the status with `chunks runs list` and the claims with `chunks claims list`. If the run is `failed`, run the upgrade again. |
| `nothing to upgrade` | 0 | The store holds Zarr v3 documents only. | No action. |

A refusal for a node with no v3 form arises for these causes, among others:

- an array with the memory order `F`
- a string dtype
- a codec outside `bytes`, `zstd`, `blosc` and `crc32c`

Example of a refusal that lists two arrays:

```text
Error: Zarr array 'a' cannot cross v2_to_v3: order 'F' needs a transpose codec; only C crosses. Zarr array 'b' cannot cross v2_to_v3: codec {"id": "gzip", "level": 1} is not zstd, blosc, or crc32c with its checksum at the end.
```

Example of a null fill refusal:

```text
Error: The Zarr array 'a' has a null v2 fill_value and lacks 1 of 2 chunks, the first '1'. A v3 reader would read them as the v3 fill, so write every chunk of the array before the upgrade.
```

## Operational Notes

The search for missing chunks lists the objects of an array. It runs only for
an array with a null fill. The comparison reads the values of every array through
both views. Plan the run time by the size of the store, not by the number of
documents.

A Zarr metadata revision that ran before the upgrade stays applied. If you rerun
the same `zarr metadata apply` command with the same options, it reports
`already applied` and writes nothing. If you edit a document by hand after the
upgrade, `zarr metadata apply` still refuses it. See
[Change Zarr Metadata](maintenance/zarr-metadata.md#run-a-metadata-revision-again).

Every upgrade run id starts with `upgrade-`. Find the runs in
`firecube chunks runs list`.

### S3

- The comparison reads the store through the same endpoint, credentials and
  driver as the command.
- The upgrade publishes separate documents. It is not one atomic change of the
  whole store.
- The general-purpose bucket operations that Firecube uses have no atomic rename.
  The resume rule above covers an interrupt between two document writes.
- On a bucket with versioning, a deleted v2 document stays as a noncurrent
  version. Firecube does not delete it.
- A read-only or anonymous bucket cannot be upgraded.

## See Also

- [Adopt A Foreign Store](maintenance/adopt-a-foreign-store.md)
- [Refresh The Consolidated Metadata Of A Zarr Product](zarr-metadata-consolidate.md)
- [Change Zarr Metadata](maintenance/zarr-metadata.md)
- [Snapshot Metadata](maintenance/snapshot.md)
- [Compare Zarr Stores](zarr-compare.md)
- [Recover Runs And Claims](chunk-manager/recover.md)
