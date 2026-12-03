# Run The Upgrade

Operators use this page to convert a Zarr v2 store to Zarr v3 in place with `firecube zarr upgrade`. After it, the store is a Zarr v3 product that the Firecube data writers accept.

The example uses a small v2 store that holds one array, `temperature`. The array has 4 chunks and a consolidated `.zmetadata`.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Make sure that you can write to the store.
- Stop every writer of the store. The exclusive maintenance claim does not stop a process that already writes. See [Maintenance Operations](../../maintenance/index.md#prerequisites).
- For an `s3://` store, configure credentials as in [Configure S3 Access](../../s3-access.md).
- Make sure that the store records a product label. A store that Firecube did not write records none. See [Product Label](../../../concepts/product-label.md).

## Adopt The Store

Adopt the store. The command gives the store a control plane and records the label:

```bash
firecube adopt \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --product-name MY_PRODUCT \
  --yes-i-really-mean-it
```

For a Zarr v2 store, the command prints a warning that names this upgrade. See [Adopt A Foreign Store](../adopt-a-foreign-store.md) for the output and the options of `adopt`.

## Preview The Upgrade

A dry run writes nothing and takes no claim:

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

The preview checks the metadata and the presence of the chunks. It also checks the admission of the exclusive maintenance claim, as the real run does. If another claim, an unfinished run or a damaged run blocks the upgrade, the preview refuses and exits 1. The refusal names the claim or the run.

The preview does not run the comparison. A real run can therefore still refuse a store that the preview accepts. See [Failure Recovery](#failure-recovery).

## Run The Upgrade

```bash
firecube zarr upgrade \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --yes-i-really-mean-it
```

In a terminal, the command asks for confirmation. Off a terminal, the command exits 2 until you add `--yes-i-really-mean-it`.

The comparison reads the values of every array through both views. The search for missing chunks lists the objects of an array. It runs only for an array with a null fill. Plan the run time by the size of the store, not by the number of documents.

Example output. The run id and the snapshot identifier vary:

```text
before snapshot bc592d5f538ed026ec12afcf030f447f411fd4722439bb93692281c945dff7b9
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
upgraded product MY_PRODUCT to Zarr v3 in run upgrade-ce949d23-cc2a-4a21-829f-bb7c617c4778
```

Every upgrade run id starts with `upgrade-`. Find the runs with `firecube chunks runs list`. If the command stops before it prints the last line, see [Resume An Interrupted Upgrade](resume.md).

## Check The Result

List the documents of the store. Only `zarr.json` documents remain, and the chunks are unchanged:

```text
MY_PRODUCT.zarr/zarr.json
MY_PRODUCT.zarr/temperature/zarr.json
MY_PRODUCT.zarr/temperature/0.0
MY_PRODUCT.zarr/temperature/0.1
MY_PRODUCT.zarr/temperature/1.0
MY_PRODUCT.zarr/temperature/1.1
```

The root `zarr.json` now holds the consolidated image. The run keeps one snapshot, `upgrade-before`, which it takes before the first write. To see what changed, take a snapshot of the result and compare it with `upgrade-before`. See [Compare Two Snapshots](../../snapshots/compare.md).

Run the command again. Check that nothing is left to do. The command exits 0 and writes nothing:

```text
product MY_PRODUCT holds Zarr v3 metadata only; nothing to upgrade
```

## After The Upgrade

If the store had a root `.zmetadata`, refresh the consolidated metadata after each later ingest that appends data. See [Refresh The Consolidated Metadata Of A Zarr Product](../consolidate-metadata.md#after-an-upgrade).

## Read The Result As JSON

[`firecube zarr upgrade`](../../../reference/cli.md#firecube-zarr-upgrade) lists every option with its default. The command requires `--target`. It takes no `--write-mode`.

With `--format json`, the command prints one JSON object on stdout and sends the progress lines to stderr. The object has the keys `outcome`, `run_id`, `resumed_from`, `before_snapshot`, `created` and `deleted`. The value of `outcome` is `upgraded`, `already-v3` or `dry-run`. Example for the store above:

```json
{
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

## S3 Limits

- The comparison reads the store through the same endpoint, credentials and driver as the command.
- The upgrade publishes separate documents. It is not one atomic change of the whole store.
- The general-purpose bucket operations that Firecube uses have no atomic rename. The resume rule covers an interrupt between two document writes. See [Resume An Interrupted Upgrade](resume.md).
- On a bucket with versioning, a deleted v2 document stays as a noncurrent version. Firecube does not delete it.
- A read-only or anonymous bucket cannot be upgraded.

## Failure Recovery

Every refusal before the first write leaves the store as it was.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `records no product label. Record one with firecube adopt` | 2 | The store records no label. See [Product Label](../../../concepts/product-label.md). | Run `firecube adopt`. Run the upgrade again. |
| `cannot cross v2_to_v3` | 2 | A node has no v3 form. The message lists every such node of the store. | Change each listed array outside Firecube, or rechunk it into a new store. Run the upgrade again. |
| `holds both v3 and v2 metadata` | 1 | The store holds both formats, and no unfinished upgrade run of this store planned them. | Delete the documents of one format. Keep the format you want. Run the upgrade again. |
| `has a null v2 fill_value and lacks N of M chunks` | 1 | An integer array has a null fill and a missing chunk. A v3 reader would read the missing chunk as a fill value. The message names the array and the first missing chunk key. | Write every chunk of the array. Run the upgrade again. |
| `holds its own consolidated image` | 1 | An array holds its own `.zmetadata`. No v3 document carries it. | Delete the `.zmetadata` of that array. Run the upgrade again. |
| `found the v3 view unequal to the v2 view` | 1 | The comparison found a difference. The command deleted the v3 documents it wrote. | Read the listed differences. Fix the v2 store. Run the upgrade again. |
| `non-terminal or unreadable run(s) exist` or `active write claim(s) exist` | 1 | A claim, an unfinished run or a damaged run blocks the upgrade. The preview refuses the same way. | Run the command that the message prints. Run the upgrade again. |
| `anonymous storage access is not supported` | 2 | The command writes under `.firecube/` and needs write access. | Leave out `--storage-anonymous`. Give the command credentials that can write. |
| `nothing to upgrade` | 0 | The store holds Zarr v3 documents only. | No action. |

For a killed run, a storage error or a hand edit of a document, see [Resume An Interrupted Upgrade](resume.md#failure-recovery).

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

## Next Steps

- **Task:** [Resume An Interrupted Upgrade](resume.md): finish a run that stopped before it ended
- **Next task:** [Refresh The Consolidated Metadata Of A Zarr Product](../consolidate-metadata.md#after-an-upgrade): refresh the image after a later ingest
- **Next task:** [Change Zarr Metadata](../change-metadata.md): change an attribute of the upgraded product
- **Task:** [Compare Zarr Stores](../compare.md): compare the upgraded store with another store
- **Concept:** [Zarr v2 To v3 Migration](../../../concepts/zarr-products/v2-to-v3.md): the reasons behind the rules
