# Refresh The Consolidated Metadata Of A Zarr Product

## Purpose

Refresh the consolidated metadata image of a Zarr product with
`firecube zarr metadata consolidate`. A reader that opens the product with
consolidated metadata then sees the current shapes of the arrays.

The command writes metadata documents only. It never writes or moves a chunk.
This page assumes a product on `file://` or `s3://` storage that records a
product label.

## When To Run The Command

A consolidated image is a copy of the array and group documents. The copy sits
in the `zarr.json` of a group, or in the `.zmetadata` of a Zarr v2 group. An
ingest that grows an array does not refresh the copy. The default reader of
zarr-python and xarray trusts the copy, so it reads the old shape.

These events leave a stale image:

- An ingest that appends data, or adds an array, to a product that has an image.
- A `firecube zarr upgrade` of a Zarr v2 store, followed by an ingest. The
  upgrade builds the image of the root `zarr.json` only if the v2 root holds a
  `.zmetadata`.
- Any other growth of an array that happens after the image was built.

After such an ingest, Firecube logs one warning for the run:

```text
This run grew arrays, but the consolidated metadata image in the root zarr.json still describes the old shapes. Refresh it with: firecube zarr metadata consolidate --target file:///data/products/MY_PRODUCT.zarr
```

The warning covers the image of the root `zarr.json`. A stale image in a child
group gives no warning. If a product has child images, run the command after
every ingest that grows an array.

A Zarr v3 product that Firecube wrote has no image, unless someone consolidated
it afterwards. An adopted Zarr v3 store can carry an image. If a product has no
image, the command writes nothing.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Stop every writer of the product. The exclusive maintenance claim does not stop
  a process that already writes. See
  [Maintenance Operations](maintenance/index.md#prerequisites).
- For an `s3://` product, configure credentials as in
  [Configure S3 Access](s3-access.md).
- Make sure that the product records a label. If it records none, adopt it. See
  [Adopt A Foreign Store](maintenance/adopt-a-foreign-store.md).
- Make sure that the product has a control plane. A store with a label but no
  control plane passes the dry run. The real run refuses it.

## What The Command Does

The command runs these steps, in this order:

1. It reads the metadata documents of the product and finds every group that
   carries a consolidated image.
2. It rebuilds the image of each group from the live documents below that group.
3. It refuses the run if another claim, an unfinished run or a damaged run
   exists. The refusal exits 1 and names the claim owner or the run. A dry run
   refuses alike.
4. It stops, writes nothing and exits 0 if no group carries an image, or if every
   image already matches its rebuilt bytes. The command reports `no-image` or
   `current` only after step 3.
5. It takes the exclusive maintenance claim and plans again under the claim.
6. It writes the images, the deepest group first and the root last.
7. It records the run as the maintenance operation `zarr_metadata_consolidate`,
   with the run id prefix `zarr-metadata-consolidate-`.

The command writes an image only while the document still holds the bytes that
the plan read. It writes no other document. It takes no snapshot and writes no
journal.

A product that holds both Zarr v3 and Zarr v2 documents is refused. Finish the
interrupted `firecube zarr upgrade` first. See
[Upgrade A Zarr v2 Store To v3](zarr-upgrade.md).

## Procedure

The example refreshes a product, `MY_PRODUCT`, after an append grew the array
`temperature` from 4 to 6 rows.

1. Preview the run. A dry run writes nothing, takes no claim and records no run.
   It goes through the same admission as the real run:

   ```bash
   firecube zarr metadata consolidate \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --dry-run
   ```

   Expected output:

   ```text
   would write zarr.json
   ```

   The dry run lists one path for each image that differs from its rebuilt bytes.

2. Run the refresh:

   ```bash
   firecube zarr metadata consolidate \
     --target "file:///data/products/MY_PRODUCT.zarr"
   ```

   Example output. The run id varies:

   ```text
   wrote zarr.json in run zarr-metadata-consolidate-e6310081-73ab-49e5-a900-bed73af7c8d3
   ```

3. Check the result. Open the product with the default reader. The reader now
   returns the current shape:

   ```python
   import zarr

   print(zarr.open_group("/data/products/MY_PRODUCT.zarr", mode="r")["temperature"].shape)
   ```

   ```text
   (6, 3)
   ```

4. Run the command again. Check that nothing is left to do. The command exits 0
   and writes nothing:

   ```text
   every consolidated metadata image of product MY_PRODUCT is current; nothing is written
   ```

A product without an image gives this output and exit code 0:

```text
product MY_PRODUCT carries no consolidated metadata image; nothing is written
```

## Options

The options are those of `firecube zarr metadata consolidate --help`.

| Option | Meaning |
|---|---|
| `-t, --target TEXT` | The product URI. Required. |
| `--storage-type [local\|s3]` | The storage class. Firecube infers it from the URI scheme when you omit it. |
| `--storage-anonymous` | Present but unsupported for this command. The command writes under `.firecube/` and exits 2 with this flag, a dry run included. |
| `--storage-driver [fsspec\|obstore]` | The storage backend driver. |
| `-f, --format [table\|json]` | The output format. The default is `table`. |
| `--dry-run` | Show what would happen without making any changes. |

The command takes no `--write-mode` and no `--yes-i-really-mean-it`.

With `--format json`, the command prints one JSON object on stdout and sends the
progress lines to stderr. The object has the keys `outcome`, `run_id` and
`documents`. `outcome` is `consolidated`, `current`, `no-image` or `dry-run`.
`documents` lists the paths written, or the paths a dry run would write.
`run_id` is `null` when no run was recorded. Example for a product that is
current:

```json
{
  "documents": [],
  "outcome": "current",
  "run_id": null
}
```

## Failure Recovery

Every refusal in the table below comes before the first write. It leaves the
product as it was.

A failure during publication can leave some refreshed images in place. Examples
are a lost claim and an unplanned document that changes during the run. The
command does not roll back. Fix the cause and run the command again. The rerun
plans again from the live documents, skips every image that is current and
converges. If you pressed Ctrl-C, the command exited 130. Firecube recorded the
run as failed and released the claim, so the rerun needs no recovery. If a hard
kill stopped the run, follow
[Recover Runs And Claims](chunk-manager/recover.md) first.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `records no product label. Record one with firecube adopt` | 2 | The product records no label. | Run `firecube adopt`. Run the command again. |
| `holds both Zarr v3 and v2 metadata` | 1 | The product holds both formats. | Finish the interrupted `firecube zarr upgrade`. Run the command again. |
| `Cannot run zarr_metadata_consolidate for product …: active write claim(s) exist` | 1 | Another run holds the exclusive maintenance claim, or a kill left it. A dry run refuses alike. | Follow [Recover Runs And Claims](chunk-manager/recover.md). |
| `has no control plane` | 1 | The product records a label but has no control plane. A dry run reports this and writes nothing. | Run `firecube adopt` with the recorded label as `--product-name`. Run the command again. |
| `anonymous storage access is not supported` | 2 | The command received `--storage-anonymous`. | Remove the flag and configure credentials. |

If a run of a Zarr metadata revision failed on the same product, do not run this
command before you run that metadata revision again. A refresh that changes an
image the metadata revision planned can make the resume refuse the documents.
Nothing is lost, and the tree stays as it is. Run the metadata revision again
first, then refresh the image.

## See Also

- [Upgrade A Zarr v2 Store To v3](zarr-upgrade.md)
- [Rechunk A Zarr Product](zarr-rechunk.md)
- [Change Zarr Metadata](maintenance/zarr-metadata.md)
- [Recover Runs And Claims](chunk-manager/recover.md)
- [Operations reference](../reference/operations.md)
