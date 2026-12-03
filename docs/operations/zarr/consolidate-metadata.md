# Refresh The Consolidated Metadata Of A Zarr Product

Operators whose readers see an old array shape after an ingest use this page to refresh the consolidated metadata image of a product with `firecube zarr metadata consolidate`. A reader that opens the product with consolidated metadata then sees the current shapes of the arrays.

The command writes metadata documents only. It never writes or moves a chunk. This page assumes a product on `file://` or `s3://` storage that records a product label. To learn what the image is and why it goes stale, read [Consolidated Metadata](../../concepts/zarr-products/consolidated-metadata.md).

## When To Run The Command

Run the command after any event that grew an array beside an existing image. See [Why A Reader Sees An Old Shape](../../concepts/zarr-products/consolidated-metadata.md#why-a-reader-sees-an-old-shape) for the reason. Two events are common:

- An ingest that appends data, or adds an array, to a product that has an image.
- A `firecube zarr upgrade` of a v2 store that had a `.zmetadata`, followed by an ingest. See [After An Upgrade](#after-an-upgrade).

After such an ingest, Firecube logs one warning for the run:

```text
This run grew arrays, but the consolidated metadata image in the root zarr.json still describes the old shapes. Refresh it with: firecube zarr metadata consolidate --target file:///data/products/MY_PRODUCT.zarr
```

The warning covers the image of the root `zarr.json`. A stale image in a child group gives no warning. If a product has child images, run the command after every ingest that grows an array. If a product has no image, the command writes nothing.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Stop every writer of the product. The exclusive maintenance claim does not stop a process that already writes. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- For an `s3://` product, configure credentials as in [Configure S3 Access](../s3-access.md).
- Make sure that the product records a label. If it records none, adopt it. See [Product Label](../../concepts/product-label.md).
- Make sure that the product has a control plane. A store with a label but no control plane passes the dry run. The real run refuses it.

## Procedure

The example refreshes a product, `MY_PRODUCT`, after an append grew the array `temperature` from 4 to 6 rows.

1. Preview the run. A dry run writes nothing, takes no claim and records no run. It goes through the same admission as the real run:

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

3. Check the result. Open the product with the default reader. The reader now returns the current shape:

   ```python
   import zarr

   print(zarr.open_group("/data/products/MY_PRODUCT.zarr", mode="r")["temperature"].shape)
   ```

   ```text
   (6, 3)
   ```

4. Run the command again. Check that nothing remains to do. The command exits 0 and writes nothing:

   ```text
   every consolidated metadata image of product MY_PRODUCT is current; nothing is written
   ```

A product without an image gives this output and exit code 0:

```text
product MY_PRODUCT carries no consolidated metadata image; nothing is written
```

## Run Record

The command takes the exclusive maintenance claim and plans again under the claim. It records the run as the maintenance operation `zarr_metadata_consolidate`. The run id starts with `zarr-metadata-consolidate-`. It takes no snapshot and writes no journal.

If another claim, an unfinished run or a damaged run exists, the command refuses. The refusal exits 1 and names the claim owner or the run. A dry run refuses alike. The command reports `no-image` or `current` only after this check.

## Options

[`firecube zarr metadata consolidate`](../../reference/cli.md#firecube-zarr-metadata-consolidate) lists every option with its default. The command requires `--target`. It takes no `--write-mode` and no `--yes-i-really-mean-it`.

Do not pass `--storage-anonymous`. The command writes under `.firecube/`. With this flag, it exits 2, a dry run included.

With `--format json`, the command prints one JSON object on stdout and sends the progress lines to stderr. The object has the keys `outcome`, `run_id` and `documents`. `outcome` is `consolidated`, `current`, `no-image` or `dry-run`. `documents` lists the paths written, or the paths a dry run would write. `run_id` is `null` when the command records no run. Example for a product that is current:

```json
{
  "documents": [],
  "outcome": "current",
  "run_id": null
}
```

## Failure Recovery

Every refusal in the table below comes before the first write. It leaves the product as it was.

A failure during publication can leave some refreshed images in place. Examples are a lost claim and an unplanned document that changes during the run. The command does not roll back. Fix the cause and run the command again. The rerun plans again from the live documents, skips every image that is current and converges.

[Interrupt And Kill](../../concepts/maintenance-runs.md#interrupt-and-kill) states what Ctrl-C and a kill leave behind. After Ctrl-C, the rerun needs no recovery. After a kill, follow [Recover Runs And Claims](../chunk-manager/recover.md) first.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `records no product label. Record one with firecube adopt` | 2 | The product records no label. See [Product Label](../../concepts/product-label.md). | Run `firecube adopt`. Run the command again. |
| `holds both Zarr v3 and v2 metadata` | 1 | The product holds both formats. | Finish the interrupted upgrade. See [Resume An Interrupted Upgrade](upgrade/resume.md). Run the command again. |
| `Cannot run zarr_metadata_consolidate for product …: active write claim(s) exist` | 1 | Another run holds the exclusive maintenance claim, or a kill left it. A dry run refuses alike. | Follow [Recover Runs And Claims](../chunk-manager/recover.md). |
| `has no control plane` | 1 | The product records a label but has no control plane. A dry run reports this and writes nothing. | Run `firecube adopt` with the recorded label as `--product-name`. Run the command again. |
| `anonymous storage access is not supported` | 2 | The command received `--storage-anonymous`. | Remove the flag and configure credentials. |

If a run of a Zarr metadata revision failed on the same product, run that metadata revision again before you run this command. A refresh that changes an image the metadata revision planned can make the resume refuse the documents. Nothing is lost, and the tree stays as it is. Run the metadata revision again first, then refresh the image.

## After An Upgrade

If the v2 root held a `.zmetadata`, the upgrade builds an image. Run the command after each later ingest that appends data. Use the procedure above. [Consolidated Metadata](../../concepts/zarr-products/consolidated-metadata.md#which-products-have-an-image) explains why the image exists and goes stale. The upgrade steps are in [Run The Upgrade](upgrade/run.md).

## Next Steps

- **Next task:** [Change Zarr Metadata](change-metadata.md) changes an attribute of a finished product.
- **Task:** [Metadata And Snapshots](metadata-and-snapshots.md) helps you choose the command that changes or captures metadata.
- **Task:** [Recover Runs And Claims](../chunk-manager/recover.md) clears a claim that a kill left behind.
- **Concept:** [Consolidated Metadata](../../concepts/zarr-products/consolidated-metadata.md) explains why an image goes stale.
- **Reference:** [Python API](../../reference/python-api.md) documents the same operation for a script.
