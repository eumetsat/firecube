# Refresh The Consolidated Metadata

Operators use this task when readers see an old array shape after an ingest. After it, the consolidated image of the product holds the current shapes. The command writes metadata documents only and moves no chunk.

## Before You Begin

- Meet the prerequisites of [Change Zarr Metadata](change-metadata.md#before-you-begin).
- If the product is on S3, configure the storage credentials. See [Configure S3 Access](../s3-access.md).
- Make sure that the product has an image. A product without an image gives nothing to refresh.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

To build the cube of the examples, ingest two files, write an image with zarr-python and ingest two more files:

```bash
mkdir part1 part2
cp sample_data/sample0[12].nc part1
cp sample_data/sample0[34].nc part2
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/part1" \
  --target "file://${PWD}/out/cube.zarr" \
  --product-name quickstart_plugin \
  --write-mode direct
python -c "import zarr; zarr.consolidate_metadata('out/cube.zarr')"
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/part2" \
  --target "file://${PWD}/out/cube.zarr" \
  --product-name quickstart_plugin \
  --write-mode direct \
  --option resume_existing=true
```

The second ingest logs one warning. It names the command of this page.

## Step 1: Read The Old Shape

Save this script as `shapes.py`. It prints the shape of the array `temperature_c` twice. The first read trusts the image. The second read uses the live documents.

```python
import warnings

import xarray as xr

warnings.simplefilter("ignore")
path = "out/cube.zarr"
print(xr.open_zarr(path, group="default")["temperature_c"].shape)
print(xr.open_zarr(path, group="default", consolidated=False)["temperature_c"].shape)
```

```bash
python shapes.py
```

```text
(2, 2, 3)
(4, 2, 3)
```

The lines differ, so the image is stale. The first line is the shape that a default reader sees.

## Step 2: Preview The Refresh

Add `--dry-run` to list the documents that the refresh writes. A dry run takes no claim and leaves the store unchanged. It exits 1 if a claim, an unfinished run or a damaged run exists.

=== "CLI"

    ```bash
    firecube zarr metadata consolidate \
      --target "file://${PWD}/out/cube.zarr" \
      --dry-run
    ```

    ```text
    would write zarr.json
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.consolidate", "preview") }}

The dry run lists one path for each image that differs from its rebuilt bytes.

## Step 3: Refresh The Image

!!! warning "A writer outside Firecube ignores the maintenance claim"
    Stop every writer of the product before this step.

Run the command without `--dry-run`. The command asks no confirmation.

=== "CLI"

    ```bash
    firecube zarr metadata consolidate --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    wrote zarr.json in run zarr-metadata-consolidate-57ceb575-fc9f-44c6-8419-876ebce705c6
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.consolidate", "run") }}

The run rebuilds each image from the live documents. It writes the child images before the root image. It records the run as `zarr_metadata_consolidate`, takes no snapshot and writes no journal.

## Step 4: Verify The Result

Read the shapes again:

```bash
python shapes.py
```

```text
(4, 2, 3)
(4, 2, 3)
```

Both lines match, so a default reader sees the current shape.

## Failure Recovery

Every refusal comes before the first write and leaves the product as it was. A failure during the write can leave some images refreshed. Fix the cause and run the command again. The rerun plans again from the live documents and skips every image that is current.

| Symptom | Meaning | Recovery |
|---|---|---|
| `every consolidated metadata image of product … is current; nothing is written` (exit 0) | Every image matches the live documents. | None. The command wrote nothing. |
| `product … carries no consolidated metadata image; nothing is written` (exit 0) | The product has no image. The command creates none. | None. Add an image with `zarr.consolidate_metadata` if a reader needs one. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](adopt-a-foreign-store.md). |
| `holds both Zarr v3 and v2 metadata` (exit 1) | An upgrade stopped part way. | Finish the upgrade. See [Resume An Interrupted Upgrade](upgrade/resume.md). Run the command again. |
| `Cannot run zarr_metadata_consolidate for product …: active write claim(s) exist` (exit 1) | A run holds the claim, or a kill left it. A dry run refuses alike. | See [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md). |
| `has no control plane` (exit 1) | The store has a label but no control plane. A dry run reports this and leaves the store unchanged. | Run `firecube adopt` with the recorded label as `--product-name`. Run the command again. |
| `anonymous storage access is not supported` (exit 2) | The call has `--storage-anonymous`. The command writes under `.firecube/`. | Remove the option. Configure credentials. |

## What's Next

- **Next task:** [Change Zarr Metadata](change-metadata.md) changes an attribute of a finished product.
- **Task:** [Run The Zarr v2 To v3 Upgrade](upgrade/run.md) builds an image from the `.zmetadata` of a v2 store.
- **Task:** [Compare Two Zarr Stores Bit For Bit](compare-strict.md) reports a stale image as a `consolidated_image` difference.
- **Concept:** [Zarr Metadata](../../concepts/zarr-products/zarr-metadata.md) explains why an image goes stale.
- **Reference:** [Python API](../../reference/python-api/zarr-metadata-and-index.md#metadata) documents the same operation for a script.

