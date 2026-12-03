# Change Metadata Of An Adopted Store

In this tutorial you create a Zarr store with xarray and adopt it. You add a
title to the store. You compare the snapshot from before the change with a
snapshot that you take after it. At the end you read the store with plain zarr
and xarray.

## Prerequisites

- Install Firecube and activate its virtual environment.
- Install `xarray` and `zarr` in the same environment.
- Make sure that you can write to `/data/products/`. Use another path if you
  cannot, and change it in every command.

## 1. Create The Sample Store

Create a Zarr format 2 store with xarray. Firecube did not write it.

```python
import numpy as np
import xarray as xr

ds = xr.Dataset(
    {"temperature": ("time", np.arange(24.0))},
    coords={"time": np.arange(24)},
)
ds.to_zarr("/data/products/MY_PRODUCT.zarr", zarr_format=2, consolidated=True)
```

The call prints nothing. The directory `/data/products/MY_PRODUCT.zarr` now
holds the files `.zgroup`, `.zmetadata` and the arrays `temperature` and `time`.

## 2. Adopt The Store

```bash
firecube adopt \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --product-name MY_PRODUCT \
  --yes-i-really-mean-it
```

Expected output resembles:

```text
adopted the store as product MY_PRODUCT (run adopt-63a5a61d-…, Zarr format 2)
Warning: the store of product MY_PRODUCT is Zarr format 2. Firecube cannot append to it, so ingest and preallocate do not support this store. Upgrade it to Zarr format 3 with firecube zarr upgrade before you ingest into it.
```

The warning does not matter here. The tutorial changes metadata only. For the
options of `adopt`, see [Adopt A Foreign Store](adopt-a-foreign-store.md).

## 3. Read The Store Before The Change

Open the store with plain zarr and xarray. Keep the output for step 8.

```python
import zarr
import xarray as xr

path = "/data/products/MY_PRODUCT.zarr"
group = zarr.open_group(path, mode="r", use_consolidated=True)
print("zarr format:", group.metadata.zarr_format)
print("zarr title:", dict(group.attrs).get("title"))
ds = xr.open_zarr(path, consolidated=True)
print("xarray title:", ds.attrs.get("title"))
print("temperature sum:", float(ds["temperature"].sum()))
```

Expected output:

```text
zarr format: 2
zarr title: None
xarray title: None
temperature sum: 276.0
```

## 4. Preview The Change

```bash
firecube zarr metadata set title="Daily temperature" \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --dry-run
```

Expected output:

```text
set /:title
class /:title: descriptive, allowed
write .zattrs
write .zmetadata (consolidated image)
planned outcome: executed
```

The plan writes two documents: the root `.zattrs` and the consolidated image.
The command wrote nothing.

## 5. Run The Change

```bash
firecube zarr metadata set title="Daily temperature" \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --note "add the title" \
  --yes-i-really-mean-it
```

Omit `--yes-i-really-mean-it` when you run on a terminal. The command then asks
for confirmation.

Expected output resembles:

```text
set /:title
class /:title: descriptive, allowed
write .zattrs
write .zmetadata (consolidated image)
outcome: executed
before snapshot 3c904d5af906861f…
wrote 2 of 2 planned documents
step firecube:ad-hoc-d29c8713-… executed in run zarr-metadata-revision-079755ce-…
```

Copy the snapshot identifier. It is the coherent snapshot from before the
change. The run takes no snapshot after the change. The sample shortens the
identifier. Firecube prints 64 hexadecimal digits.

## 6. Take A Snapshot After The Change

```bash
firecube snapshot take --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output resembles:

```text
Snapshot:     d5bfdf1ff5a9f1eb…
Parent:       3c904d5af906861f…
Manifest:     72654ddc6a530e8c…
Taken:        2026-11-11T16:24:48+00:00
Consistency:  observation
Trigger:      cli
Run:          -
Inventory:    none
```

Copy the identifier on the `Snapshot:` line.

## 7. Compare The Snapshots

```bash
firecube snapshot diff <before-id> <new-id> \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output resembles:

```text
Before:  3c904d5af906861f…
After:   d5bfdf1ff5a9f1eb…
~ .zattrs
~ .zmetadata
Nodes:
  Node: (root)
    attribute added: firecube_last_modifier = {"at": "2026-11-11T16:24:47.696144+00:00", "distribution": "firecube", "operation": "zarr_metadata_revision", "run_id": "zarr-metadata-revision-0797...
    attribute added: title = "Daily temperature"
```

Two documents changed. Two root attributes appeared: your `title` and
`firecube_last_modifier`. No array document changed.

## 8. Read The Store With Plain zarr And xarray

Run the code of step 3 again. Expected output:

```text
zarr format: 2
zarr title: Daily temperature
xarray title: Daily temperature
temperature sum: 276.0
```

Both libraries read the new title. The data sum is the same as before the
change.

## Next Steps

- **Next task:** [Change Zarr Metadata](change-metadata.md) — options, attribute classes and recovery
- **Next task:** [Create A Release](../releases/create.md) — name the state after the change
- **Task:** [Snapshot Metadata](../snapshots/list-and-show.md) — list and show snapshots
