# Change Metadata Of An Adopted Store

In this tutorial you add a title to a Zarr store that xarray wrote and that you
adopted. You compare the snapshot from before the change with a snapshot that
you take after it. At the end you read the store with plain zarr and xarray.

## Prerequisites

- Complete [Adopt A Foreign Store](adopt-a-foreign-store.md) with the sample
  store. The tutorial starts from that store, adopted as the product
  `MY_PRODUCT`.
- Install Firecube and activate its virtual environment.
- Stop every writer of the store.

## 1. Read The Store Before The Change

Open the store with plain zarr and xarray. Keep the output for step 6.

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

## 2. Preview The Change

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

## 3. Run The Change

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

## 4. Take A Snapshot After The Change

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

## 5. Compare The Snapshots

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

## 6. Read The Store With Plain zarr And xarray

Run the code of step 1 again. Expected output:

```text
zarr format: 2
zarr title: Daily temperature
xarray title: Daily temperature
temperature sum: 276.0
```

Both libraries read the new title. The data sum is the same as before the
change.

## Next Steps

- **[Change Zarr Metadata](zarr-metadata.md)** — options, attribute classes and recovery
- **[Create A Release](create-a-release.md)** — name the state after the change
- **[Snapshot Metadata](snapshot.md)** — list and show snapshots
