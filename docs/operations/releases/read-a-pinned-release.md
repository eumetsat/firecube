# Read A Pinned Release From Python

Python users call `product.release.open_store(version)` to read the bytes of a pinned release without a copy.

The method returns a read-only Zarr store. Every read names the version identifier that the release pins. Take the `Product` from `firecube.open_product`.

## Prerequisites

- Make sure that the release is pinned. See [Pinned Releases](../../concepts/versioning/pinned-releases.md).
- Use an S3 product on the `fsspec` driver. `open_product` uses that driver by
  default. The `obstore` driver cannot read an object by version.
- Build the storage settings with `StorageDriverConfig.from_options`. The Python door reads no `FIRECUBE_*` variable. See [Configure S3 Access](../s3-access.md#from-python).

## Open The Store

```python
import zarr
import firecube
from firecube import StorageDriverConfig

driver = StorageDriverConfig.from_options(
    endpoint_url="https://s3.example.com",
    access_key="MY_ACCESS_KEY",
    secret_key="MY_SECRET_KEY",
    region="eu-west-1",
)
with firecube.open_product(
    "s3://my-bucket/products/MY_PRODUCT.zarr", format="zarr", driver=driver
) as product:
    store = product.release.open_store("3.0.0")
    group = zarr.open_group(store=store, mode="r")
```

The store lists the payload objects of the release only. It does not list the
objects under `.firecube/`. A key that the release lacks reads as absent. A write
raises `PermissionError`. The store holds no claim, so you close nothing.

## Failure Recovery

The method raises these errors:

| Error | Meaning | Recovery |
|---|---|---|
| `ReleaseNotFoundError` | No such release. | Run `firecube release list`. See [List And Show Releases](list-and-show.md). |
| `ReleaseNotPinnedError` | The release is copied. The error has the attributes `version`, `kind` and `artifact`. | Open the artifact of the release. The attribute `artifact` names it. |
| `ReleaseRefusedError` | The storage driver cannot read an object by version. | Open the product with the `fsspec` driver. |

## Next Steps

- **Task:** [Read A Release With Xarray](../archive/read-a-release-with-xarray.md) opens a copied release from its `.zip` artifact.
- **Task:** [Export A Pinned Release](export.md) copies the pinned bytes to an artifact.
- **Task:** [Releases](index.md) lists the actions.
