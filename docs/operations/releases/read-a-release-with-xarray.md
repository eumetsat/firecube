# Read A Release With Xarray

This page is for the analyst who must read the data of an earlier release or backup. After it, you can open the data of a copied release, a full backup or an incremental backup with xarray.

The page covers a release that you copied to a zip file with `firecube release create --output <file>.zip`. It also covers the incremental archives that `firecube archive create --since` writes after it. The archive files must be on the machine where you read them.

## Prerequisites

- Activate an environment that has Firecube, `xarray` and `zarr`:

  ```bash
  source .venv/bin/activate
  ```

  The steps were run with xarray 2026.7.0 and zarr 3.2.1. Use `firecube` and
  `python` directly after you activate it.
- The archive files are local files. A remote archive is not covered.

## Find The Archive And Its Mode

1. Show the release. The `Artifact:` line names the zip file of a release copy:

   ```bash
   firecube release show 1.0.0 \
     --target "file:///data/products/MY_PRODUCT.zarr"
   ```

   Expected output resembles:

   ```text
   Release:      1.0.0
   Kind:         copied
   Artifact:     file:///data/releases/MY_PRODUCT-1.0.0.zip
   ```

   A release copy is always a full backup. An archive that `archive create --since`
   wrote has no release. Use the path of that archive in the next step.

2. Read the mode from the archive file itself:

   ```bash
   firecube archive info --archive "file:///data/archives/MY_PRODUCT-since-1.0.0.zip"
   ```

   Expected output resembles:

   ```text
   Path:           /data/archives/MY_PRODUCT-since-1.0.0.zip
   Format:         zip
   Size:           0.02 MB
   Entries:        20
   Mode:           incremental
   Version:        archive-create-4b1df5d8-3a09-4533-8f55-17518aa91ddc
   Previous release: 1.0.0
   Previous backup URI: file:///data/releases/MY_PRODUCT-1.0.0.zip
   Deleted keys:   0
   Groups:         (root)
   Control-plane:  present

   Group: (root)
     Variables:
       t: shape=[2] dtype=int64 chunks=[2] codec=zstd
       v: shape=[2, 4] dtype=float64 chunks=[1, 4] codec=zstd
       x: shape=[4] dtype=int64 chunks=[4] codec=zstd
   ```

3. If `Mode` is `full`, continue with [Read A Full Backup](#read-a-full-backup). If `Mode` is `incremental`, continue with [Read An Incremental Backup](#read-an-incremental-backup).

## Read A Full Backup

A full backup holds every object of the release. This example assumes that the
arrays sit in the root group. The `Groups:` line of `archive info` lists the
groups. If it names a group such as `data`, the open below returns an empty
dataset, `Frozen({})`, without an error. In that case, restore the archive as in
[Read An Incremental Backup](#read-an-incremental-backup). Then open the restored directory with `group="data"` and
`consolidated=False`. A full backup restores the same way as an incremental backup.

For a root group, open the archive in place:

```python
import warnings

import xarray as xr

warnings.filterwarnings("ignore", message="Object at")

ds = xr.open_dataset(
    "zip::/data/releases/MY_PRODUCT-1.0.0.zip",
    engine="zarr",
    group="/",
    consolidated=False,
    zarr_format=3,
)
print(ds.sizes)
```

Use an absolute path after `zip::`. Expected output resembles:

```text
Frozen({'t': 2, 'x': 4})
```

The `warnings.filterwarnings` line is optional. Without it, the open prints two
`ZarrUserWarning` lines. They say that `.firecube` and `firecube-archive.json` are
not Zarr nodes. The warnings are harmless. The two entries hold the control plane
and the archive marker.

## Read An Incremental Backup

An incremental backup holds only the changed objects and the metadata. Every archive
that `archive create --since` writes is an incremental backup. Do not open an
incremental backup in place. Restore the backup chain first, then open the restored
copy.

1. Restore the backup. Name the incremental backup. The command finds the earlier
   backups of the backup chain itself:

   ```bash
   firecube archive restore \
     --archive "file:///data/archives/MY_PRODUCT-since-1.0.0.zip" \
     --target "file:///data/restored/MY_PRODUCT.zarr"
   ```

   Expected output resembles:

   ```text
   Zarr restored: /data/restored/MY_PRODUCT.zarr
     Variables: v
     Coordinates: t, x
     Control-plane: restored
   ```

2. Open the restored directory:

   ```python
   import warnings

   import xarray as xr

   warnings.filterwarnings("ignore", message="Object at")

   ds = xr.open_dataset(
       "/data/restored/MY_PRODUCT.zarr",
       engine="zarr",
       consolidated=False,
   )
   print(ds.sizes)
   ```

   Expected output resembles:

   ```text
   Frozen({'t': 2, 'x': 4})
   ```

The restore rules for a backup chain, a target and a broken backup are in
[Restore From The Newest Backup](../archive/incremental-backups.md#restore-from-the-newest-backup).

## Compare The Result

1. Compare the sizes that `ds.sizes` prints with the `shape=` values that
   `archive info` printed in [Find The Archive And Its Mode](#find-the-archive-and-its-mode). For the example above, `v` has the shape
   `[2, 4]`, and `ds.sizes` shows `t: 2` and `x: 4`.
2. Read one value that you know from the state that the archive holds:

   ```python
   print(ds["v"].values)
   ```

Each artifact holds one state:

- The copied release, the full zip that `release create --output` writes, holds
  the state of the release. A write after the release does not appear in it.
- An incremental archive, restored with `archive restore`, gives the state of the
  product when Firecube wrote that archive. It includes the writes made after the
  release.

To read the state of the release, open the release zip as in [Read A Full Backup](#read-a-full-backup). Do not
restore an incremental archive for this.

## Why The Common Spelling Fails

Many xarray guides open a zipped Zarr store with `consolidated=True` and no `zarr_format`. That call raises `zarr.errors.GroupNotFoundError` for every Firecube archive, because the open finds no group. Add `zarr_format=3` to every call.

With `zarr_format=3`, `consolidated=True` works only if the product had consolidated metadata when you made the release. Otherwise the call raises `ValueError`. Pass `consolidated=False` and `zarr_format=3`. That spelling works for every full archive of a root-group product, so this page uses it. [Consolidated Metadata](../../concepts/zarr-products/consolidated-metadata.md) explains what the image is and when a product has one.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `zarr.errors.GroupNotFoundError: No group found in store` | The call has no `zarr_format=3`. | Add `zarr_format=3` and `consolidated=False`. |
| `ValueError: Consolidated metadata requested with 'use_consolidated=True' but not found` | The call has `consolidated=True`, and the product had no consolidated metadata when you made the release. | Pass `consolidated=False`. |
| `KeyError: "There is no item named 't/c/0' in the archive"` | The archive is an incremental backup. It does not hold that chunk. | Restore the archive, then open the restored directory. See [Read An Incremental Backup](#read-an-incremental-backup). |
| `RuntimeWarning: Failed to open Zarr store with consolidated metadata` | The call has no `consolidated=` argument, and the archive holds no consolidated metadata. xarray tried the consolidated read first. | Pass `consolidated=False`. |
| `ZarrUserWarning: Object at … is not recognized as a component of a Zarr hierarchy` | The ZIP archive holds `.firecube` and `firecube-archive.json`. A restored product holds `.firecube`. | Ignore the warning, or add the `warnings.filterwarnings` line. |
| `Error: Target Zarr already exists` | The restore target exists. | Choose a new target, or follow the overwrite rules in [Restore Archives](../archive/restore.md#overwrite-an-existing-restore-target). |
| `Cannot restore the backup chain of …` | An earlier backup of the chain is missing or changed. | See the recovery rows in [Back Up A Product With Incremental Backups](../archive/incremental-backups.md#failure-recovery). |

## Limits

The archive must be a local file. The examples read on the machine that holds the
archives. This page does not cover archives on a remote object store.

A copied release has no historical-read API. You cannot open release 1.0.0 of the live
product. `product.release.open_store(version)` raises `ReleaseNotPinnedError` for a copied release. Open the archive file, or a copy that you restored from it.
To read a pinned release, see [Read A Pinned Release](read-a-pinned-release.md).

A release made with `--retain-versions` or with a `--output` that is not a zip file has no zip archive for this procedure. See [Create A Release](create.md).

## Next Steps

- **Task:** [Inspect And Validate Archives](../archive/inspect.md). Read the metadata of an archive before you open it.
- **Task:** [Restore Archives](../archive/restore.md). Restore options, target rules and recovery.
- **Task:** [Verify A Release](verify.md). Find a lost or changed archive of a release.
