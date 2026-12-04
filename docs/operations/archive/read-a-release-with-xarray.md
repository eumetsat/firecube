# Read An Archive With Xarray

Analysts use this task to read the data of a copied release or an incremental archive with xarray. After it, you hold an xarray dataset of the state that the archive holds.

## Before You Begin

- Activate an environment that has Firecube, xarray and zarr. The steps ran with xarray 2026.7.0 and zarr 3.2.1.
- Hold the archive as a local file. A copied release writes a full zip archive. See [Create A Copied Release](../releases/create-a-copied-release.md).
- Know where the arrays sit. The line `Groups` of `archive info` lists the groups.

!!! warning "An incremental archive reads as `nan` in place"
    Do not open an incremental archive in place. A chunk that the archive does not hold reads as the fill value. Restore the chain, then open the restored store.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The copied release is `releases/quickstart_plugin-1.0.0.zip`. The incremental archive is `archives/quickstart_plugin-since-1.0.0.zip`. [Create An Incremental Archive](create-an-incremental-archive.md) writes it.

## Step 1: Read The Mode Of The Archive

Read the marker of the release archive. The line `Mode` reads `full`. The line `Groups` names the group `default`.

```bash
firecube archive info \
  --archive "file://${PWD}/releases/quickstart_plugin-1.0.0.zip"
```

```text
Path:           /tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
Format:         zip
Size:           0.03 MB
Entries:        33
Mode:           full
Version:        1.0.0
Previous release: -
Previous backup URI: -
Deleted keys:   0
Groups:         (root), default
Control-plane:  present

Group: default
  Variables:
    firecube_timestamp_state: shape=[3] dtype=uint8 chunks=[3] codec=zstd
    humidity_pct: shape=[3, 2, 3] dtype=float64 chunks=[3, 2, 3] codec=zstd
    latitude: shape=[2] dtype=float64 chunks=[2] codec=zstd
    longitude: shape=[3] dtype=float64 chunks=[3] codec=zstd
    temperature_c: shape=[3, 2, 3] dtype=float64 chunks=[3, 2, 3] codec=zstd
    timestamp: shape=[3] dtype=int64 chunks=[3] codec=zstd
```

An archive that `archive create --since` wrote reads `Mode: incremental`. Go to step 3 for it.

## Step 2: Open A Full Archive In Place

Open the zip file with `zarr.storage.ZipStore`. Pass the group and `consolidated=False`. The sizes show the state of the release.

```bash
python - <<'PY'
import xarray as xr
import zarr

store = zarr.storage.ZipStore("releases/quickstart_plugin-1.0.0.zip", mode="r")
ds = xr.open_dataset(store, engine="zarr", group="default", consolidated=False)
print(ds.sizes)
PY
```

```text
Frozen({'timestamp': 3, 'latitude': 2, 'longitude': 3})
```

## Step 3: Restore An Incremental Archive

Name the incremental archive. The command follows the chain down to the full archive and writes the newest state.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/quickstart_plugin-since-1.0.0.zip" \
      --target "file://${PWD}/restored/quickstart_plugin-chain.zarr"
    ```

    ```text
    Zarr restored: /tmp/firecube-docs/restored/quickstart_plugin-chain.zarr
      Groups: default
      Variables: default/firecube_timestamp_state, default/humidity_pct, default/temperature_c
      Coordinates: default/latitude, default/longitude, default/timestamp
      Control-plane: restored
    ```

=== "Python"

    {{ python_example("restore_archive", "restore-chain") }}

For the rules of a chain, see [Restore A Chain Of Archives](restore-a-chain-of-archives.md).

## Step 4: Open The Restored Store

Open the restored directory with the group. The sizes show the state of the product when Firecube wrote the incremental archive. The product holds one more timestamp than the release.

```bash
python - <<'PY'
import xarray as xr

ds = xr.open_dataset(
    "restored/quickstart_plugin-chain.zarr",
    engine="zarr",
    group="default",
    consolidated=False,
)
print(ds.sizes)
PY
```

```text
Frozen({'timestamp': 4, 'latitude': 2, 'longitude': 3})
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Frozen({})` and two `ZarrUserWarning` lines about `.firecube` and `firecube-archive.json` | The call has no `group=`, and the arrays sit in a group. | Add `group="<name>"`. |
| `RuntimeWarning: Failed to open Zarr store with consolidated metadata` | The call has no `consolidated=`, and the archive holds no consolidated metadata. | Pass `consolidated=False`. |
| Values read as `nan` | The archive is incremental, and the open misses its unchanged chunks. | Restore the chain. See step 3. |
| `Target Zarr already exists: …` | The restore target exists. | Choose a new target, or see [Overwrite An Existing Archive Or Restore Target](overwrite-an-existing-archive-or-restore-target.md). |
| `Cannot restore the backup chain of …` | An earlier archive of the chain is missing or changed. | See [Restore A Chain Of Archives](restore-a-chain-of-archives.md#failure-recovery). |

## What's Next

- **Task:** [Inspect An Archive](inspect.md) reads the metadata of an archive before you open it.
- **Task:** [Restore An Archive](restore-an-archive.md) writes a full archive back to a Zarr store.
- **Task:** [Read A Pinned Release From Python](../releases/read-a-pinned-release.md) opens a release that copies no bytes.
- **Concept:** [Zarr Metadata](../../concepts/zarr-products/zarr-metadata.md) explains the consolidated metadata of a product.
