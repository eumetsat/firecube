# Archives

Operators read this page to learn what a zip archive holds and what a restore brings back.

An archive packs a finished Zarr product into one local file. It keeps the bytes of the product. A zip archive also keeps the history that the control plane holds. The option `--archive-format` selects the format, and `zip` is its default.

## The Zip Archive

A zip archive holds the objects of the product byte for byte. Zarr can read a full archive alone with `zarr.storage.ZipStore`. The archive must be a local file.

Firecube builds the file under a temporary name, verifies it and then publishes it under its name. If the product has a control plane, Firecube first takes a snapshot and a digest inventory. A full archive holds exactly the objects of that inventory. The archive leaves out the claims of the product.

## Full And Incremental Archives

A full archive holds every object of its inventory. An incremental archive holds only the objects that are new or changed since an earlier archive. It also holds every Zarr metadata document.

The option `--since` names the earlier state. The value is a copied release in a local zip file, or the snapshot id that an earlier archive printed. A restore needs the whole chain, because an incremental archive alone misses the unchanged chunks.

The figure shows `--since 1.0.0`. Firecube compares the inventory of the release with the inventory of the live product. The new archive holds the objects that differ and every metadata document.

<figure markdown="span">
  ![An incremental archive compares the inventory of release 1.0.0 with the live inventory. It holds the differing objects and the metadata.](../../assets/images/firecube-versions-since-compare-light.svg#only-light){ width="820" loading=lazy }
  ![An incremental archive compares the inventory of release 1.0.0 with the live inventory. It holds the differing objects and the metadata.](../../assets/images/firecube-versions-since-compare-dark.svg#only-dark){ width="820" loading=lazy }
  <figcaption markdown="span">`--since 1.0.0` compares the release inventory with the live inventory. Only the new objects and all metadata go into `2.zip`.</figcaption>
</figure>

### Example: Create An Incremental Archive

The example starts from the copied release `1.0.0` of the product of the learning path. The release artifact is the first link of the chain. The command writes the next link:

```bash
firecube archive create \
  --target "file://${PWD}/out/cube.zarr" \
  --archive "file://${PWD}/archives/cube-since-1.0.0.zip" \
  --since 1.0.0
```

The command exits with status 0. The line `Since` names the release and its artifact as the predecessor:

```text
Archive created: /tmp/firecube-docs/archives/cube-since-1.0.0.zip
  Since: 1.0.0 (predecessor file:///tmp/firecube-docs/releases/cube-1.0.0.zip)
  Snapshot: 76c4d66086fb80441e76113d7fc3e4145d20aee3b16f0c0fc6650f956c4c5bb3
  Size: 0.02 MB
```

## The Archive Marker

Each zip archive of a product with a control plane holds one extra entry, `firecube-archive.json`. The marker names the mode, the predecessor, the inventory, the metadata manifest and the deleted keys. An incremental marker names its predecessor by URI and by digest.

## The Restore Of An Archive

A restore writes an archive into a local target. For an incremental archive, a restore follows the markers down to the full archive. It tests the whole chain before it writes. It deletes the keys that the chain lists as deleted. Then it writes each key once, from the newest archive that holds it.

The figure shows the restore of a chain of three archives, from `3.zip` down to the full archive.

<figure markdown="span">
  ![archive restore follows the markers of 3.zip down to the full archive. It checks the whole chain and then writes the restored product.](../../assets/images/firecube-versions-restore-chain-light.svg#only-light){ width="820" loading=lazy }
  ![archive restore follows the markers of 3.zip down to the full archive. It checks the whole chain and then writes the restored product.](../../assets/images/firecube-versions-restore-chain-dark.svg#only-dark){ width="820" loading=lazy }
  <figcaption markdown="span">Restore checks the whole chain, then writes each key once, from the newest archive that holds it.</figcaption>
</figure>

A restore brings back the Zarr documents, the chunk bytes and the control-plane records. The records include the runs, the snapshots, the inventories and the release records. The restored product takes the label that the archive records. It records the restore itself as a run.

A restore leaves four kinds of entry out. These are the attempt markers, the checkpoint, the guard files and `schema.json`. Firecube folds the checkpoint again from the restored ledger.

## Zip And Tensogram

Firecube writes two archive formats. The table compares them. [Tensogram](tensogram.md) describes its format in full.

| Format | Suffix | Zarr payload and metadata after a restore | Snapshots, inventories and release records after a restore | Runs after a restore | Incremental with `--since` | Selection with `--group`, `--start-date`, `--end-date` and `--variables` | Read without Firecube |
|---|---|---|---|---|---|---|---|
| Zip | `.zip` | Byte for byte | Restored | Restored | Yes | Not available | A full archive opens with `zarr.storage.ZipStore` |
| Tensogram | `.tgm` | Re-encoded, with other array attributes | Not restored | Restored | No, the command exits 2 | Available | The xarray engine `tensogram` opens the file |

!!! note "Limits"
    `archive create` takes a maintenance claim of its own. The claim does not stop other writers, so a running writer can change the product during the archive.

    A chain breaks when one archive is lost, moved or changed.

    An archive of a store with no control plane holds the stored objects only.

    A zip restore writes a local target only.

## What's Next

- **Task:** [Create A Full Archive](../../operations/archive/create-a-full-archive.md) writes a full archive.
- **Task:** [Create An Incremental Archive](../../operations/archive/create-an-incremental-archive.md) writes the next link of a chain.
- **Task:** [Restore An Archive](../../operations/archive/restore-an-archive.md) writes an archive back to a Zarr store.
- **Next concept:** [Tensogram](tensogram.md) explains the Tensogram archive format.
- **Next concept:** [Exclusive Maintenance](../maintenance-runs.md) explains the claim of `archive create`.
