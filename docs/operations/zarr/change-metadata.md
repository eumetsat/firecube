# Change Zarr Metadata

This page is for operators who must change an attribute of a finished Zarr product. After it, you can use `firecube zarr metadata set` to change attributes in the metadata documents of a product. To apply a Zarr metadata revision that a plugin installs, see [Apply A Zarr Metadata Revision](apply-a-metadata-revision.md). A Zarr metadata revision changes metadata only. It cannot move or rewrite a chunk.

A real run has these properties:

- It runs under the exclusive maintenance claim of the product.
- It is one maintenance run, journaled before the first write.
- It takes one coherent snapshot before the change. It takes no snapshot after the change.
- It sets the root attribute `firecube_last_modifier`.

## Prerequisites

- Stop every writer of the product. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- Make sure that the product records a product label and has a control plane. If it has none, run `firecube adopt` first. See [Product Label](../../concepts/product-label.md).

The command `zarr metadata set` needs no installed Zarr metadata revision. Each call makes an ad-hoc metadata revision. Firecube generates its identifier.

## Preview A Run

Add `--dry-run` to print the plan. A dry run takes no claim and writes
nothing, not even `.firecube/`. It goes through the same admission as a real
run. A held claim, an unfinished run or a damaged run refuses it with exit 1.
The message names the claim owner or the run.

```bash
firecube zarr metadata set title="Daily temperature" \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --dry-run
```

Expected output for a Zarr v2 store with a consolidated `.zmetadata`:

```text
set /:title
class /:title: descriptive, allowed
write .zattrs
write .zmetadata (consolidated image)
planned outcome: executed
```

A Zarr v3 store with consolidated metadata in the root `zarr.json` prints one
`write` line instead of two:

```text
write zarr.json (consolidated image)
```

Each `set` or `remove` line names the node and the attribute. Each `class`
line shows how Firecube classes the attribute and whether it allows the
change. Each `write` line names a document that the run rewrites. The last
line starts with `planned outcome:`.

A Zarr metadata revision rewrites the consolidated image that the store already
has. It never creates one. An ingest that grows an array leaves the image stale.
Run `firecube zarr metadata consolidate` to refresh every image from the live
documents. The command writes no chunk. See
[Refresh The Consolidated Metadata Of A Zarr Product](consolidate-metadata.md).

## Run The Change

Run the same command without `--dry-run`. On a terminal, the command asks for
confirmation. Off a terminal, the command exits 2 and writes nothing until you
add `--yes-i-really-mean-it`:

```bash
firecube zarr metadata set title="Daily temperature" \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --note "add the title" \
  --yes-i-really-mean-it
```

The refusal without the flag reads:

```text
Error: Confirmation required: zarr metadata set changes the store. Re-run with --yes-i-really-mean-it, preview it with --dry-run, or run interactively.
```

Expected output for a Zarr v2 store with a consolidated `.zmetadata`:

```text
set /:title
class /:title: descriptive, allowed
write .zattrs
write .zmetadata (consolidated image)
outcome: executed
before snapshot 3c2a74211f168254bcbe4bc4a71c9fa32721542643a9ad4f249bfae117a21a4f
wrote 2 of 2 planned documents
step firecube:ad-hoc-9f0b2648-4780-46f0-a2d9-a4d21338e2ea executed in run zarr-metadata-revision-ee7b785f-232f-425c-8155-2998078a69ed
```

Expected output for a Zarr v3 store with consolidated metadata:

```text
set /:title
class /:title: descriptive, allowed
write zarr.json (consolidated image)
outcome: executed
before snapshot 1819249d6a0ffd4f…
wrote 1 of 1 planned documents
step firecube:ad-hoc-08b3c4b2-… executed in run zarr-metadata-revision-1996639a-…
```

The run takes the before snapshot and no other snapshot. The journal of the run
holds the bytes that the run writes.

### Choose The Attributes

The command `zarr metadata set` takes these arguments and options:

| Argument or option | Meaning |
|---|---|
| `KEY=JSON` | Set an attribute. Repeat the argument for more attributes. |
| `--remove KEY` | Remove an attribute. Repeat the option for more attributes. |
| `--node PATH` | Change this node. The default is the root group. |
| `--note TEXT` | Keep free text in the record of the change. |
| `--allow CLASS` | Also change attributes of the class `interpretation` or `unknown`. |

Firecube reads the part of `KEY=JSON` after the first `=` as JSON. A value that
is not valid JSON is a string. Then `title=Daily` sets the string `Daily`,
`product_version=2` sets the number 2, and `'valid_range=[0, 400]'` sets a list.
Quote a value that holds a space or a bracket.

The command refuses a call that gives no `KEY=JSON` and no `--remove`. It also
refuses a call that gives the same key twice.

### Know What The Command Records

Each call is one ad-hoc metadata revision. Firecube generates its id as
`firecube:ad-hoc-<uuid>`. You never choose the id. A second call is a new
metadata revision with a new id, even when you give the same attributes.

The record of the run keeps your `--note`, the id, the distribution `firecube`
and the version `ad-hoc`. Read the records with `zarr metadata list`:

```bash
firecube zarr metadata list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

The row of an ad-hoc change ends with the mark `ad-hoc` and the note:

```text
2026-11-11T16:24:19+00:00  zarr-metadata-revision-ee7b785f-…  firecube:ad-hoc-9f0b2648-…  firecube ad-hoc  executed  complete  ad-hoc  note="add the title"
```

The option `--format json` adds the keys `ad_hoc`, `note` and `changed_keys`.
The key `changed_keys` lists each `node_path` and `key` that the run changed.

If a plugin produced the store, `zarr metadata set` prints one warning to
stderr. It does so on a dry run too. The warning is not part of the JSON output.

```text
Warning: plugin precip_daily produced this store. A rebuild from plugin code does not reproduce this ad-hoc change; firecube zarr metadata list marks it.
```

A store that you adopted has no plugin and gets no warning.

## Verify

1. Read the recorded runs with `zarr metadata list`, as in [Know What The Command Records](#know-what-the-command-records). The columns are the time, the run, the metadata revision, the distribution and version, the outcome and the status. The outcome is `executed` or `adopted`. The row of an ad-hoc change ends with `ad-hoc` and its note. The list has one row for each recorded run. A failed or abandoned run is in the list with its status.
2. Take a snapshot of the changed store with `firecube snapshot take`. The run took no snapshot after the change.
3. Compare the before snapshot of the run with the new snapshot. The identifier of the before snapshot comes from the run output. The diff lists your attribute and `firecube_last_modifier`. It lists no other change. See [Compare Two Snapshots](snapshots/compare.md).

## Allow A Refused Change

Firecube sorts each attribute that a metadata revision sets or removes into a
class. The class decides whether the run accepts the change.

| Class | Examples | Rule |
|---|---|---|
| physical | `_ARRAY_DIMENSIONS`, `_FillValue`, every name that starts with `firecube_` | Firecube never changes it. No flag overrides this. |
| interpretation | `units`, `calendar`, `scale_factor`, `add_offset` | Firecube refuses it unless you pass `--allow interpretation`. |
| descriptive | `title`, `summary`, `history`, `long_name` | Firecube allows it. |
| unknown | Any other name | Firecube refuses it unless you pass `--allow unknown`. |

The [classifier table](../../guides/plugins/write-a-zarr-metadata-revision.md#choose-the-attributes-a-metadata-revision-changes)
lists every name of each class.

An interpretation attribute changes how a reader decodes the values. Pass the
override only when you know that the stored values match the new attribute.

Example of a refusal on a Zarr v3 store:

```text
class precip_rate:valid_range: interpretation, refused
Error: Step firecube:ad-hoc-a1ee14c1-8bf3-41c2-b502-09f3e39ff5d7 changes attributes it may not change: precip_rate:valid_range (interpretation). Pass --allow interpretation to change them.
```

Firecube records each allowed override in the metadata of the run.

## Change An Attribute Again

Every call of `zarr metadata set` is a new ad-hoc metadata revision. It never
matches an earlier run. To change an attribute later, call the command again:

```bash
firecube zarr metadata set title="Weekly temperature" \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --yes-i-really-mean-it
```

The output is that of a first run, with a new id and a new run id. A snapshot restore can undo an ad-hoc metadata revision. See [Apply A Metadata Revision Again After A Restore](apply-a-metadata-revision.md#apply-a-metadata-revision-again-after-a-restore).

A later ingest can replace a value that you set. See [Attributes After A Metadata Revision](../../concepts/zarr-products/attributes-after-metadata-revision.md).

## Recover From An Interrupted Run

A hard kill can leave the exclusive claim and an unfinished run in place.
[Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run)
owns the recovery. Follow the row of `zarr metadata set` in its table.

[Interrupt And Kill](../../concepts/maintenance-runs.md#interrupt-and-kill)
states what Ctrl-C leaves behind. After Ctrl-C, run the command again. A run of
`zarr metadata set` has a generated id, so no call resumes it. A new call is a
new run.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The store was not written by Firecube and is not adopted. The run wrote nothing. | Run `firecube adopt`. See [Product Label](../../concepts/product-label.md). |
| `Confirmation required: zarr metadata set changes the store` (exit 2) | The run is off a terminal and has no `--yes-i-really-mean-it`. | Preview with `--dry-run`. Then add `--yes-i-really-mean-it`. |
| `Cannot run … for product …: active write claim(s) exist` (exit 1) | Another run or a crash holds the claim. A dry run refuses alike. | Follow [Recover From An Interrupted Run](#recover-from-an-interrupted-run). |
| `changes attributes it may not change: … (interpretation)` | The metadata revision touches an interpretation attribute. | Pass `--allow interpretation`, or change the metadata revision. |
| `changes attributes it may not change: … (unknown)` | The attribute is in no list. | Pass `--allow unknown`, or use a descriptive name. |
| `changes attributes it may not change: … (physical)` | The metadata revision touches a physical attribute. | Remove the attribute from the metadata revision. No flag overrides this. |
| `the store has no node at '…'` | `--node` names a node that does not exist. | Read the paths in `snapshot show latest`. |
| `holds its own consolidated metadata` | A sub-group has a consolidated image. | Remove that image. Keep the root image only. |
| `give at least one KEY=JSON to set or one --remove KEY` (exit 2) | The call of `zarr metadata set` names no attribute. | Give a `KEY=JSON` or a `--remove KEY`. |

The symptoms of `zarr metadata apply` are in
[Failure Recovery](apply-a-metadata-revision.md#failure-recovery).

## Next Steps

- **[Zarr Products](index.md)** — choose another command for a finished product
- **[Apply A Zarr Metadata Revision](apply-a-metadata-revision.md)** — apply a metadata revision that a plugin installs
- **[Attributes After A Metadata Revision](../../concepts/zarr-products/attributes-after-metadata-revision.md)** — learn what a later ingest does to a changed attribute
- **[Snapshots](snapshots/index.md)** — take and compare snapshots
- **[Refresh The Consolidated Metadata Of A Zarr Product](consolidate-metadata.md)** — refresh the consolidated image after an append
- **[Create A Release](../releases/create.md)** — name the state after the change
- **[Change Metadata Of An Adopted Store](change-metadata-of-an-adopted-store.md)** — tutorial on a store that xarray wrote
- **[Recover Runs And Claims](../chunk-manager/recover.md)** — claim and run recovery in detail
