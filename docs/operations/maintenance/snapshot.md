# Snapshot Metadata

Use `firecube snapshot` to capture the metadata documents of a product, to
compare two captures and to put a capture back.

A snapshot is a byte-exact copy of the Zarr metadata documents and of the
control-plane documents of the product. It holds no chunk bytes. It does not
prove that the chunks decode under an older metadata image. No command removes
a snapshot.

## Prerequisites

- Stop every writer of the product. A writer that runs during `snapshot take`
  or `snapshot restore` can make the result mix states. See
  [Maintenance Operations](index.md#prerequisites).
- Make sure that the store records a product label. A store that Firecube did
  not write records none. Run `firecube adopt` on it first. See
  [Adopt A Foreign Store](adopt-a-foreign-store.md).

## Take A Snapshot

```bash
firecube snapshot take \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output resembles:

```text
Snapshot:     a899640037411f64…
Parent:       -
Manifest:     905e4db085a7c417…
Taken:        2026-11-04T00:31:43+00:00
Consistency:  observation
Trigger:      cli
Run:          -
Inventory:    none
```

The sample shortens each identifier. Firecube prints 64 hexadecimal digits.

The command reads no chunk. It creates the directory `.firecube/metadata/` in
the store and writes nothing else. The
[Control-Plane Spec](../../reference/control-plane-spec.md#metadata-snapshots-metadata)
describes the layout of that directory.

Add `-f json` to print the record as JSON with sorted keys.

## Take A Snapshot With An Inventory

Add `--inventory` to record the size and the sha256 digest of every object. A
rechunk uses such a snapshot as the reference for its source. See
[Rechunk A Zarr Product](../zarr-rechunk.md#the-source-gate).

```bash
firecube snapshot take \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --inventory
```

The output has the same lines as above. The `Inventory` line shows the
identifier of the inventory instead of `none`.

The command reads every object of the product, chunks included, and hashes each
object in blocks. The run time grows with the size of the store. The inventory
lists every object except the files under `.firecube/claims/` and the write
temporaries. The command stores the inventory as a file in
`.firecube/releases/inventories/`. The record of the snapshot names that file.

The command reads the metadata documents before and after it hashes the
objects. If a metadata document changed in between, the command writes nothing
and exits 1. Stop every writer first. The inventory is a coherent cut only while
no writer runs.

With `--dry-run`, the command hashes every object and prints their count. It
writes nothing:

```text
Dry run: nothing is written.
Label:        MY_PRODUCT (recorded)
Documents:    3
Parent:       -
Manifest:     1ce8a782c18f694fbb2a4dd3ccfce07bf0b7c6e53b14f67a583739d587068b7b
Would write:  up to 3 blobs, one manifest, one record and refs/latest.json; an existing blob is kept
Inventory:    would write one digest inventory of 23 objects
```

## Preview A Snapshot

Add `--dry-run` to `snapshot take`. The command prints the number of documents,
the manifest and the parent that the snapshot would record. It writes nothing.

```bash
firecube snapshot take \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --dry-run
```

Expected output resembles:

```text
Dry run: nothing is written.
Label:        MY_PRODUCT (recorded)
Documents:    7
Parent:       -
Manifest:     bfb4d73c990e06806cb6a2524a051c7468785fe6d10f625deae2ac7f3cdfd074
Would write:  up to 7 blobs, one manifest, one record and refs/latest.json; an existing blob is kept
```

## Read The Consistency

The `Consistency` line shows how far you can trust a snapshot:

- `observation`: the command took no claim. A writer that runs at the same time
  can make the snapshot mix states.
- `coherent`: a maintenance run took the snapshot while it held the exclusive
  claim. The claim refuses the Firecube writers that check it. It does not stop
  the writers listed in [Maintenance Operations](index.md#prerequisites).

`snapshot take` always makes an `observation`. `zarr metadata set`,
`zarr metadata apply`, `snapshot restore` and `release create` make `coherent`
snapshots. See [Change Zarr Metadata](zarr-metadata.md),
[Restore A Snapshot](#restore-a-snapshot) and
[Create A Release](create-a-release.md).

## List Snapshots

```bash
firecube snapshot list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

The command prints one line per snapshot, oldest first:

```text
363fbaab31068ed2d347027317e7d2cc95cfbe5117b86a1ca73a8c3ece67d9cb  2026-11-11T17:27:11+00:00  observation  cli  run=-
0be50a13394310185f0d04a0ba6d500bb555f9ec74e3a358908962e3ac589645  2026-11-11T17:27:12+00:00  coherent  zarr-metadata-revision-before  run=zarr-metadata-revision-2041fd85-601d-4140-b158-637ed7102c45
```

A product with no snapshot prints `No metadata snapshots` and exits 0.

## Show One Snapshot

Pass the full 64-digit identifier from `snapshot list`, or `latest`.

```bash
firecube snapshot show latest \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Expected output resembles:

```text
Snapshot:     0be50a13394310185f0d04a0ba6d500bb555f9ec74e3a358908962e3ac589645
Parent:       363fbaab31068ed2d347027317e7d2cc95cfbe5117b86a1ca73a8c3ece67d9cb
Manifest:     7a6d466a97073c1cfa9123dafe021d035ba1078ccd150c548efa9c7338f4b78c
Taken:        2026-11-11T17:27:12+00:00
Consistency:  coherent
Trigger:      zarr-metadata-revision-before
Run:          zarr-metadata-revision-2041fd85-601d-4140-b158-637ed7102c45
Inventory:    none
Documents:    3
  .firecube/schema.json  firecube_schema  87 B  sha256:6986a755f962
  temperature/zarr.json  v3_array  714 B  sha256:0bf3d65fdb72
  zarr.json  v3_group  1200 B  sha256:40b77dfff251
```

## Compare Two Snapshots

```bash
firecube snapshot diff <before-id> latest \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

Each of the two arguments is a full identifier or `latest`. A metadata revision
takes a snapshot before it writes and none after. To compare the state before a
metadata revision with the state after it, run `snapshot take` after the
metadata revision. Then compare the before snapshot of the metadata revision
with `latest`. Expected output
resembles:

```text
Before:  0be50a13394310185f0d04a0ba6d500bb555f9ec74e3a358908962e3ac589645
After:   7f47d0a046c01459ff7284e14bcb6f1da9658ce084082f884d1b642bac1e9d23
~ zarr.json
Nodes:
  Node: (root)
    attribute added: firecube_last_modifier = {"at": "2026-11-11T17:27:12.147200+00:00", "distribution": "firecube", "operation": "zarr_metadata_revision", "run_id...
    attribute added: title = "Daily"
```

The first block lists the changed documents. `+` marks an added document, `-`
a removed document and `~` a changed document.

The `Nodes:` block lists the changes inside each node document. Firecube
shortens a long value in this listing.

If the snapshots are equal, the command prints `No differences`. The command
exits 0 whether or not the snapshots differ.

## Restore A Snapshot

Use `snapshot restore` to put the Zarr metadata documents of a snapshot back
onto the product. A typical use is the undo of a metadata revision: restore the
snapshot that the run of the metadata revision took before it wrote.

The command writes only Zarr documents outside `.firecube/`. It writes a
document only if its bytes differ from the bytes in the snapshot. It removes a
`.zattrs` or `.zmetadata` that the snapshot lacks, in a node that both hold. It
writes no chunk. It writes no control-plane document and no `firecube_last_modifier`
stamp on the root. A restore keeps the bytes of a consolidated image from the
snapshot. It rebuilds an image that is stale. See [Know The Limits](#know-the-limits).

### Preview A Restore

Add `--dry-run`. The command lists the documents that it would write and remove.
It takes no claim and writes nothing. It goes through the same admission as the
real run. A held claim, an unfinished run or a damaged run refuses it with
exit 1, and the message names the claim owner or the run.

On a store with no control plane, the dry run refuses like the real run if the
documents differ from the snapshot. It exits 1. Run `firecube adopt` first.

```bash
firecube snapshot restore <snapshot-id> \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --dry-run
```

Expected output resembles:

```text
would write zarr.json (consolidated image)
```

A line starts with `would write` or `would remove`. The line of a consolidated
image ends with `(consolidated image)`.

### Run The Restore

Pass the full 64-digit identifier from `snapshot list`. The command refuses the
alias `latest` and exits 1. A restore takes a snapshot of its own, so `latest`
would name another snapshot when you run the command again.

Off a terminal, the command exits 2 and writes nothing until you add
`--yes-i-really-mean-it`. On a terminal, it asks for confirmation.

```bash
firecube snapshot restore <snapshot-id> \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --yes-i-really-mean-it
```

Expected output resembles:

```text
before snapshot f431de034b819ee1…
will write zarr.json (consolidated image)
restored snapshot d32fc7ca5ed70f3e…: 1 documents changed in run snapshot-restore-3ec87d3c-…
```

The run does these steps, in this order:

1. It refuses the run if another claim, an unfinished run or a damaged run exists.
2. It takes the exclusive maintenance claim of the product.
3. It records the start of a maintenance run with the id prefix `snapshot-restore-`.
4. It takes a `coherent` snapshot, the before snapshot. Its trigger is `snapshot-restore-before`.
5. It plans the writes again and records the journal of the keys that it rewrites.
6. It writes the documents. The root image comes last.
7. It records the end of the run and releases the claim.

The before snapshot is the way back. To undo the restore, restore the
identifier on the `before snapshot` line. The run takes no snapshot after the
writes. The undo puts back the documents of the before snapshot. A consolidated
image that the restore rebuilt can differ in bytes from the image of the
snapshot, and so can its undo.

If the product already holds the documents of the snapshot, the command prints
`product MY_PRODUCT holds the documents of snapshot …; nothing is written`. It
exits 0, takes no claim and records no run. The command prints this line only
after the admission of step 1. A held claim or an unfinished run refuses the
command with exit 1 even then.

With `-f json`, the progress lines go to stderr. Stdout holds one object with
the keys `outcome`, `run_id`, `snapshot`, `before_snapshot`, `documents` and
`removed`. The outcome is `restored`, `current` or `dry-run`.

### Check The Layout Rule

A restore puts back metadata only. It does not change the chunks. Metadata over
a changed layout makes the chunks read wrong. The command therefore compares the
layout of each node in the snapshot with the live node. It refuses, exits 1 and
writes nothing in these cases:

- An array or group exists now that the snapshot lacks, or the reverse.
- A node changed one of these layout facts:
  - the Zarr format or the node type
  - the shape, the chunk grid or the shards
  - the codecs, the data type or the chunk key encoding
  - the fill value
- The snapshot or the live product holds both Zarr v2 and Zarr v3 metadata
  documents. Finish or run again the interrupted `zarr upgrade` first.
- The snapshot does not exist.

Example of a layout refusal:

```text
Error: Snapshot d32fc7ca… is not restored onto product MY_PRODUCT: the data layout changed since it was taken (temperature: shape changed). Its metadata over the changed layout would make the chunks read wrong. No Zarr document is written.
```

A change of attributes is not a layout change. The restore puts such attributes
back.

### Know The Limits

- A consolidated image keeps the bytes of the snapshot if they parse to the
  image that Firecube rebuilds. Otherwise the run writes the rebuilt image.
- If Firecube cannot rebuild an image, it keeps the bytes of the snapshot and
  does not check them.
- Each removal checks the digest that the plan read. If a document changed after
  the plan, the run stops with a state error. Removals that ran before the stop
  stay removed.
- The restore puts metadata back and never checks or restores chunk data. A chunk
  that changed after the snapshot stays as it is. Check the chunks yourself.
- The restore does not check the consistency of the snapshot. A snapshot from
  `snapshot take` can mix states. Restore a `coherent` snapshot where you can.

### Rerun After An Interrupt

A rerun never resumes a restore. Run the same command again with the same
snapshot identifier. The rerun plans from the live documents and converges on
the documents of the snapshot, apart from a rebuilt consolidated image. It takes
a new before snapshot.

The run records its start first, then its journal, then its first write to the
store. The state after an interrupt depends on how the run stopped:

- If you press Ctrl-C, the command exits 130. Firecube records the run as
  failed and releases the claim. Run the command again. The rerun needs no
  abandon.
- If a kill stops the process, the run stays started and the claim stays held.
  The next restore refuses with exit 1. Follow the row of `snapshot restore` in
  the table of
  [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run).
  An abandon by `--run-id` alone leaves the attempt marker, and the rerun is
  refused until the sweep removes it.

Another claim or an unfinished run refuses the restore with exit 1.

### Restore And Metadata Revisions

A restore puts back the values of attributes. The attributes that a metadata
revision wrote can change with it. Firecube records which keys the restore wrote
to a different value. It records them when the restore completes.

If a restore writes a different value for a key that a metadata revision wrote,
Firecube marks that metadata revision as undone. `zarr metadata list` shows the
state `undone` and names the rewritten keys. `zarr metadata apply` applies an
undone metadata revision again and exits 0.

If a restore writes the same value that the metadata revision wrote, nothing
changes. The metadata revision stays applied, and `zarr metadata apply` reports
that it is already applied. If a later restore writes the value of the metadata
revision back, the metadata revision counts as applied again.

`zarr metadata apply` also checks the documents. They must be in the planned
after state of the latest completed run with the same options. If they are in
any other state, including the planned before state, the command exits 1 and
writes nothing. See
[Apply A Metadata Revision Again After A Restore](zarr-metadata.md#apply-a-metadata-revision-again-after-a-restore).

Firecube compares the values as canonical JSON. The order of keys does not
matter, and `NaN` equals `NaN`. The value `true` is not the value `1`.

A restore that completes and rewrites only some of the keys still marks the
metadata revision as undone.

An interrupted restore is different. Firecube does not count the keys of a
restore that did not complete. The journal of that restore still names them.
The restore can have written all the keys of a metadata revision before it
stopped. Then the documents already match the snapshot.

A rerun of the same snapshot then records a run that writes no document. Firecube
reads the keys from the journal of the failed or abandoned restore. The run
completes. `zarr metadata list` then shows the metadata revision as undone.
`zarr metadata apply` applies it again. After a kill, recover the started run
before the rerun. See [Rerun After An Interrupt](#rerun-after-an-interrupt).

See [Change Zarr Metadata](zarr-metadata.md) and
[Change The Metadata Of An Adopted Store](change-metadata-of-an-adopted-store.md).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `is not a snapshot id: expected 64 lowercase hex digits` | The argument is a prefix or contains capital letters. | Copy the full identifier from `snapshot list`, or pass `latest`. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. The command wrote nothing. | Run `firecube adopt`. |
| `No metadata snapshots` | The product has no snapshot. | Run `snapshot take`. |
| Exit 1 from `show` or `diff` | The identifier names no snapshot of this product. | Run `snapshot list` and copy an identifier. |
| A snapshot that mixes old and new values | A writer ran while `snapshot take` read the documents. | Stop the writers. Take the snapshot again. |
| `names no fixed snapshot` (exit 1) | You passed `latest` to `snapshot restore`. | Pass the full identifier from `snapshot list`. |
| `Confirmation required: snapshot restore changes the store` (exit 2) | The command has no terminal and no `--yes-i-really-mean-it`. | Add the flag, or add `--dry-run`. |
| `the data layout changed since it was taken` (exit 1) | A node appeared or vanished, or its layout changed. The restore wrote nothing. | Restore a snapshot that matches the layout. |
| `holds both Zarr v3 and v2 metadata` (exit 1) | An interrupted `zarr upgrade` left both formats. The restore wrote nothing. | Finish or run the upgrade again. |
| `Cannot run … for product …: active write claim(s) exist` (exit 1) | A run holds the claim, or a kill left it. A dry run refuses alike. | Follow [Recover Runs And Claims](../chunk-manager/recover.md). |
| `--inventory` exits 1 and names a changed document | A metadata document changed while the command hashed the objects. | Stop the writers. Run the command again. |

## Next Steps

- **[Change Zarr Metadata](zarr-metadata.md)** — change attributes and get a coherent snapshot of the state before the change
- **[Rechunk A Zarr Product](../zarr-rechunk.md)** — copy a product into another layout from a snapshot with an inventory
- **[Create A Release](create-a-release.md)** — bind a coherent snapshot to a version name
- **[Verify A Release](verify-a-release.md)** — find out whether the artifact or the version pins of a release still equal its inventory
- **[Maintenance Operations](index.md)** — overview of the command groups
