# Change Zarr Metadata

Use `firecube zarr metadata set` to change attributes in the metadata documents
of a product. Use `firecube zarr metadata apply` to apply a Zarr metadata
revision that a plugin installs. A Zarr metadata revision changes metadata only.
It cannot move or rewrite a chunk.

A real run has these properties:

- It runs under the exclusive maintenance claim of the product.
- It is one maintenance run, journaled before the first write.
- It takes one coherent snapshot before the change. It takes no snapshot after
  the change.
- It sets the root attribute `firecube_last_modifier`.

## Prerequisites

- Stop every writer of the product. See
  [Maintenance Operations](index.md#prerequisites).
- Make sure that the product records a product label and has a control plane.
  If it has none, run `firecube adopt` first. See
  [Adopt A Foreign Store](adopt-a-foreign-store.md).
- To apply a Zarr metadata revision from a plugin, find its identifier. List the
  installed Zarr metadata revisions:

  ```bash
  firecube zarr metadata revisions
  ```

  Expected output resembles:

  ```text
  my-plugin:0.1.0->0.2.0  my-plugin  0.2.0
  ```

  Each line shows the identifier, the distribution that provides it and
  its version. The command needs no product.

The command `zarr metadata set` needs no installed Zarr metadata revision. Each
call makes an ad-hoc metadata revision. Firecube generates its identifier.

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
[Refresh The Consolidated Metadata Of A Zarr Product](../zarr-metadata-consolidate.md).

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

### Apply A Metadata Revision From A Plugin

The command `zarr metadata apply` takes the id of an installed metadata
revision. It takes the options `--allow`, `--dry-run` and `--option KEY=VALUE`.
It takes no `--node`, `--remove` or `--note`. A key that you give once to
`--option` is a string. A key that you give more than once is a list in the
order given.

A plugin can order its metadata revisions with `depends_on`. If the store has
not applied a required metadata revision, the command exits 1 and writes
nothing:

```text
Error: step 'cli-test:needs-retitle' needs cli-test:retitle applied first
```

Apply the required metadata revision first. Then run the command again.

The command refuses a plan with a value that JSON cannot carry. Examples are a
numpy array, a set, bytes, a key that is not a string and a value that holds
itself. The command exits 1 at plan time and names the key. A real run writes no
Zarr document and no journal. It has already taken the snapshot before the
metadata revision, so the control plane keeps that snapshot. A dry run takes no
snapshot and writes nothing. Tell the plugin author to give the plan plain JSON
values.

```text
Error: step 'my-plugin:0.1.0->0.2.0' failed to plan: attribute 'valid_count' is not JSON: it holds a ndarray
```

To apply a metadata revision from a plugin, run:

```bash
firecube zarr metadata apply 'my-plugin:0.1.0->0.2.0' \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --yes-i-really-mean-it
```

If the store records no product label, both a real run and a dry run exit 2 and
write nothing:

```text
Error: The product at file:///data/products/MY_PRODUCT.zarr records no product label. Record one with firecube adopt --target file:///data/products/MY_PRODUCT.zarr --product-name <label>.
```

Run `firecube adopt`, then run the command again.

## Verify

1. Read the recorded runs:

   ```bash
   firecube zarr metadata list \
     --target "file:///data/products/MY_PRODUCT.zarr"
   ```

   Expected output resembles:

   ```text
   2026-11-04T00:31:44+00:00  zarr-metadata-revision-2e97c56b-…  my-plugin:0.1.0->0.2.0  my-plugin 0.2.0  executed  complete
   ```

   The columns are the time, the run, the metadata revision, the distribution
   and version, the outcome (`executed` or `adopted`) and the status. The row
   of an ad-hoc change ends with `ad-hoc` and its note. The list has one row
   for each recorded run. A failed or abandoned run is in the list with its
   status.

2. Take a snapshot of the changed store. The run took no snapshot after the
   change.

   ```bash
   firecube snapshot take --target "file:///data/products/MY_PRODUCT.zarr"
   ```

3. Compare the before snapshot of the run with the new snapshot. The
   identifier of the before snapshot comes from the run output.

   ```bash
   firecube snapshot diff <before-id> <new-id> \
      --target "file:///data/products/MY_PRODUCT.zarr"
   ```

   The diff lists your attribute and `firecube_last_modifier`. It lists no
   other change. See [Snapshot Metadata](snapshot.md).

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

## Run A Metadata Revision Again

Every call of `zarr metadata set` is a new ad-hoc metadata revision. It never
matches an earlier run. To change an attribute later, call the command again:

```bash
firecube zarr metadata set title="Weekly temperature" \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --yes-i-really-mean-it
```

The output is that of a first run, with a new id and a new run id.

The rest of this section is about `zarr metadata apply`. Firecube identifies an
applied metadata revision from a plugin by its id and its options. If the latest
completed run used the same options, the command writes nothing and prints:

```text
step my-plugin:0.1.0->0.2.0 already applied by run zarr-metadata-revision-2e97c56b-…
```

If you give other options, the command runs the metadata revision again. It
applies the new options as a new run.

The latest completed run decides. If you give the options of an earlier run
after a run with other options, the command applies them again. If you repeat
the options of the latest run, the command reports `already applied`.

If a run stopped part way, the options must match that run. The
command refuses other options and names the stopped run:

```text
Error: Run zarr-metadata-revision-22053b35-2795-446f-98c4-4bbe292a4049 of step my-plugin:0.1.0->0.2.0 (started) stopped part way with other step options. Run the step with the options of that run to resume it, or abandon it:
  firecube chunks runs abandon --target file:///data/products/MY_PRODUCT.zarr --run-id zarr-metadata-revision-22053b35-2795-446f-98c4-4bbe292a4049 --reason "<reason>"
```

The command exits 1. Run the metadata revision with the options of the stopped
run, or abandon that run. See
[Recover From An Interrupted Run](#recover-from-an-interrupted-run).

A run from an earlier Firecube release records no options digest. It matches
any options.

The same id at another version of its distribution is refused. An upgrade
of the plugin does not allow the id again. The message names both versions:

```text
Error: step 'my-plugin:0.1.0->0.2.0' ran as my-plugin 0.2.0 in run zarr-metadata-revision-873ba7cd-9938-4dfa-9e58-77918a2b303e (complete), and the installed step is my-plugin 0.3.0
```

A metadata revision whose entry point has no distribution is refused. If another
metadata revision or a writer changed the documents of the first run, the
command refuses. It names the documents whose content matches neither the
planned before state nor the planned after state.

Firecube compares every metadata document of the run as canonical JSON, not
only the root document. A change of key order or white space alone does not
block the rerun of an applied metadata revision.

## Apply A Metadata Revision Again After A Restore

A snapshot restore can undo a metadata revision. See
[Snapshot Metadata](snapshot.md). Firecube decides the state of a metadata
revision for each key that it changed. For each key, the latest recorded write
decides. A write is a completed metadata revision or a completed restore.
Firecube compares the values as canonical JSON. Take any key whose latest write
is a restore with a value that differs from the metadata revision. Then `zarr
metadata list` marks the metadata revision `undone`.

A metadata revision that writes the key again after a restore is the latest
write. The restore then no longer counts for that key. The earlier metadata
revision stays `undone` only for the other keys that the restore rewrote.

The wall clock of the start of each run decides which write is the latest. If
the clocks of two hosts differ, a restore that ran later can carry an earlier
start time. The list then does not show the undo. Keep the clocks of the hosts
that run maintenance commands in step.

A restore that comes after several metadata revisions can mark every one of
them `undone`. Each marked metadata revision wrote a value for a key that the
restore rewrote to a different value. This includes the earlier metadata
revisions.

The text row of an undone metadata revision ends with `undone` and the rewritten
keys:

```text
2026-11-12T07:09:34+00:00  zarr-metadata-revision-eef5c5bc-99da-41c3-8756-a43449323451  cli-test:retitle  firecube-test-plugins 0.1.0  executed  complete  undone  rewritten=/:institution, /:title, temp:long_name
```

With `--format json`, the row holds `"state": "undone"` and a `rewritten_keys`
list. Each entry of the list holds a `node_path` and a `key`. A row that is not
undone holds `"state": null` and an empty list.

If a metadata revision is undone, `zarr metadata apply` applies it again and
exits 0. The new run is a new row in the list.

If a restore writes the same value back, the list shows the metadata revision
as applied. This happens when you restore a snapshot that you took while the
metadata revision was in effect.

The list decides the state for each key. The command `zarr metadata apply`
also reads the documents. It reports `already applied` only if two conditions
hold. The metadata revision is not undone. Every document that the latest
completed run with the same options wrote is in the planned after state of that
run. If one document is in any other state, the command exits 1 and writes
nothing:

```text
Error: step 'cli-test:retitle' was applied by run zarr-metadata-revision-df10cead-b9c3-4d19-956e-fde7185be866, and since then: zarr.json hold bytes that are neither the planned before nor after state; restore them or stop the writer that changed them
```

The planned before state of that run is one of these other states. The message
still reads "neither the planned before nor after state" for it. A restore of
the before snapshot of a run that adopted the metadata revision leaves the
documents in that state. The list then shows no undone metadata revision,
because the restore rewrote no key to a different value.

To run the command again, restore a snapshot that holds the documents as a run
of the metadata revision left them. The snapshot can come from any run of that
metadata revision. Take it with `snapshot take` while the metadata revision is
in effect. The command `zarr metadata apply` ignores the attribute
`firecube_last_modifier` of the root group when it compares the documents.

If a killed restore leaves an unfinished run, a rerun of `snapshot restore` refuses.
The message names the unfinished restore run and `chunks runs abandon`. Abandon
the run as in [Give Up An Interrupted Run](#give-up-an-interrupted-run). Then
run `snapshot restore` again.

A restore that rewrites only some keys of the metadata revision also marks it
undone. The list names only the keys that the restore rewrote. An ad-hoc
metadata revision from `zarr metadata set` can be undone too. The mark reaches
only `zarr metadata list` and `zarr metadata apply`.

## Recover From An Interrupted Run

A hard kill can leave the exclusive claim and an unfinished run in place.

If you press Ctrl-C, the command exits 130. Firecube records the run as failed
and releases the claim. Run the command again. A rerun of `zarr metadata apply`
carries on from the journal of the failed run, under a new run id. A new call of
`zarr metadata set` is a new run. Neither needs an abandon.

A run of `zarr metadata set` has a generated id, so a second call never
resumes it. If a hard kill stopped a `set` run, go to
[Give Up An Interrupted Run](#give-up-an-interrupted-run). The steps below
resume a run of `zarr metadata apply` that a hard kill stopped.

1. Make sure that no process of the run is still running.
2. List the claim and the run:

   ```bash
   firecube chunks claims list --target "file:///data/products/MY_PRODUCT.zarr"
   firecube chunks runs list --target "file:///data/products/MY_PRODUCT.zarr" --status started
   ```

3. Clear the claim of the stopped run. Do not abandon the run. A claim
   that is not marked stale needs `--force`:

   ```bash
   firecube chunks claims clear \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --domain MY_PRODUCT:maintenance:exclusive \
     --force --yes-i-really-mean-it
   ```

4. Run the same `zarr metadata apply` command again, with
   `--yes-i-really-mean-it` off a
   terminal. The rerun resumes the journal of
   the interrupted run under the same run id and applies the journaled bytes.
   Example for a run that stopped after the first of two document writes:

   ```text
   resuming the plan of run zarr-metadata-revision-f0e1587e-…
   wrote 1 of 2 planned documents
   step my-plugin:0.1.0->0.2.0 executed in run zarr-metadata-revision-f0e1587e-…
   ```

Firecube never clears a claim on its own.

### Give Up An Interrupted Run

Abandon the run only if you do not want its journal applied. An abandoned run
is excluded from resumption. The next run plans afresh from the
current state of the documents. It uses a new run id and takes a new before
snapshot. It does not apply the bytes of the abandoned run.

```bash
firecube chunks runs abandon \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --run-id <run-id> \
  --reason "metadata revision process killed" \
  --yes-i-really-mean-it
```

This command also releases the claim that the run owns. After it, run the
same command again. For `zarr metadata set`, this is the only way to continue.
If the interrupted run already wrote a document, the new run can report
`outcome: adopted`. The record of the old run stays with the status
`abandoned`.

## Know What An Ingest Does To Changed Attributes

Firecube records no ownership of an attribute that a Zarr metadata revision
changed. An ingest does not compare the declared value with the metadata
revision. The schema rules of the write path still apply, and the paths differ.

- With DirectZarr, an ingest without a slot range and `firecube zarr
  preallocate` write the declared group attributes of the plugin over the
  stored ones. They leave a changed array attribute as it is.
- With DirectZarr, an ingest with `--slot-start` and `--slot-end` on an
  existing cube keeps the stored group attributes. It refuses a declared array
  attribute that differs from the stored one. The error reads `Schema drift for
  group_path='data/data' field="attrs['long_name']": existing='patched'
  spec='test data'`.
- With GenericZarr, an append keeps the stored group attributes and logs the
  warning `Group attributes differ from stored; keeping first-write values`. An
  append adds no new key of the plugin to the stored attributes.
- With GenericZarr, a first write to an existing root group keeps the keys of
  the plugin and the stored keys. If both hold a key, the value of the plugin
  wins. A stored key that the plugin does not set stays.

A value that you set with `zarr metadata set` is therefore lost in two cases.
A first write of a GenericZarr plugin to an existing root group replaces it with
the value of the plugin. A DirectZarr ingest without a slot range does the same
for group attributes.

To keep an attribute that you changed, change the plugin to declare the new
value. Ask the plugin author for this change before the next ingest of either
kind.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The store was not written by Firecube and is not adopted. The run wrote nothing. | Run `firecube adopt`. See [Adopt A Foreign Store](adopt-a-foreign-store.md). |
| `Confirmation required: zarr metadata set changes the store` (exit 2) | The run is off a terminal and has no `--yes-i-really-mean-it`. | Preview with `--dry-run`. Then add `--yes-i-really-mean-it`. |
| `Cannot run … for product …: active write claim(s) exist` (exit 1) | Another run or a crash holds the claim. A dry run refuses alike. | Follow [Recover From An Interrupted Run](#recover-from-an-interrupted-run). |
| `changes attributes it may not change: … (interpretation)` | The metadata revision touches an interpretation attribute. | Pass `--allow interpretation`, or change the metadata revision. |
| `changes attributes it may not change: … (unknown)` | The attribute is in no list. | Pass `--allow unknown`, or use a descriptive name. |
| `changes attributes it may not change: … (physical)` | The metadata revision touches a physical attribute. | Remove the attribute from the metadata revision. No flag overrides this. |
| `the store has no node at '…'` | `--node` names a node that does not exist. | Read the paths in `snapshot show latest`. |
| `no installed Zarr metadata revision has the id '…'` | No installed package provides that metadata revision. | Run `firecube zarr metadata revisions`. Install the plugin that provides it. |
| `stopped part way with other step options` (exit 1) | A run stopped part way, and you gave other options. | Run the metadata revision with the options of the stopped run. Or abandon that run. |
| `ran as … in run …, and the installed step is …` | The id already ran at another version. | Do not run it again. Ask the plugin author for a metadata revision with a new id. |
| `hold bytes that are neither the planned before nor after state` | A later writer changed the documents of an earlier run. | Restore the documents, or stop the writer that changed them. |
| `holds its own consolidated metadata` | A sub-group has a consolidated image. | Remove that image. Keep the root image only. |
| `needs … applied first` (exit 1) | The metadata revision lists a `depends_on` metadata revision that the store has not applied. | Apply the required metadata revision first. |
| `failed to plan: attribute '…' is not JSON` (exit 1) | The plan holds a value that JSON cannot carry. The run wrote nothing. | Ask the plugin author to give plain JSON values. |
| `give at least one KEY=JSON to set or one --remove KEY` (exit 2) | The call of `zarr metadata set` names no attribute. | Give a `KEY=JSON` or a `--remove KEY`. |

## Next Steps

- **[Snapshot Metadata](snapshot.md)** — take and compare snapshots
- **[Refresh The Consolidated Metadata Of A Zarr Product](../zarr-metadata-consolidate.md)** — refresh the consolidated image after an append
- **[Create A Release](create-a-release.md)** — name the state after the change
- **[Change Metadata Of An Adopted Store](change-metadata-of-an-adopted-store.md)** — tutorial on a store that xarray wrote
- **[Recover Runs And Claims](../chunk-manager/recover.md)** — claim and run recovery in detail
