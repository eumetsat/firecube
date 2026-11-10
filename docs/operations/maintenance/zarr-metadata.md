# Change Zarr Metadata

Use `firecube zarr metadata set` to change attributes in the metadata documents
of a product. Use `firecube zarr metadata apply` to apply a Zarr metadata
revision that a plugin installs. A Zarr metadata revision changes metadata only.
It cannot move or rewrite a chunk.

A real run has these properties:

- It runs under the exclusive maintenance claim of the product.
- It is one maintenance run, journaled before the first write.
- It takes a coherent snapshot before the change and one after it.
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
  firecube:set-attrs  firecube  0.1.8
  ```

  Each line shows the identifier, the distribution that provides it and
  its version. The command needs no product.

The built-in Zarr metadata revision is `firecube:set-attrs`. The command
`zarr metadata set` applies it. A plugin can install more.

## Preview A Run

Add `--dry-run` to print the plan. A dry run takes no claim and writes
nothing, not even `.firecube/`.

```bash
firecube zarr metadata set \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --set title="Daily temperature" \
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
has. It never creates one.

## Run The Change

Run the same command without `--dry-run`. On a terminal, the command asks for
confirmation. Off a terminal, the command exits 2 and writes nothing until you
add `--yes-i-really-mean-it`:

```bash
firecube zarr metadata set \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --set title="Daily temperature" \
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
before snapshot fb7ffe6294783fd5b5ea227168566a4e01d0f83c17b00a628eddbc1c458c3567
wrote 2 of 2 planned documents
after snapshot ad48a4d79070aeec27462b37e7979254159e137f964200d6bdac82f30d9e9675
step firecube:set-attrs executed in run zarr-metadata-revision-4b00e9dc-87f8-43be-b76a-d337e8552786
```

Expected output for a Zarr v3 store with consolidated metadata:

```text
set /:title
class /:title: descriptive, allowed
write zarr.json (consolidated image)
outcome: executed
before snapshot f9bdead6fb4b769a…
wrote 1 of 1 planned documents
after snapshot 30d9a1a1041c400e…
step firecube:set-attrs executed in run zarr-metadata-revision-138ff41c-…
```

The command `zarr metadata set` takes these options:

| Option | Meaning |
|---|---|
| `--set KEY=VALUE` | Set an attribute to a string. Repeat the option for more attributes. |
| `--remove KEY` | Remove an attribute. Repeat the option for more attributes. |
| `--node PATH` | Change this node. The default is the root group. |

`zarr metadata apply firecube:set-attrs` takes the same three options. A
metadata revision from a plugin takes `--option KEY=VALUE`. A key that you give
once is a string. A key that you give more than once is a list in the order
given.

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
   2026-11-04T00:31:44+00:00  zarr-metadata-revision-2e97c56b-…  firecube:set-attrs  firecube 0.1.8  executed  complete
   ```

   The columns are the time, the run, the metadata revision, the distribution
   and version, the outcome (`executed` or `adopted`) and the status.

2. Compare the before and after snapshots. The identifiers come from the run
   output.

   ```bash
   firecube snapshot diff <before-id> <after-id> \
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
class /:units: interpretation, refused
Error: Step firecube:set-attrs changes attributes it may not change: /:units (interpretation). Pass --allow interpretation to change them.
```

Firecube records each allowed override in the metadata of the run.

## Run A Metadata Revision Again

Firecube identifies an applied metadata revision by its id and its options. If
the latest completed run used the same options, the command writes nothing and
prints:

```text
step firecube:set-attrs already applied by run zarr-metadata-revision-2e97c56b-…
```

If you give other options, the command runs the metadata revision again. It
applies the new options as a new run. For `firecube:set-attrs`, this lets you
change more attributes later:

```bash
firecube zarr metadata set \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --set title="Weekly temperature" \
  --yes-i-really-mean-it
```

The output is that of a first run, with a new run id.

The latest completed run decides. If you give the options of an earlier run
after a run with other options, the command applies them again. If you repeat
the options of the latest run, the command reports `already applied`.

If a run stopped part way, the options must match that run. The
command refuses other options and names the stopped run:

```text
Error: Run zarr-metadata-revision-22053b35-2795-446f-98c4-4bbe292a4049 of step firecube:set-attrs (started) stopped part way with other step options. Run the step with the options of that run to resume it, or abandon it:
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
command refuses. It names the documents whose bytes match neither the planned
before state nor the planned after state.

## Recover From An Interrupted Run

A crash can leave the exclusive claim and an unfinished run in place.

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

4. Run the same `zarr metadata set` or `zarr metadata apply` command again, with
   `--yes-i-really-mean-it` off a
   terminal. The rerun resumes the journal of
   the interrupted run under the same run id and applies the journaled bytes.
   Example for a run that stopped after the first of two document writes:

   ```text
   resuming the plan of run zarr-metadata-revision-f0e1587e-…
   wrote 1 of 2 planned documents
   after snapshot 0d0f6dfc26c1e630…
   step firecube:set-attrs executed in run zarr-metadata-revision-f0e1587e-…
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
same command again. If the interrupted run already wrote a
document, the new run can report `outcome: adopted`. The record of the old run
stays with the status `abandoned`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `records no product label. Record one with firecube adopt` (exit 2) | The store was not written by Firecube and is not adopted. The run wrote nothing. | Run `firecube adopt`. See [Adopt A Foreign Store](adopt-a-foreign-store.md). |
| `Confirmation required: zarr metadata set changes the store` (exit 2) | The run is off a terminal and has no `--yes-i-really-mean-it`. | Preview with `--dry-run`. Then add `--yes-i-really-mean-it`. |
| `Write-domain claim conflict for …:maintenance:exclusive` | Another run or a crash holds the claim. | Follow [Recover From An Interrupted Run](#recover-from-an-interrupted-run). |
| `changes attributes it may not change: … (interpretation)` | The metadata revision touches an interpretation attribute. | Pass `--allow interpretation`, or change the metadata revision. |
| `changes attributes it may not change: … (unknown)` | The attribute is in no list. | Pass `--allow unknown`, or use a descriptive name. |
| `changes attributes it may not change: … (physical)` | The metadata revision touches a physical attribute. | Remove the attribute from the metadata revision. No flag overrides this. |
| `the store has no node at '…'` | `--node` names a node that does not exist. | Read the paths in `snapshot show latest`. |
| `no installed migration step has the id '…'` | No installed package provides that metadata revision. | Run `firecube zarr metadata revisions`. Install the plugin that provides it. |
| `stopped part way with other step options` (exit 1) | A run stopped part way, and you gave other options. | Run the metadata revision with the options of the stopped run. Or abandon that run. |
| `ran as … in run …, and the installed step is …` | The id already ran at another version. | Do not run it again. Ask the plugin author for a metadata revision with a new id. |
| `hold bytes that are neither the planned before nor after state` | A later writer changed the documents of an earlier run. | Restore the documents, or stop the writer that changed them. |
| `holds its own consolidated metadata` | A sub-group has a consolidated image. | Remove that image. Keep the root image only. |

## Next Steps

- **[Snapshot Metadata](snapshot.md)** — compare the before and after snapshots
- **[Create A Release](create-a-release.md)** — name the state after the change
- **[Change Metadata Of An Adopted Store](change-metadata-of-an-adopted-store.md)** — tutorial on a store that xarray wrote
- **[Recover Runs And Claims](../chunk-manager/recover.md)** — claim and run recovery in detail
