# Apply A Zarr Metadata Revision

This page is for operators who apply a Zarr metadata revision from a plugin to a finished Zarr product. After it, you can apply the metadata revision with `firecube zarr metadata apply`. You can also run it again, apply it again after a restore and recover from an interrupted run. A Zarr metadata revision changes metadata only. It cannot move or rewrite a chunk.

A real run has the same properties as a run of `zarr metadata set`. It runs under the exclusive maintenance claim, takes one snapshot before the change and sets the root attribute `firecube_last_modifier`. See [Change Zarr Metadata](change-metadata.md).

## Prerequisites

- Stop every writer of the product. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- Make sure that the product records a product label and has a control plane. If it has none, run `firecube adopt` first. See [Product Label](../../concepts/product-label.md).
- Find the identifier of the metadata revision. List the installed Zarr metadata revisions:

  ```bash
  firecube zarr metadata revisions
  ```

  Expected output resembles:

  ```text
  my-plugin:0.1.0->0.2.0  my-plugin  0.2.0
  ```

  Each line shows the identifier, the distribution that provides it and its version. The command needs no product.

## Preview A Run

Add `--dry-run` to print the plan. A dry run takes no claim and writes nothing. It goes through the same admission as a real run. See [Preview A Run](change-metadata.md#preview-a-run) for the output and the refusals.

A Zarr metadata revision rewrites the consolidated image that the store already has. It never creates one. If an ingest grew an array, refresh the image first. See [Refresh The Consolidated Metadata Of A Zarr Product](consolidate-metadata.md).

## Run The Metadata Revision

The command `zarr metadata apply` takes the id of an installed metadata revision. It takes the options `--allow`, `--dry-run` and `--option KEY=VALUE`. It takes no `--node`, `--remove` or `--note`. A key that you give once to `--option` is a string. A key that you give more than once is a list in the order given.

To apply a metadata revision from a plugin, run:

```bash
firecube zarr metadata apply 'my-plugin:0.1.0->0.2.0' \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --yes-i-really-mean-it
```

Quote the id, because the shell reads `>`. On a terminal, the command asks for confirmation. Off a terminal, the command exits 2 until you add `--yes-i-really-mean-it`.

If the store records no product label, both a real run and a dry run exit 2 and write nothing. Run `firecube adopt`, then run the command again. See [Product Label](../../concepts/product-label.md).

If the metadata revision changes an interpretation or unknown attribute, pass `--allow` with that class. See [Allow A Refused Change](change-metadata.md#allow-a-refused-change).

### Apply A Required Metadata Revision First

A plugin can order its metadata revisions with `depends_on`. If the store has not applied a required metadata revision, the command exits 1 and writes nothing:

```text
Error: step 'cli-test:needs-retitle' needs cli-test:retitle applied first
```

Apply the required metadata revision first. Then run the command again.

### Know Why A Plan Is Refused

The command refuses a plan with a value that JSON cannot carry. Examples are a numpy array, a set and bytes. Others are a key that is not a string and a value that holds itself. The command exits 1 at plan time and names the key.

A real run writes no Zarr document and no journal. It has already taken the snapshot before the metadata revision, so the control plane keeps that snapshot. A dry run takes no snapshot and writes nothing. Tell the plugin author to give the plan plain JSON values.

```text
Error: step 'my-plugin:0.1.0->0.2.0' failed to plan: attribute 'valid_count' is not JSON: it holds a ndarray
```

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

2. Take a snapshot of the changed store and compare it with the before snapshot of the run. See [Verify](change-metadata.md#verify) for the columns and the steps.

## Run A Metadata Revision Again

Firecube identifies an applied metadata revision from a plugin by its id and its options. If the latest completed run used the same options, the command writes nothing and prints:

```text
step my-plugin:0.1.0->0.2.0 already applied by run zarr-metadata-revision-2e97c56b-…
```

If you give other options, the command runs the metadata revision again. It applies the new options as a new run.

The latest completed run decides. If you give the options of an earlier run after a run with other options, the command applies them again. If you repeat the options of the latest run, the command reports `already applied`.

If a run stopped part way, the options must match that run. The command refuses other options and names the stopped run:

```text
Error: Run zarr-metadata-revision-22053b35-2795-446f-98c4-4bbe292a4049 of step my-plugin:0.1.0->0.2.0 (started) stopped part way with other step options. Run the step with the options of that run to resume it, or abandon it:
  firecube chunks runs abandon --target file:///data/products/MY_PRODUCT.zarr --run-id zarr-metadata-revision-22053b35-2795-446f-98c4-4bbe292a4049 --reason "<reason>"
```

The command exits 1. Run the metadata revision with the options of the stopped run, or give up that run. After a kill, give it up with the sweep. An abandon by `--run-id` leaves the attempt marker, so the rerun is refused until the stale sweep. See [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run).

A run from an earlier Firecube release records no options digest. It matches any options.

The same id at another version of its distribution is refused. An upgrade of the plugin does not allow the id again. The message names both versions:

```text
Error: step 'my-plugin:0.1.0->0.2.0' ran as my-plugin 0.2.0 in run zarr-metadata-revision-873ba7cd-9938-4dfa-9e58-77918a2b303e (complete), and the installed step is my-plugin 0.3.0
```

A metadata revision whose entry point has no distribution is refused. Another metadata revision or a writer can change the documents of the first run. Then the command refuses. It names the documents whose content matches neither the planned before state nor the planned after state.

Firecube compares every metadata document of the run as canonical JSON, not only the root document. A change of key order or white space alone does not block the rerun of an applied metadata revision.

## Apply A Metadata Revision Again After A Restore

A snapshot restore can undo a metadata revision. See [Restore A Snapshot](../snapshots/restore.md). Firecube decides the state of a metadata revision for each key that it changed. For each key, the latest recorded write decides. A write is a completed metadata revision or a completed restore.

Firecube compares the values as canonical JSON. Take any key whose latest write is a restore with a value that differs from the metadata revision. Then `zarr metadata list` marks the metadata revision `undone`. The order of keys does not matter in this comparison, and `NaN` equals `NaN`. The value `true` is not the value `1`.

A metadata revision that writes the key again after a restore is the latest write. The restore then no longer counts for that key. The earlier metadata revision stays `undone` only for the other keys that the restore rewrote.

The wall clock of the start of each run decides which write is the latest. If the clocks of two hosts differ, a restore that ran later can carry an earlier start time. The list then does not show the undo. Keep the clocks of the hosts that run maintenance commands in step.

A restore that comes after several metadata revisions can mark every one of them `undone`. Each marked metadata revision wrote a value for a key that the restore rewrote to a different value. This includes the earlier metadata revisions.

The text row of an undone metadata revision ends with `undone` and the rewritten keys:

```text
2026-11-12T07:09:34+00:00  zarr-metadata-revision-eef5c5bc-99da-41c3-8756-a43449323451  cli-test:retitle  firecube-test-plugins 0.1.0  executed  complete  undone  rewritten=/:institution, /:title, temp:long_name
```

With `--format json`, the row holds `"state": "undone"` and a `rewritten_keys` list. Each entry of the list holds a `node_path` and a `key`. A row that is not undone holds `"state": null` and an empty list.

If a metadata revision is undone, `zarr metadata apply` applies it again and exits 0. The new run is a new row in the list.

If a restore writes the same value back, the list shows the metadata revision as applied. This happens when you restore a snapshot that you took while the metadata revision was in effect.

The list decides the state for each key. The command `zarr metadata apply` also reads the documents. It reports `already applied` only if two conditions hold. The metadata revision is not undone. Every document that the latest completed run with the same options wrote is in its planned after state.

If one document is in any other state, the command exits 1 and writes nothing:

```text
Error: step 'cli-test:retitle' was applied by run zarr-metadata-revision-df10cead-b9c3-4d19-956e-fde7185be866, and since then: zarr.json hold bytes that are neither the planned before nor after state; restore them or stop the writer that changed them
```

The planned before state of that run is one of these other states. The message still reads "neither the planned before nor after state" for it. A restore of the before snapshot of a run that adopted the metadata revision leaves the documents in that state. The list then shows no undone metadata revision, because the restore rewrote no key to a different value.

To run the command again, restore a snapshot that holds the documents as a run of the metadata revision left them. The snapshot can come from any run of that metadata revision. Take it with `snapshot take` while the metadata revision is in effect. The command `zarr metadata apply` ignores the attribute `firecube_last_modifier` of the root group when it compares the documents.

If a kill stops a restore, a rerun of `snapshot restore` refuses. Follow the row of `snapshot restore` in the table of [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run). Then run `snapshot restore` again.

A restore that rewrites only some keys of the metadata revision also marks it undone. The list names only the keys that the restore rewrote. An ad-hoc metadata revision from `zarr metadata set` can be undone too. The mark reaches only `zarr metadata list` and `zarr metadata apply`.

## Recover From An Interrupted Run

A hard kill can leave the exclusive claim and an unfinished run in place. [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run) owns the recovery. Follow the row of `zarr metadata apply` in its table.

[Interrupt And Kill](../../concepts/maintenance-runs.md#interrupt-and-kill) states what Ctrl-C leaves behind. After Ctrl-C, run the command again. A rerun carries on from the journal of the failed run, under a new run id.

A rerun that resumes a journal prints the line `resuming the plan of run <run id>`. An abandon by `--run-id` leaves the attempt marker, so the rerun is refused until the stale sweep. See [Recover After A Killed Maintenance Run](../chunk-manager/recover.md#recover-after-a-killed-maintenance-run).

## Failure Recovery

The table of [Change Zarr Metadata](change-metadata.md#failure-recovery) lists the symptoms that `zarr metadata set` and `zarr metadata apply` share. The confirmation message names `zarr metadata apply` for this command. These symptoms are specific to `zarr metadata apply`:

| Symptom | Meaning | Recovery |
|---|---|---|
| `no installed Zarr metadata revision has the id '…'` | No installed package provides that metadata revision. | Run `firecube zarr metadata revisions`. Install the plugin that provides it. |
| `stopped part way with other step options` (exit 1) | A run stopped part way, and you gave other options. | Run the metadata revision with the options of the stopped run. Or give up that run. After a kill, use the sweep of [Recover From An Interrupted Run](#recover-from-an-interrupted-run). |
| `ran as … in run …, and the installed step is …` | The id already ran at another version. | Do not run it again. Ask the plugin author for a metadata revision with a new id. |
| `hold bytes that are neither the planned before nor after state` | A later writer changed the documents of an earlier run. | Restore the documents, or stop the writer that changed them. |
| `needs … applied first` (exit 1) | The metadata revision lists a `depends_on` metadata revision that the store has not applied. | Apply the required metadata revision first. |
| `failed to plan: attribute '…' is not JSON` (exit 1) | The plan holds a value that JSON cannot carry. The run wrote nothing. | Ask the plugin author to give plain JSON values. |

## Next Steps

- **Task:** [Change Zarr Metadata](change-metadata.md) changes one attribute without a plugin.
- **Task:** [Write A Zarr Metadata Revision](../../guides/plugins/write-a-zarr-metadata-revision.md) shows the plugin author's side.
- **Task:** [Snapshots](../snapshots/index.md) takes, compares and restores snapshots.
- **Task:** [Recover Runs And Claims](../chunk-manager/recover.md) recovers runs and claims in detail.
- **Concept:** [Attributes After A Metadata Revision](../../concepts/zarr-products/attributes-after-metadata-revision.md) explains what a later ingest does to a changed attribute.
