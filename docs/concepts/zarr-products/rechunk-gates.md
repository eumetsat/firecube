# Rechunk Gates

Operators who meet a rechunk refusal learn here which risk each gate of `firecube zarr rechunk` closes. After this page, you can say why the command refuses a source or an output.

A rechunk copies for a long time. In that time, a writer outside Firecube can change the source. A kill can stop the run. A second command can write to the same place. Each gate closes one of these risks. Together they give one promise: an output with a completeness record equals the source as the pin recorded it.

The figure lays the gates along the eight phases of a run. Look at the gates of admission, which refuse before the run writes. Look at the record, the last phase and the only proof of a finished copy.

<figure markdown="span">
  ![Eight phases of a rechunk run in a row, each with its gate. A failed comparison or pin check leaves no completeness record.](../../assets/images/firecube-rechunk-gates-light.svg#only-light){ width="860" }
  ![Eight phases of a rechunk run in a row, each with its gate. A failed comparison or pin check leaves no completeness record.](../../assets/images/firecube-rechunk-gates-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">A refusal at admission writes nothing. A failed check after the documents leaves an output with no record.</figcaption>
</figure>

## The Gates

| Gate | Risk it closes | Acts at | A refusal |
|---|---|---|---|
| Label | A second spelling of the URI bypasses the claim | Admission | Exit 2 |
| Pin | A change of the source goes unseen | Admission, pin check | No pin: exit 2 |
| Changed metadata | A plan from documents that the pin does not describe | Before and after the claims | Exit 1 |
| Claims | A second writer on the source or the output | Claims | Refused until the claim ends. A kill leaves it |
| Output place | The copy overwrites a product | Admission | Exit 2 |
| Equality | A decode or encode defect passes unseen | Comparison | Exit 1, no record |
| Completeness record | An unfinished output passes for a finished copy | Record | Not accepted as a source |

## The Pin

The pin detects a change of the source during the copy. A snapshot with an inventory records the digest of every object. A pinned release records the version of every object on a versioned bucket.

With an inventory, the command hashes the source again after the copy. With a pinned release, every payload read names the recorded version.

Three rules decide which pin holds the source:

- The pin whose snapshot is the newest holds a fresh copy.
- A rerun or a resume keeps the pin that its journal recorded.
- A newer snapshot without an inventory does not remove an older pin.

The command also compares the live metadata documents with the snapshot of the pin, before and after it takes the claims. A difference exits 1 and names the first document. A dry run makes the same comparison.

The example rechunks a product that has no pin. The command runs without `--dry-run`:

```bash
firecube zarr rechunk \
  --target "file://${PWD}/out/gate.zarr" \
  --output "file://${PWD}/out/gate_out.zarr" \
  --chunks timestamp=2,latitude=1,longitude=3
```

```text
memory budget 2147483648 bytes, 4 workers
Error: The source file:///tmp/firecube-docs/out/gate.zarr cannot be read under a stated guarantee: it has no metadata snapshot with an inventory and no pinned release. A rechunk reads a source that its newest metadata snapshot with an inventory or a pinned release pins: run firecube snapshot take --target file:///tmp/firecube-docs/out/gate.zarr --inventory first.
```

The command exits 2 and writes nothing. The message names the command that creates the pin.

## The Output Place

The output must be a new product on the storage of the source. It lies outside the source and outside every other product. The scratch location of a two-stage copy follows the same rules.

Firecube compares local paths by their real path, so a symlink cannot lead into a product. The command reads the [label](../product-label.md) record of each ancestor of the output. Only a missing record means no product. A denied read stops the command before it writes.

## The Equality Gate And The Completeness Record

After the documents are written, the command compares the whole output with the source. The comparison covers every array, every value and the layout that the plan promised. It is bit for bit. A failed comparison writes no completeness record and exits 1.

The command writes the completeness record last. The record holds the layout digest, the source, the digest of every Zarr document and the after snapshot. Firecube accepts a record only if each field matches the journal of the run that wrote it.

A root document does not prove a finished copy. The command publishes the root before the comparison and the pin check, so a failure there leaves a root and no record. The command uses the record in three places:

- A second run reports `already-complete` only if the record matches.
- A rechunk that takes an output as its source refuses an output without a matching record.
- A resume continues an output that has a journal and no record.

!!! note "Limits"
    Stop every process that writes to the source, Firecube commands included, before you pin it.

## What's Next

- **Task:** [Prepare A Source For A Rechunk](../../operations/zarr/rechunk/prepare-a-source.md) meets the gates before the run.
- **Task:** [Verify A Rechunked Product](../../operations/zarr/rechunk/verify.md) finds the record and reuses the copy.
- **Task:** [Recover After A Killed Maintenance Command](../../operations/recover/recover-after-a-killed-maintenance-command.md) clears the claims that a kill leaves.
- **Next concept:** [Rechunking](rechunk.md) explains the phases of a run and their cost.
- **Next concept:** [Exclusive Maintenance](../maintenance-runs.md) states which writers the claim of both stores refuses.
