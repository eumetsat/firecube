# Rechunk Gates

Operators who meet a rechunk refusal read this page to learn which risk each gate of `firecube zarr rechunk` closes. After it, you understand why the command refuses a source or an output.

## Why The Command Has Gates

A rechunk copies for a long time. In that time a writer outside Firecube can change the source. A kill can stop the run. A second command can write to the same place. Each gate closes one of these risks. Together they give one promise: an output with a completeness record equals the source as it was pinned.

## The Pin

The pin is the record that detects a change of the source during the copy. A snapshot with an inventory records the digest of every object. A pinned release records the version of every object on a versioned bucket.

With an inventory, the command hashes the source again after the copy and compares the digests. With a pinned release, every payload read names the recorded version, so the copy cannot read a newer object. The pin detects a change. It does not stop a writer.

The command refuses a source that has no pin and exits 2. The refusal is a gate and not a courtesy. Without a pin, the command cannot tell a source that changed from a source that was always so.

Five rules decide which pin holds the source:

- For a fresh copy, the pin with the newest snapshot holds the source.
- A rerun or a resume of a copy keeps the pin that its journal recorded.
- A newer snapshot without an inventory does not remove an older pin.
- If the live metadata documents differ from the documents of the pin, the command refuses and exits 1.
- If the source has no pin, the command refuses and exits 2.

With a pinned release, the checks of the metadata documents read the live source. The verification of the output also reads the live source. A pinned release needs the `fsspec` storage driver. A release that copies the product with `--output` does not pin the source.

### Example: A Source Without A Pin

This example rechunks a product that no snapshot with an inventory pins. The command runs without `--dry-run`:

```bash
firecube zarr rechunk \
  --target file:///data/products/gate.zarr \
  --output file:///data/products/gate_out.zarr \
  --chunks time=4,lat=3,lon=3
```

```text
memory budget 2147483648 bytes, 4 workers
Error: The source file:///data/products/gate.zarr cannot be read under a stated guarantee: it has no metadata snapshot with an inventory and no pinned release. A rechunk reads a source that its newest metadata snapshot with an inventory or a pinned release pins: run firecube snapshot take --target file:///data/products/gate.zarr --inventory first.
```

The command exits 2. The message names the command that creates the pin. The command wrote nothing.

## The Changed-Metadata Gate

The plan comes from the metadata documents of the source. A plan built from documents that differ from the pin would describe a source that the pin does not describe.

The command compares the live metadata documents with the snapshot of the pin before it takes the claims. It compares them again after it holds the claims. If a document was added, removed or changed, the command exits 1 and names the first document. A dry run makes the same comparison.

### Example: A Source Whose Metadata Changed

This example pins the source with `firecube snapshot take --inventory`. A script then sets the attribute `units` on the array `temperature`. The same rechunk command now refuses:

```text
memory budget 2147483648 bytes, 4 workers
Error: The metadata of file:///data/products/gate.zarr changed since its snapshot 7746921f6af82f12bca26f6ca9a679b619ab451f776ea7cd74e15f7afd764abe, first at temperature/zarr.json: 1 documents differ. Run firecube snapshot take --target file:///data/products/gate.zarr --inventory before the rechunk.
```

The command exits 1. The message names `temperature/zarr.json` as the first document that differs. Pin the source again to continue.

## The Claims On Both Stores

The command takes the exclusive maintenance claim of the source and of the output. While the claim is held, the source refuses each new recorded writer. A second maintenance command cannot start on the output.

The claim does not stop a process that already writes. Firecube cannot see a writer that holds no claim. The operator stops such writers before the pin, as [Maintenance Operations](../../operations/maintenance/index.md#prerequisites) states.

A kill leaves the claims behind, on the source and on the output. The next run refuses until you clear them. The refusal prints the command that clears the claim. This is the intended behaviour. A claim that vanished on its own could let two runs write one output. See [Recover Runs And Claims](../../operations/chunk-manager/recover.md).

## The Output Place

The output must be a new product on the storage of the source. It must lie outside the source, must not hold the source and must lie outside every other product. The scratch location of a two-stage copy follows the same rules.

An output inside another product writes into the documents of that product. The write would invalidate that product as a source. An output that holds the source would let the copy overwrite what it reads.

Firecube compares local paths by their real path, so a symlink cannot lead into a product. On every storage, each ancestor of the output counts as a possible product. The command reads the [label](../product-label.md) record of each ancestor. Only a missing record means no product. A denied read stops the command before it writes, because an unreadable record can hide a product.

## The Equality Gate

After the documents are written, the command compares the whole output with the source. The comparison covers every array, every value and the layout that the plan promised. It is a bit-for-bit comparison and not a statistical one.

A copy decodes and encodes every chunk. Without the comparison, a defect in that path would pass unseen. Examples are a lost fill value and a changed NaN. A failed comparison writes no completeness record and exits 1. The output then holds the data of a copy and no record.

## The Completeness Record

The command writes the completeness record last. The record holds the layout digest, the source, the digest of every Zarr document and the after snapshot. Firecube accepts a record only if each field matches the journal of the run that wrote it.

The record answers one question: is this output a finished copy? An output without a matching record is not. The same holds for an output whose documents changed after the copy, because the digests no longer match.

The command publishes the root document last among the documents, after the payload. A copy that stops before that step has no root document. The comparison and the pin check run after the root exists. A failure there leaves a root and no record. A successful open therefore does not prove that the copy finished. Only the completeness record proves it.

The command uses the record on three occasions:

- A second run reports `already-complete` only if the record matches.
- A rechunk that takes an output as its source refuses an output without a matching record.
- A resume continues an output that has a journal and no record.

## Next Steps

- **Task:** [Prepare A Source For A Rechunk](../../operations/zarr/rechunk/prepare-a-source.md) — meet the gates before the run
- **Task:** [Verify A Rechunked Product](../../operations/zarr/rechunk/verify.md) — find the record and reuse the copy
- **Next concept:** [Rechunking](rechunk.md) — the phases of a run and their cost
- **Next concept:** [Runs, Claims And Staleness](../runs-and-claims.md) — when a claim counts as stale
