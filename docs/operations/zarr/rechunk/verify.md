# Verify A Rechunked Product

Operators use this page to verify the output of `firecube zarr rechunk` and to use it afterwards. After it, you can show that the output holds the values of the source. You can find its completeness record and use the copy as a source. You know what the plugin must declare.

The run must have ended with the line `rechunked … in run …`. See [Plan And Run A Rechunk](plan-and-run.md).

## Read The Verification Lines

The command verifies the copy before it ends. Two lines report the result:

```text
verified: the output equals the source bit for bit on 1 arrays
verified: the source matches snapshot f29c21c4dd125dbba7de80189bf02506e7e381a7d279bc253a29a9aa90be6ea8
```

The first line shows that every array of the output decodes to the values of the source. The second line shows that the source did not change during the copy. If a verification fails, the command writes no completeness record and exits 1.

## Compare The Output With The Source

`firecube zarr compare --strict` repeats the value comparison on your command. Only the layout differs:

```bash
firecube zarr compare --strict \
  file:///data/products/MY_PRODUCT.zarr \
  file:///data/products/MY_PRODUCT_SERIES.zarr
```

```text
WARNING: layout differences only (values are bit-identical).
layout temperature: chunks (2, 3, 3) != (4, 3, 3)
```

The command exits 0. See [Compare Two Zarr Stores Bit For Bit](../compare-strict.md).

## Find The Completeness Record

The command writes the completeness record last, in the output at `.firecube/runs/rechunked-<uuid>/plan.json`. The `<uuid>` is the part of the run id after `rechunk-`. Run `rechunk-6b7b0bea-0621-4dad-8383-9c3f2909d978` writes the record `rechunked-6b7b0bea-0621-4dad-8383-9c3f2909d978`.

The record holds the layout digest, the source, the digest of every Zarr document and the after snapshot. The text result prints its path on the line `completeness record`. The JSON result holds it in `completeness_record`.

An output without a matching record is not a finished copy. [Rechunk Gates](../../../concepts/zarr-products/rechunk-gates.md) explains the record.

## Reuse The Copy As A Source

A finished copy that you did not change is a valid source. Pin the copy as [Pin A Source](../../snapshots/take.md#pin-a-source) states. Then run `firecube zarr rechunk` with the copy as `--target`. See [Prepare A Source For A Rechunk](prepare-a-source.md).

- If the documents of the copy changed after the run, the record no longer matches. An ingest into the copy changes its documents. Rechunk the original source again into a new output.
- After a completed `zarr upgrade` of the copy, the record still matches. Firecube applies each completed upgrade to the documents of the record and compares the result with the live documents. A copy that you edited before the upgrade does not match.
- A Zarr v2 export records `zarr_format` 2 in its record. If the export holds v3 documents, Firecube accepts it as a source only after a completed `zarr upgrade` that explains the change of format.

## Declare The New Layout In The Plugin

After a rechunk, declare the new layout in the array spec of the plugin before the next ingest. The control plane keeps no copy of the layout. The stored arrays hold it.

A declared `chunks` that differs from the stored chunks raises `SchemaDriftError`. A stored sharded array refuses a spec with `shards=None`. See [Configure Zarr Chunking](../../../guides/plugins/configure-zarr-chunking.md).

## Failure Recovery

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `found the output unequal to its source or the source unequal to its pin` | 1 | The comparison or the verification of the source found a difference. The command wrote no record. | Read the listed differences. Restore the changed objects. Choose a new output. |
| `was written by a rechunk that holds no completeness record matching its documents` | 1 | The source is a copy that is not finished, or its documents changed after the copy. | Run the rechunk that wrote it again. |

A message that starts with `found the output unequal` ends with one sentence for each difference. Example:

```text
Error: Rechunk run rechunk-837fee78-b62d-4bff-9b5e-de716543efc1 found the output unequal to its source or the source unequal to its pin, and wrote no completeness record. The source object 'sparse/c/0/0' changed since snapshot f29c21c4dd125dbba7de80189bf02506e7e381a7d279bc253a29a9aa90be6ea8. Run firecube snapshot take --target file:///data/products/MY_PRODUCT.zarr --inventory for the source as it is, then rechunk again.
```

The output of a failed verification holds the data of a copy but no record. Firecube refuses it as a source. Remove the output or choose a new one.

If the refusal names a source that is a copy, the text reads:

```text
Error: The source file:///data/products/MY_PRODUCT_SERIES.zarr was written by a rechunk that holds no completeness record matching its documents: the copy stopped before it verified, or its documents changed since. Run the rechunk that writes it again.
```

## Next Steps

- **Task:** [Resume A Rechunk](resume.md) — finish a copy that stopped before the record
- **Task:** [Compare Two Zarr Stores Bit For Bit](../compare-strict.md) — read each difference of a strict comparison
- **Task:** [Upgrade A Zarr v2 Store To v3](../upgrade/index.md) — upgrade a Zarr v2 export in place
- **Task:** [Rechunk A Zarr Product](index.md) — the order of the pages
