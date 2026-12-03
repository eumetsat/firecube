# Rechunk A Zarr Product

This page is for operators who hold a finished Zarr product. After it, you can copy the product into a new product with another layout with `firecube zarr rechunk`.

## Rechunk Behaviour

Rechunk reads the product at `--target`, the source, and writes a new product at `--output`. The output has other chunks, shards, codecs, chunk key encoding or Zarr format.

The source stays as it is. The command proves that the output equals the source bit for bit. See [Rechunking](../../../concepts/zarr-products/rechunk.md).

## When To Use It

- Use rechunk when a read pattern does not fit the chunks. A map read and a time-series read need different chunks.
- Use rechunk to pack many small objects into shards.
- Use rechunk to change the codec chain.
- Use `--zarr-format 2` when a reader of Zarr v2 must open the product. See [Export A Zarr v2 Store](../export-zarr-v2.md).

To change an attribute, see [Change Zarr Metadata](../change-metadata.md). To make a Zarr v2 store writable, see [Upgrade A Zarr v2 Store To v3](../upgrade/index.md).

## The Order Of The Pages

| Step | Task | Page |
|---|---|---|
| 1 | Give the source a label and a pin, and choose the output | [Prepare A Source For A Rechunk](prepare-a-source.md) |
| 2 | Choose chunks, shards, codecs and chunk key encoding | [Choose The Layout Of A Rechunk](choose-a-layout.md) |
| 3 | Preview the plan, set workers and memory, run the copy | [Plan And Run A Rechunk](plan-and-run.md) |
| 4 | Verify the output and reuse it as a source | [Verify A Rechunked Product](verify.md) |
| 5 | Finish a copy that stopped | [Resume A Rechunk](resume.md) |

The command writes no Zarr document and no chunk to the source. It takes a claim on the source while it runs. After a kill or an interrupt, the same command resumes the copy.

## Limits

- No command swaps the output into the place of the source. The option `--replace` does not exist. Point readers at the new URI.
- The run is one run in one process. The workers are threads. A rechunk takes no `--write-mode`.
- The copy reads the whole source. The comparison with the pin reads it once more. Plan the run time by the size of the source.
- A pinned release, made with `--retain-versions`, needs the `fsspec` storage driver.
- A source holds Zarr v3 documents or Zarr v2 documents, never both.
- A source needs a root group and regular chunk grids. Firecube refuses an array that declares storage transformers.
- A layout change admits numeric and datetime arrays only.
- The output lies on the storage of the source.

## Next Steps

- **Next task:** [Prepare A Source For A Rechunk](prepare-a-source.md) — start here
- **Concept:** [Rechunk Gates](../../../concepts/zarr-products/rechunk-gates.md) — why the command refuses what it refuses
- **Task:** [Zarr Products](../index.md) — choose another command for a finished product
- **Task:** [Maintenance Operations](../../maintenance/index.md) — the claim, dry-run and confirmation rules
