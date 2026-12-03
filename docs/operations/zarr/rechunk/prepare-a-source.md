# Prepare A Source For A Rechunk

Operators use this page to make a finished Zarr product ready as the source of `firecube zarr rechunk`. After it, the source records a label and has a pin. No writer touches it, and you hold a free `--output` URI.

The example prepares `MY_PRODUCT`. The source is `file:///data/products/MY_PRODUCT.zarr`. The output is `file:///data/products/MY_PRODUCT_SERIES.zarr`.

## Prerequisites

- Install Firecube and activate its virtual environment.
- For an `s3://` product, configure credentials as in [Configure S3 Access](../../s3-access.md).

## Stop Every Writer

Stop every writer of the source before you pin it. The exclusive maintenance claim does not stop a process that already writes. See [Maintenance Operations](../../maintenance/index.md#prerequisites).

## Record The Label

The source must record a product label. If it records none, adopt it:

```bash
firecube adopt \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --product-name MY_PRODUCT \
  --yes-i-really-mean-it
```

See [Adopt A Foreign Store](../adopt-a-foreign-store.md) and [Product Label](../../../concepts/product-label.md). The output inherits the label of the source. Add `--product-name` to the rechunk to record another label.

## Pin The Source

The command refuses a source that has no pin. Pin the source as [Pin A Source](../../snapshots/take.md#pin-a-source) states. [The Pin](../../../concepts/zarr-products/rechunk-gates.md#the-pin) states which pin holds the source.

If you change a metadata document of the source after the pin, pin the source again. For the meaning of a pin and the reason for the gate, see [The Pin](../../../concepts/zarr-products/rechunk-gates.md#the-pin).

## Check The Format Of The Source

The source holds Zarr v3 documents or Zarr v2 documents. The output is Zarr v3 unless you add `--zarr-format 2`.

- A Zarr v2 source with a Zarr v3 output is accepted. Firecube reads the v2 documents and writes v3 documents.
- A source that holds both formats is refused with exit 1. Finish or undo its upgrade first. See [Upgrade A Zarr v2 Store To v3](../upgrade/index.md).
- A v2 array with a null `fill_value` must hold every chunk. Firecube refuses the source if a chunk is absent.

## Choose The Output

Choose an `--output` URI that does not exist, on the same storage as the source. An output that holds an unfinished copy of the same source and layout is the one exception. See [Resume A Rechunk](resume.md).

The output must lie outside the source and outside every existing product. The output must not hold the source. See [The Output Place](../../../concepts/zarr-products/rechunk-gates.md#the-output-place) for the reasons and the handling of a symlink. The message of a refusal shows the real path when a symlink leads elsewhere.

### The Scratch Location

A copy in two stages writes a scratch array. The scratch location is `<output URI>.rechunk-scratch`, on the storage of the source. The command has no option that sets it. Each run keeps its scratch below its run id. The command removes the scratch objects when the copy of the array ends.

The scratch location follows the rules of the output. It must lie outside the source, the output and every other product. It must not hold the source.

## Failure Recovery

Every refusal before the first write leaves the source and the output as they were.

| Symptom | Exit | Meaning | Recovery |
|---|---|---|---|
| `records no product label. Record one with firecube adopt` | 2 | The source records no label. | Run `firecube adopt`. Run the rechunk again. |
| `cannot be read under a stated guarantee: it has no metadata snapshot with an inventory and no pinned release.` | 2 | The source has no pin. A release that copies the product does not pin. | Run `firecube snapshot take --inventory`. Run the rechunk again. |
| `The metadata of … changed since its snapshot` or `… since its release` | 1 | A metadata document of the source differs from the pin. | Run `firecube snapshot take --inventory`. Run the rechunk again. |
| `the storage driver … cannot read an object by version` | 1 | The newest pin is a release that holds object versions, and the driver is `obstore`. | Use `--storage-driver fsspec`, or run `firecube snapshot take --inventory`. |
| `The source holds both Zarr v3 and v2 metadata` | 1 | The source has documents of both formats. | Finish or undo its upgrade. See [Resume An Interrupted Upgrade](../upgrade/resume.md). |
| `has a null v2 fill_value and lacks … chunks` | 1 | A v2 array has a null fill and an absent chunk. Its values are undefined. | Write every chunk of the array. Take a new snapshot with `--inventory`. |
| `The output … lies inside the source …` | 2 | The output and the source overlap. | Choose an output beside the source. |
| `The output … lies inside the product …` | 2 | The output lies inside another product. | Choose an output outside every product. |
| `The output … and the source … use different storage` | 2 | The output uses another storage than the source. | Choose an output on the storage of the source. |
| `The scratch location … lies inside the product …` | 2 | The scratch location lies inside a product. | Choose a new output whose scratch location is safe. |
| `The scratch location … holds the source …` | 2 | The scratch location contains the source. | Choose a new output beside the source. |
| `The location … cannot be resolved` | 2 | Firecube cannot resolve a local path, for example because of a symlink loop. | Fix the path. |
| `Permission denied` or a transport error | 4 | The check for an enclosing product cannot read a label record. Only a missing record counts as no product. | Fix the credentials or the connection. Run the command again. |

The command stops before it writes in every row of the table.

## Next Steps

- **Next task:** [Choose The Layout Of A Rechunk](choose-a-layout.md) — set chunks, shards, codecs and chunk key encoding
- **Task:** [Rechunk A Zarr Product](index.md) — the order of the pages and the limits
- **Task:** [Pin A Source](../../snapshots/take.md#pin-a-source) — the steps that pin the source
- **Concept:** [Rechunk Gates](../../../concepts/zarr-products/rechunk-gates.md) — why the command refuses these sources
