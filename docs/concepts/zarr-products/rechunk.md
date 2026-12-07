# Rechunking

Operators who plan a rechunk learn here what `firecube zarr rechunk` does and why its output is a new product. After this page, you can say what a rechunk reads, writes and refuses.

A rechunk copies every array of a Zarr product into a new layout. The layout is the chunks, the shards, the codecs and the chunk key encoding. The source product never changes. The copy lands in a new product that you name with `--output`.

The figure shows one array before and after a rechunk. Look at the red line: a time series touches 6 chunks in the source and 1 chunk in the output.

<figure markdown="span">
  ![One array before and after a rechunk. A time series reads 6 chunks in the source and 1 chunk in the output.](../../assets/images/firecube-rechunk-what-light.svg#only-light){ width="860" }
  ![One array before and after a rechunk. A time series reads 6 chunks in the source and 1 chunk in the output.](../../assets/images/firecube-rechunk-what-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">A rechunk changes the chunk grid and keeps the values. The source product stays unchanged.</figcaption>
</figure>

## Why The Copy Is A New Product

The layout of an array lives in its documents and in the keys of its chunks. A new chunk grid changes the object of every chunk. A change in place rewrites objects that a reader can open at that moment. A failure halfway leaves a store that matches neither layout.

A new product avoids both problems. The source stays as it is, so the command can compare the output with the source bit for bit. A failed run costs the removal of the output. The price is the storage of two products until you remove one.

No command swaps the output into the place of the source. Such a swap moves the control plane and the claim guard file. Firecube never replaces that guard file.

## The Phases Of A Run

A run passes through eight phases, in this order:

- Admission refuses a source without a label, a pin or with changed metadata, and plans every array.
- Claims takes the exclusive maintenance claim of the source and of the output.
- Journal records the plan in the output.
- Payload copies the arrays.
- Documents writes every array and group document, the root last.
- Comparison compares the whole output with the source.
- Pin check compares the source with its pin.
- Record writes the after snapshot and the completeness record.

Three phases read the source: the payload, the comparison and the pin check. [Rechunk Gates](rechunk-gates.md) explains why the phases come in this order.

## The Strategies

A unit is one shard, or one chunk of an unsharded array. One worker writes each unit. The plan chooses how the workers read the source. Three strategies exist:

- Direct pull: each worker reads the source region of each of its own units. A source chunk that overlaps several units is decoded once for each unit. This strategy needs no scratch.
- Band pull: the command reads one band of whole units at a time, and each worker writes its own units from the band. Each source chunk is decoded once.
- Two stage: stage one reads the source and writes an uncompressed scratch array. Stage two reads the scratch array and writes the units.

The figure draws the three strategies. Look at the source chunk that two units share: direct pull decodes it twice, the others once.

<figure markdown="span">
  ![Three ways to copy a source into units. Direct pull decodes a shared chunk twice. Band pull and two stage decode it once.](../../assets/images/firecube-rechunk-strategies-light.svg#only-light){ width="860" }
  ![Three ways to copy a source into units. Direct pull decodes a shared chunk twice. Band pull and two stage decode it once.](../../assets/images/firecube-rechunk-strategies-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Each worker writes its own units. The strategies differ in how the source is read.</figcaption>
</figure>

The plan chooses a strategy for each array. The example runs a dry run on the learning-path cube, which holds six arrays. A dry run writes nothing, and a snapshot with an inventory pins the source:

```bash
firecube zarr rechunk \
  --target "file://${PWD}/out/cube.zarr" \
  --output "file://${PWD}/out/rechunked.zarr" \
  --chunks timestamp=2,latitude=1,longitude=3 \
  --dry-run
```

The command prints one `array` line for each array. The two lines below belong to `default/temperature_c` and `default/longitude`. They show two strategies:

```text
array default/temperature_c: band_pull, 4 units of [2, 1, 3], band [4, 2, 3], 1 decodes (1.00 per source chunk), expected RSS 1980 bytes, scratch 0 bytes
array default/longitude: direct_pull, 1 units of [3], band [3], 1 decodes (1.00 per source chunk), expected RSS 183 bytes, scratch 0 bytes
```

## How The Plan Chooses

The plan costs each strategy that fits the memory budget. The cost is the decoded source bytes plus twice the scratch bytes. The scratch bytes count twice, because the command writes them and reads them again. The lowest cost wins. A tie goes to direct pull, then to band pull.

If no strategy fits the budget, the command refuses and names the bytes it needs. A tight budget can therefore choose two stage, because two stage trades scratch for fewer decodes.

## Workers And The Result

Unit `k` of an array belongs to worker `k` modulo the number of workers. No two workers write one unit. The number of workers does not change the stored result.

!!! note "Limits"
    `--memory-budget` limits the plan, not the process. The plan counts the encode buffers, one decoded source chunk for each worker and the band. It does not count the interpreter, the libraries or the read buffers of the store library.

## What's Next

- **Task:** [Plan And Run A Rechunk](../../operations/zarr/rechunk/plan-and-run.md) previews the plan and runs the copy.
- **Task:** [Prepare A Source For A Rechunk](../../operations/zarr/rechunk/prepare-a-source.md) records the label and the pin that the gates require.
- **Next concept:** [Rechunk Gates](rechunk-gates.md) explains which risk each gate closes.
