# What A Rechunk Does And What It Costs

Operators who plan a rechunk read this page to learn what `firecube zarr rechunk` does and what the copy costs. After it, you can size a run: its strategy, its scratch, its reads and its time.

The reasons to rechunk are in [When To Use It](../../operations/zarr/rechunk/index.md#when-to-use-it). The cost figures below are the other half of that decision.

## How The Numbers Are Labelled

Every number on this page carries one of four labels.

- Input: the definition of the example store. It is not a result.
- Measured: a run on a throwaway local store produced the number.
- Calculated: the number follows from the planner and the stated inputs.
- Inferred: the number is a conclusion from the code, and no run produced it.

The example store is a local Zarr v3 product with one `float32` array. Input: the array has shape 80 by 1000 by 1000 and source chunks of 1 by 250 by 250. Input: the target layout is chunks of 80 by 50 by 50. The example defines these inputs.

Calculated: the source holds 1 280 chunks. Calculated: each decoded source chunk holds 250 000 bytes. Calculated: the target layout has 400 units.

## Why The Copy Is A New Product

The layout of an array lives in its documents and in the keys of its chunks. A new chunk grid changes the object of every chunk. A change in place would rewrite objects that a reader can open at that moment. A failure half way would leave a store that matches neither layout.

A new product avoids both problems. The source stays as it is, so the command can compare the output with the source bit for bit. A failed run costs the removal of the output. The price is the storage of two products until you remove one.

No command swaps the output into the place of the source. Such a swap moves the control plane and the claim guard file. Firecube never replaces that guard file.

## What A Run Does

A run passes through eight phases. The table lists what each phase reads and writes.

| Phase | What happens | Reads | Writes |
|---|---|---|---|
| Admission | The command refuses a source without a [label](../product-label.md), a pin or with changed metadata. It plans every array and checks the plan against the budget. | The metadata documents and the pin | Nothing |
| Claims | The command takes the exclusive maintenance claim of the source and of the output. | The claim records | The claims and the start record |
| Journal | The command records the plan in the output. | Nothing | The journal |
| Payload | The workers copy the arrays, one array after another. | The source chunks | The output chunks, and scratch for a two-stage copy |
| Documents | The command writes every array and group document, the root last. | Nothing | The output documents |
| Comparison | The command compares the whole output with the source. | Every chunk of both products | Nothing |
| Pin check | The command checks the source against its pin. | The metadata, or every object for an inventory | Nothing |
| Record | The command takes a snapshot of the output and writes the completeness record. | The output metadata | The after snapshot and the record |

Three phases read the source: the payload, the comparison and the pin check. A source with an inventory pin is read three times. Measured: on the example store, each source chunk file was opened 3 times, 3 840 opens in all. Inferred: the three opens belong to the three phases.

[What The Rechunk Gates Protect](rechunk-gates.md) explains why the phases come in this order.

## The Strategies

A unit is one shard, or one chunk for an unsharded array. Each unit is written by one worker. The plan chooses how the workers read the source. Three strategies exist.

### Direct Pull

Each worker reads the source region of each of its own units. A source chunk that overlaps several units is decoded once for each unit. Direct pull holds the buffers of one unit for each worker, shares no band and needs no scratch.

Calculated: the example layout needs 80 by 20 by 20 reads of source chunks, which is 32 000 decodes. That is 25.00 decodes for each source chunk and 8 000 000 000 decoded bytes.

### Band Pull

The command reads one band of whole units at a time. Each worker writes its own units from the band. A band spans the extent that the budget allows, in whole units.

Calculated: the example layout takes a band of 80 by 250 by 250. Each source chunk is decoded once, which is 1 280 decodes and 320 000 000 decoded bytes. Calculated: the plan figure is 33 812 500 bytes of memory.

### Two Stage

The command copies in two stages if that plan costs the least. Stage one reads the source and writes an uncompressed scratch array. Stage two reads the scratch array and writes the units. Each scratch chunk is written once and read once.

Calculated: at `--memory-budget 20MiB`, the example layout takes the two-stage plan. It decodes each source chunk once, 1 280 decodes. It needs a scratch array of 320 000 000 bytes. The plan figure is 20 812 500 bytes of memory. Measured: the run wrote 320 scratch files, read 320 scratch files and removed the scratch directory.

### How The Plan Chooses

The plan costs each strategy that fits the budget. The cost is the decoded source bytes plus twice the scratch bytes. The scratch bytes count twice, because the command writes them and reads them again. The lowest cost wins. A tie goes to direct pull, then to band pull.

Calculated: at 20 MiB, direct pull fits the budget and costs 8 000 000 000 bytes. Calculated: two stage costs 960 000 000 bytes. That is 320 000 000 decoded bytes plus twice 320 000 000 scratch bytes. The plan therefore prefers two stage to direct pull. If no strategy fits, the command refuses and names the bytes it needs.

Calculated: at 21 MiB, band pull decodes each source chunk 3 times. That is 960 000 000 decoded bytes, the same cost as two stage. The tie goes to band pull, so the plan needs no scratch.

## What The Copy Reads

Calculated: one decode of an unsharded source chunk costs one request. This holds if each decode reads its object once. Direct pull on the example layout then sends 32 000 requests in the payload phase. Band pull and two stage send 1 280 requests. The comparison and the pin check each add 1 280 requests for the source. Inferred: zarr keeps no chunk cache in this path, so an object read twice counts twice.

The plan prints `bytes read unknown`. The stored size of a chunk depends on the codec and the data, and the planner does not know it. The decoded bytes are the figure that the plan states.

The output side is smaller. Measured: the example run wrote 400 chunk files, one for each unit. Calculated: it also writes the documents, the journal, the after snapshot and the record. A sharded output writes one object for each shard and not for each chunk.

## What The Run Costs In Time And Memory

Measured, on a local disk with a warm file cache and 4 workers:

| Layout | Strategy | Wall time | Peak memory of the process |
|---|---|---|---|
| Chunks 10 by 250 by 250 | `direct_pull` | 2.32 s | 576 232 KiB |
| Chunks 80 by 50 by 50, budget 2 GiB | `band_pull` | 3.12 s | 547 616 KiB |
| Chunks 80 by 50 by 50, budget 20 MiB | `two_stage` | 3.75 s | 533 160 KiB |

The peak memory of the process is far above the plan figure. Calculated: the plan figure of the `band_pull` row is 33 812 500 bytes. The plan counts the encode buffers, one decoded source chunk for each worker and the band. It does not count the interpreter, the libraries or the read buffers of the store library. Inferred: those parts explain the gap. Treat `--memory-budget` as a limit on the plan and not on the process.

These runs read from a warm cache of a local disk. A cold disk or an object store changes the wall time. Do not use the table as a forecast. Run `--dry-run` on your own product and read the `decodes` and `scratch` figures. [Plan And Run A Rechunk](../../operations/zarr/rechunk/plan-and-run.md) shows the lines.

## Workers Do Not Change The Result

Unit `k` of an array belongs to worker `k` modulo the number of workers. No two workers write one unit. Measured: runs with 1, 3 and 4 workers wrote identical array directories.

## Next Steps

- **[What The Rechunk Gates Protect](rechunk-gates.md)** — the checks that keep a rechunk safe
- **[Rechunk A Zarr Product](../../operations/zarr/rechunk/index.md)** — the order of the task pages
- **[Plan And Run A Rechunk](../../operations/zarr/rechunk/plan-and-run.md)** — preview the plan and set workers and memory
- **[Configure Zarr Chunking](../../guides/plugins/configure-zarr-chunking.md)** — choose chunks and shards for a new product
