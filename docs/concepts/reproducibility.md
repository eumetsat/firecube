# Reproducibility

Operators and plugin authors who compare two Zarr stores learn here when one ingestion gives equal values and when it gives equal bytes. After this page, you can say which guarantee holds for a plugin class.

Both guarantees need the same input catalog and the same plugin at a pinned version. The figure shows what each plugin class adds. Look at the point where the paths split: values need a fixed position, and bytes need the whole encoding fixed.

<figure markdown="span">
  ![Equal values need the same schema for DirectZarr or the same item order for GenericZarr. Equal bytes also need the same complete encoding.](../assets/images/firecube-reproducibility-cases-light.svg#only-light){ width="860" }
  ![Equal values need the same schema for DirectZarr or the same item order for GenericZarr. Equal bytes also need the same complete encoding.](../assets/images/firecube-reproducibility-cases-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Equal values depend on what fixes the position of a value. Equal bytes depend on the whole encoding.</figcaption>
</figure>

## Identical Values

The answer depends on what fixes the position of a value in the store.

| Plugin class | What fixes the position | Equal values need | Holds across |
|---|---|---|---|
| [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] | The declared index. The position of an item is a pure function of its coordinate and that index. | The same schema at preallocation | Machines, worker counts and slot-range splits |
| [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] | The order of the appends. Firecube commits them in batch order. | The plugin yields the items in the same order | Machines and worker counts |

A DirectZarr store gives equal values when the plugin produces the same payload for the same item. Reading must be deterministic. Firecube fixes the position of each item and passes the payload through unchanged. The NaN and NaT positions follow from the same rule, whatever the arrival order or the completion order. A GenericZarr plugin takes no slot ranges, so a slot-range split does not apply to it.

The default discovery sorts the source items once. Firecube refuses an append that would insert a timestamp before the stored maximum. A different item order can change the store or make Firecube refuse a run. The plugin owns that order.

## Comparing Two Stores

The command `firecube zarr compare` exits 0 when the stores are equivalent. It exits 1 and names each mismatched array when they differ. The option `--strict` compares bit for bit.

The example compares three stores of the quickstart plugin. The stores `a.zarr` and `b.zarr` come from the same ingest, run twice. The store `c.zarr` comes from that ingest with `--option zarr_chunk_shape='{"timestamp":2}'`, so its chunks differ:

```bash
firecube zarr compare "file://${PWD}/out/a.zarr" "file://${PWD}/out/b.zarr"
echo "exit code: $?"
firecube zarr compare --strict "file://${PWD}/out/a.zarr" "file://${PWD}/out/b.zarr"
echo "exit code: $?"
firecube zarr compare "file://${PWD}/out/a.zarr" "file://${PWD}/out/c.zarr"
echo "exit code: $?"
```

The first two commands print nothing. The third command prints a warning on stderr. Only the layout differs, so the values are equivalent and the exit code is 0.

```text
exit code: 0
exit code: 0
WARNING: layout differences only (chunks/codecs differ, values equivalent). Use separate encoding options to realign.
array default/firecube_timestamp_state: chunks (4,) != (2,)
array default/humidity_pct: chunks (4, 2, 3) != (2, 2, 3)
array default/temperature_c: chunks (4, 2, 3) != (2, 2, 3)
array default/timestamp: chunks (4,) != (2,)
exit code: 0
```

## Identical Bytes

Equal bytes need equal values and the same complete encoding. These conditions are necessary:

- The same chunk and shard layout.
- The same codec pipeline.
- The same zarr-python version.
- The same `zarr_write_empty_chunks` setting.

The setting `zarr_write_empty_chunks` decides whether Firecube stores a chunk that holds only the fill value. The stores `a.zarr` and `c.zarr` above use the same codecs and have equal values. Their chunk shapes differ, so the bytes of their chunk files differ.

!!! note "Limits"
    Compare values, not bytes, unless you control the whole encoding.

## What's Next

- **Task:** [Compare Zarr Stores](../operations/zarr/compare.md) runs the comparison command.
- **Task:** [Compare Two Zarr Stores Bit For Bit](../operations/zarr/compare-strict.md) runs the strict comparison.
- **Task:** [Run Parallel Zarr Writes](../operations/parallel-writes/run.md) plans and resumes slot-range ingestion with `zarr slots`.
- **Reference:** [Control-Plane Spec](../reference/control-plane-spec.md) lists the record formats behind these answers.
