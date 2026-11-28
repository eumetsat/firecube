# DirectZarrIngestor (Region)

`DirectZarrIngestor` places data at absolute indexes in declared Zarr arrays.
It does not need the shared end-of-group cursor used by dataset appends. This
makes precise indexed writes possible and provides the foundation for several
processes to write disjoint ranges of one group.

Choose this model when the plugin needs explicit control over array placement
or when constructing a complete dataset for each batch is not a good fit. The
plugin emits write intents rather than returning an `xarray.Dataset`; Firecube
applies them through `zarr-python`.

## How Direct Writes Work

1. The plugin declares the product's time axis and its Zarr groups and arrays.
2. Firecube resolves the axis into a slot index, creates missing arrays or
   validates the existing schema, and materializes the coordinate values.
3. For each batch, the plugin returns write intents for specific arrays and
   indexes.
4. Firecube validates and applies those intents, then records the run.

<figure markdown="span">
  ![DirectZarrIngestor converts source values into region, slot, coordinate, or static write intents that Firecube applies to a declared Zarr schema.](../../../assets/images/firecube-direct-zarr-region.svg){ width="820" }
  <figcaption markdown="span">Direct writes replace the append cursor with explicit indexed placement.</figcaption>
</figure>

## Schema And Write Intents

The schema defines each array's shape, chunks, dimensions, data type, and
attributes. A write intent then describes one write, built with the factory
matching its purpose:

| Factory | Purpose |
|---|---|
| `WriteIntent.region(...)` | Write a slice along the first axis after the indexed axis at one indexed position, in an array of rank 3 or more; a rank-4 array may select one channel instead. |
| `WriteIntent.slot(...)` | Write one complete indexed slot of an array. |
| `WriteIntent.coordinate(...)` | Write one indexed coordinate value. |
| `WriteIntent.static(...)` | Write a non-indexed array once and verify it on replay. |

The plugin owns the mapping from source data to those writes. Firecube owns
schema setup and validation, storage access, write coordination, and run
tracking.

## Time Axes And Coordinate Ownership

The declared time axis decides what the coordinate array stores and who
writes it. Declaring one is a single entry in `index_spec`:

```python
from firecube.plugin_sdk import IndexSpec, TimeAxis

IndexSpec(
    name="my_product_v1",
    groups={
        "data": TimeAxis.observed(
            coordinate="timestamp",
            epoch="2024-01-01T00:00:00Z",
            cadence_s=600,
            end_date="2024-01-08T00:00:00Z",
        ),
    },
)
```

<figure markdown="span">
  ![Preallocate is the single writer of the time coordinate array; ingest workers write data arrays and only verify coordinate values. A strip shows what the coordinate array stores in each axis regime.](../../../assets/images/firecube-time-axis-ownership.svg){ width="860" }
  <figcaption markdown="span">One writer for the coordinate array; workers verify. The strip shows the stored values per regime.</figcaption>
</figure>

One rule underpins parallel safety: the coordinate array has a
single writer, and it is never an ingestion worker. A dense coordinate keeps
hundreds of slots per physical chunk, so concurrent workers writing their own
timestamps would silently overwrite each other. Firecube therefore
materializes coordinate values up front, and workers only verify: a write
whose timestamp differs from the stored value is refused loudly, never
merged.

Each `TimeAxis` constructor commits the product to one regime:

- **Grid** ([`TimeAxis.grid`](../../../reference/parallelism.md#firecube.plugin_sdk.TimeAxis.grid)): regular cadence and the nominal grid is the
  truth. Slot `n` stores exactly `epoch + n * cadence`, so the axis is filled
  and sealed without reading any source data. Worker timestamps must land
  exactly on the grid; any deviation is treated as corruption. Claim this
  only when the source guarantees exact slot times.
- **Observed** ([`TimeAxis.observed`](../../../reference/parallelism.md#firecube.plugin_sdk.TimeAxis.observed)): regular cadence for placement, real
  observation times for storage. A ten-minute sensor rarely stamps files at
  the slot boundary; the observation arrives at `00:00:02` or `00:10:07`.
  Firecube floors each timestamp onto the cadence to find its slot while the
  coordinate array keeps the true time. Readers get honest timestamps and
  the planner still gets a regular grid. This is the regime most real
  products need. The axis stays open-ended: windows materialize as source
  data arrives, and a resume skips the slots that a finished run wrote. See
  [Re-Running A Product](#re-running-a-product).
- **Explicit** ([`TimeAxis.explicit`](../../../reference/parallelism.md#firecube.plugin_sdk.TimeAxis.explicit)): no regular cadence, but the full list
  of timestamps is known upfront. The declaration carries the values, so the
  axis is written and sealed like the grid regime.
- **Discovered** ([`TimeAxis.discovered`](../../../reference/parallelism.md#firecube.plugin_sdk.TimeAxis.discovered)): the timestamps live inside the
  source files. This declares `IrregularTimeAxis(values=AUTO)`, the spelling
  the reference and error messages use. Firecube runs `inspect_item` over
  every item before any write, sorts the collected coordinates, and builds
  the axis from them. Discovery happens once and its result is handed to
  parallel workers by stable reference, which is why `inspect_item` must be
  idempotent, order-independent, and resolvable through references that stay
  valid for the cube's lifetime. Duplicate or missing coordinates are
  refused at discovery time.

The tradeoff runs along two lines. Regular beats irregular when you can
claim it: a regular axis lets Firecube plan slot ranges from the declaration
alone and lets rolling products extend indefinitely, while irregular axes
need the complete value set first. Within each pair, the earlier option is
stricter and the later more honest: grid enforces nominal times, observed
stores what the instrument measured; explicit trusts your list, discovered
trusts the data. Stricter regimes fail earlier and louder, which is what you
want whenever the guarantee genuinely holds.

To declare an axis, start from the routing table in the
[`DirectZarrIngestor` guide](../../../guides/plugins/direct-zarr.md#choose-the-time-axis); the exact constructor signatures are in
the [Index Specification Reference](../../../reference/parallelism.md#index-types).

All regimes share one failure philosophy for coordinates. A stored coordinate
value that differs from an incoming one raises a schema drift error. The error
names the slot and both values. Firecube never merges the two.

## Re-Running A Product

A store that holds earlier runs refuses a run that covers slots of those runs.
Choose how the new run treats those slots. A run with a slot window that is disjoint from every earlier span needs neither
option. The two choices differ in one respect: whether the run keeps or
replaces a written slot.

With `resume_existing`, a resume keeps every written slot. A slot counts as
written when an active span of a complete run covers it. A resume skips such a
slot whole: every array of the slot and its coordinate. It skips the slot even
when the earlier run wrote only some of its arrays. A resume does not compare
the incoming values with the stored values of the slot intents that it skips.
A changed source value therefore does not reach the store. Firecube still
verifies engine-owned arrays against the target before the skip.

A resume writes every other slot. If only a failed or abandoned run touched a
slot, the resume writes it again, because no complete run covers it. A resume
can also carry a slot window. With `resume_existing`, the resume guard admits a
window that overlaps completed spans. With `resume_existing`, the guard also
admits a window that equals the window of an active run. A different window that
overlaps an active span still raises `RangeOverlapError`.

The run records the number of skipped slots as `timestamps_skipped`. A batch
with nothing left to write ends as a no-op span.

With `force_reingest`, the run replaces written slots with the incoming values.
Firecube records each replacement in the control plane. If you set both options,
`force_reingest` wins and the run skips nothing.

A resume refuses two cases:

- In direct write mode, a slot that the plugin addresses with a negative time
  index. A resume cannot judge such an index. Use an absolute index or
  `force_reingest`.
- A store with a damaged event segment of a complete run. A resume reads which
  slots complete runs cover, so it cannot proceed on such a segment.

In staged write mode, a resume can write only part of a stored unit that the
target holds. Firecube merges the stored cells of the target into that unit, so
the resume completes. The run record still shows only the slots that the run
wrote. [Chunk Ownership](chunk-ownership.md#staged-runs) explains the merge and
its limits.

## Serial Store Growth

A serial direct-write store does not need a known final indexed extent. An
indexed array may begin at length zero, and Firecube grows it when an intent
targets a later index. Static arrays are created at their declared shape.

A fixed, preallocated global extent is required only when the plugin opts into
slot-range parallelism; see [How Parallel Zarr Writes Stay Safe](parallel-writes.md) for
that safety model.

## When To Use It

Use `DirectZarrIngestor` when explicit array placement is part of the product
contract, including sparse regions, indexed coordinate writes, or static arrays
that accompany indexed data, and always when you need slot-range parallel
ingestion. If the plugin can return complete, compatible `xarray.Dataset`
batches and serial appends suffice,
[GenericZarrIngestor (Append)](generic-append.md) provides a smaller authoring
surface.

## Next Steps

- **[`DirectZarrIngestor` Guide](../../../guides/plugins/direct-zarr.md)** —
  implement the axis, schema, and write-intent hooks
- **[How Parallel Zarr Writes Stay Safe](parallel-writes.md)** — understand the slot-range
  safety model
- **[GenericZarrIngestor (Append)](generic-append.md)** — compare the complete
  dataset contract
- **[Slot-Based Parallelism: MTG FCI L1C](../../../showcase/mtg-fci-l1c-benchmarks.ipynb)** —
  run a public plugin with parallel slot workers
