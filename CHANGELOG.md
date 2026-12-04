# Changelog

All notable changes to Firecube are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and Firecube package versions follow PEP 440-compatible Semantic Versioning.

## [Unreleased]

### Added

- `ProductChunkRuns.abandon` and `ProductChunkCompact.rebuild` take `dry_run=True`. The call previews the change and writes nothing. `abandon` returns a `RunAbandonResult` with `abandoned=False` and the new fields `dry_run`, `damage`, `event_segments` and `confirmation_required`. `rebuild` returns a `CheckpointResult` with `written=False` and `dry_run=True`.
- Every page that moved has a redirect from its old URL, so old links and bookmarks still work.
- The Operations pages show a Python tab beside the CLI tab for each step that has a Python way. The tabs show the example code and its output.
- Getting Started has two notebooks, "CLI Notebook" and "Python API Notebook". Both follow the learning path. The first uses the CLI. The second uses the public Python API.
- A link to a public API name in the documentation shows a preview of the API entry when you hover over it.
- The documentation has new pages. Each one owns one task or one explanation.
  - Operations: 15 groups, from Ingest Data to Tutorials. Each group has one page for each task. `operations/index.md` lists the groups.
  - Operations, parallel writes: `operations/parallel-writes/fix-refused-slot-range.md`. It says what to do when a slot range is refused.
  - Concepts: 9 groups, from Plugins to Observability. Each group has one page for each concept. `concepts/index.md` lists the groups.
  - Plugin guides: `append-with-a-calendar.md`, `declare-engine-owned-arrays.md` and `move-to-plugin-sdk.md`.
  - Reference: `errors.md` and `cli-conventions.md`.
- The Operations pages on `zarr rechunk`, `zarr upgrade`, the resolved index and `zarr metadata` are split by task. They sit in the groups Adopt A Store, Zarr Metadata, Zarr Layout, Compare And Validate and Inspect A Product. The command `zarr consolidate-time-coord` has its own page, `operations/zarr/consolidate-time-coord.md`.
- The Concepts group Maintaining A Zarr Product holds Zarr Metadata, Multiresolution Layers, Rechunking, Rechunk Gates, Zarr v2 To v3 and Reproducibility.
- The Concepts section has four new pages. They are `concepts/control-plane.md`, `concepts/ledger-and-checkpoint.md`, `concepts/output-formats/zarr/time-axes.md` and `concepts/output-formats/zarr/rerun.md`. The first explains what a product holds next to its data. The second explains which record decides how a run ended. The last two split the page on `DirectZarrIngestor`.
- The parallel Zarr writes group has three more pages in `operations/parallel-writes/`: Preallocate A Product, Plan Slot Ranges, and Start And Verify Workers.
- The Concepts section has a group Snapshots, Releases And Archives in `concepts/versioning/`. It holds seven pages. The overview compares a snapshot, a release and an archive. One page each explains metadata snapshots, inventories, releases, archives, pinned releases and Tensogram. These features work on Zarr products only.
- The Glossary has the new entries Archive, Digest inventory, Metadata snapshot and Release.

### Changed

- Each Concepts page explains one concept and carries a figure. Each Operations page covers one task and shows the CLI and Python ways in tabs. Update links to the pages that moved. The old URLs redirect.
- The documentation site publishes `latest` as a redirect alias to the newest version, not as a copy.
- `firecube chunks runs abandon --dry-run` on a `complete` run with a damaged event segment now prints a warning. The warning gives the damage, the segments and the confirmation that the real command needs. The real command refuses that run, and the preview now says so.
- The Operations section of the documentation has new groups. They are listed in the entry under Added. Use the navigation or `operations/index.md` to find a page by task.
- The Operations index lists each group with one sentence on when to read it. Each group has a list of its pages.
- No Operations section heading starts with "What". Some headings have new names. Update a link that points at an old heading anchor.
- Every Operations page has at most five Next Steps links. Each link has the label Task, Next task, Concept or Reference.
- The documentation policy has a Task Pages section. It holds the template of an Operations page.
- Fourteen pages moved into these groups. Each old path that existed at v0.1.8 redirects to the new page, so old links keep working. Update your bookmarks to the new paths.
  - `parallel-zarr-writes.md` and `fix-chunk-ownership-refusal.md` moved to `operations/parallel-writes/`.
  - `zarr-compare.md` and `firecube-index.md` moved to `operations/zarr/`.
  - `concepts/production-guide.md` moved to `operations/run-in-production.md`.
  - `concepts/performance.md` moved to `operations/tune-performance.md`.
  - `reference/parallelism.md` moved to `reference/index-specification.md`.
  - `concepts/output-formats/archive.md` moved to `concepts/versioning/tensogram.md`.
  - Six pages that are newer than v0.1.8 moved to `operations/zarr/` with no stub. Three are the pages on `zarr upgrade`, `zarr rechunk` and `zarr metadata consolidate`. Three are the pages on adopted stores and metadata.
- The message that refuses an interrupted upgrade now names `operations/recover/recover-interrupted-upgrade.md`. The message that refuses a slot range of `zarr slots` now names `operations/parallel-writes/fix-refused-slot-range.md`.
- The pages cut repeated explanations to links. Each rule now has one owner page.
- The page on snapshots is now four pages in `operations/snapshots/`: `take.md`, `list-and-show.md`, `compare.md` and `restore.md`. They sit in the Operations group Snapshots. Update links to the old folder `operations/zarr/snapshots/`. The old index page redirects to the group Snapshots of `operations/index.md`.
- The Operations groups Snapshots, Releases and Archives are separate. The page "Read An Archive With Xarray" is `operations/archive/read-a-release-with-xarray.md`. The page on Tensogram is now `concepts/versioning/tensogram.md`. Update links to it.
- The page on changing Zarr metadata is split into three pages. "Change Zarr Metadata" covers `zarr metadata set`. "Apply A Plugin Metadata Revision" covers `zarr metadata apply`. The explanation is the Concepts page "Zarr Metadata".
- The old Maintenance group of the Operations section is now one page.
- The pages on `zarr rechunk`, `zarr upgrade` and the resolved index are split by task. The pages are in `operations/zarr/rechunk/`, `operations/zarr/upgrade/` and `operations/zarr/resolved-index/`. The old single pages `rechunk.md`, `upgrade.md` and `resolved-index.md` no longer exist. They were newer than v0.1.8, so they have no redirect. Update links to the new pages.
- The page on `zarr compare` covers the default check. The bit-for-bit check `zarr compare --strict` has its own page, `compare-strict.md`.
- The page `operations/parallel-writes/run.md` now gives the overview of the six steps. Each step with detail links its own page. The headings of `run.md` changed, so update a link that points at an old anchor.
- The product label has one owner page, `concepts/product-label.md`. The glossary, the configuration page and the CLI conventions link to it and no longer explain the label.
- The list of commands that need stopped writers now includes `zarr upgrade`, `zarr rechunk`, `zarr multires` and `zarr consolidate-time-coord`. The documentation now says that `zarr index rebuild` needs `--product-name`, as `adopt` does.
- The Concepts section of the documentation has new groups. They are listed in the entry under Added. `concepts/index.md` names each page once. Use it to find a page.
- Three pairs of Concepts pages are merged, and each old path redirects to the new page. `concepts/chunkmanager.md` and `concepts/chunk-management.md` are now `concepts/control-plane.md`. `concepts/orchestration/write-safety.md` is now `concepts/parallel-writes/concurrent-runs.md`. `concepts/orchestration/execution-shapes.md` is now part of `concepts/orchestration/external-orchestrator.md`. Update your bookmarks to the new pages.
- Two Concepts pages are newer than v0.1.8 and have no redirect. `product-label.md` is in `concepts/`. `resolved-index.md` is in `concepts/output-formats/zarr/`. The page `concepts/zarr-products/attributes-after-metadata-revision.md` is now part of `concepts/zarr-products/zarr-metadata.md` and redirects there.
- The Operations pages on releases, Tensogram archives, `zarr upgrade`, `zarr rechunk`, `zarr metadata consolidate`, parallel writes and retries link the Concepts pages for the reasons. They no longer repeat them.
- The URL `operations/chunk-manager/snapshots.md` that existed at v0.1.8 redirects to `operations/recover/rebuild-the-checkpoint.md`.
- The 36 content pages of Concepts that were revised now carry a practical example. The example is a real command with its real output, or a real snippet. A snippet that was not run is labelled a sketch. `benchmarks.md` is the named exception. The glossary and the index are exempt.
- The Concepts page "What A Product Holds" is now "Control Plane" in the group The Product And Its Records. The group Configuration And Storage holds Configuration Model and Product Storage.
- Three Concepts titles changed. "What A Rechunk Does And What It Costs" is now "Rechunking". "What The Rechunk Gates Protect" is now "Rechunk Gates". "What Changes When A Store Moves From v2 To v3" is now "Zarr v2 To v3 Migration". The page paths do not change.
- No title or section heading of a Concepts page starts with "What". Two titles still start with "How": "How A Plugin Runs" and "How Parallel Writes Stay Safe". The maintainer bans only "What".
- The Next Steps links of a Concepts page are labelled `Task`, `Next concept` or `Reference`. The limits of a page sit in a note titled "Limits".
- The Concepts index page lists each group with one sentence on when to read it and links the pages of the group.
- The documentation policy (`.prompts/docs-policy.md`) has a section "Concept Pages". It sets the title, the lead, the example, the limits note and the Next Steps labels.

### Fixed

- Intake catalogs of an S3 product now resolve their storage options from the environment when you open the catalog. Earlier catalogs held `${FIRECUBE_*}` placeholders, which Intake 2.0.9 does not expand. The catalog now holds the keys as `{{ env(...) }}` templates and no secret. It holds the endpoint template only when the product storage has a custom endpoint. Export the `FIRECUBE_*` variables before you open the catalog. Generate the catalog again to replace an old one.
- The documentation of the S3 verify step now says that the step needs `FIRECUBE_STORAGE_TYPE=s3`.
- The documentation now gives the right default for the archive format, zip or Tensogram.
- The documentation now gives the right name of the completeness record of `zarr rechunk`.
- The documentation of `adopt` now says what the command writes: the control plane and the product label. On a store that is a product already, the command writes no run and exits 0.
- The documentation of the tutorial "Change Metadata Of An Adopted Store" now matches its steps. You create an xarray store, adopt it, change its metadata and compare snapshots. You create no release.
- The documentation of `zarr rechunk` now says that an omitted layout option keeps the stored value, except the chunk key encoding and the shard index. A run with no layout option resets both.
- The documentation of `zarr rechunk` now says that a source holds Zarr v3 documents or Zarr v2 documents, never both.
- The documentation of `zarr compare` now lists the messages that the command prints for a layout difference and for a content difference.
- The documentation of `zarr validate` now says that the command has no `--format` option. The table of the keys of its JSON report is not on the page yet. See `plans/TODO.md`.
- The documentation no longer says that distinct groups are always safe to write in parallel. The page on parallel writes states the conditions.
- The documentation now says that a run with no attempt marker is stale 3600 s after the last update of its record. It also says that the stale thresholds are defaults and not fixed values.
- The documentation now states the rule that admits a concurrent run in one place, `concepts/parallel-writes/concurrent-runs.md`. The other pages link it.
- The documentation of the configuration file now lists the five top-level sections that the code accepts: `storage`, `database`, `plugins`, `archive` and `metrics`.
- The documentation now says that a slot range must cover whole stored units. A stored unit is a chunk, or a shard when the array is sharded.
- The documentation now says that Zip is the default archive format. The earlier text named Tensogram for packaging.
- The documentation now says that `zarr_consolidate` makes an ingest write no consolidated metadata image.
- The documentation now says what an interrupted ingest leaves. Ctrl-C exits 130 and SIGTERM exits 143. Both leave the run `started` and leave the attempt marker. Ctrl-C releases the claims and SIGTERM keeps them. The next ingest is refused until you run `firecube chunks runs abandon`. A maintenance command that Ctrl-C interrupts records the run `failed`.
- The documentation of `enable-observability` no longer tells you to pass `--option run_id`, which the CLI refuses with exit 2. Firecube assigns the run id. To tie a run to an external job, set `KFP_RUN_ID`.

## [0.1.9] - 2026-11-27

### Added

- The module `firecube.plugin_sdk` holds every Firecube name a plugin imports:
  templates, hooks, context and result types, array specs, errors, and the
  storage and time helpers. It holds the names that a plugin needs from the two
  modules `firecube.ingestor.api` and `firecube.core.api`. It also holds the
  strict-compare names. They are the function `strict_compare_zarr_stores`, the
  three types `StrictCompareReport`, `StrictDifference` and
  `StrictDifferenceKind`, and the two layout types `StoredLayout` and
  `LayoutDifference`. It loads no Click and no CLI module. Import the Firecube
  names that your plugin uses from `firecube.plugin_sdk`. The page
  `docs/reference/plugin-sdk.md` lists them.
- The top-level module `firecube` is the Python door for code that works on a
  product. It exports `open_product`, `Product`, `restore_archive` and
  `discover`. It also exports the result and request types and the definition
  types, such as `ZarrArraySpec`, `ZarrGroupSpec` and `IndexSpec`. It exports
  the marker constants `ATTR_COORD_MANAGED` and `ATTR_PREALLOCATED`. It does not
  export the layout types `StoredLayout` and `LayoutDifference` of a strict
  comparison. `firecube.plugin_sdk` exports them. `firecube.plugin_sdk` does not
  export the marker constants. A name loads on its first access, so `import firecube` imports no
  maintenance or ingestor module. The page `docs/reference/python-api.md` lists
  the names.
- `firecube.open_product` opens a product store. Use it as a
  context manager. It yields a `firecube.Product` and reads the recorded label.
  It refuses a store that records a label other than the one you pass. By
  default, it also refuses a store that records no label. It closes the manager
  it built on exit.
  - After the block ends, the handle refuses use. Every family, `records`,
    `ingest` and `adopt` raise one `RuntimeError`.
  - A family that you took inside the block refuses too, when you use it after
    the block.
  - `identity` and `label` stay readable after the block.
- `Product.records` reads the control-plane records of a product. It writes
  nothing. Each sequence it returns is a tuple, oldest first.
  - Runs: `list_runs`, `read_run`, `unfinished_runs`, `stale_runs`, `has_runs`
    and `latest_producer`.
  - Spans: `list_spans`, `spans_overlapping`, `spans_of_run`,
    `has_active_spans` and `slot_coverage`. A slot range is half-open:
    `[start, end)`.
  - Claims: `held_claims`, `stale_claims` and `find_claim`.
  - Index record: `find_index_record`.
  - Releases: `list_releases`, `read_release`, `find_release` and
    `current_release`.
  - Snapshots: `list_snapshots` and `read_snapshot`.
  - Metadata revisions: `list_applied_metadata_revisions(mark_undone=False)`.
    It works on a product that `firecube.open_product` opened.
  - `firecube` exports `ProductRecords`, `RunInfo`, `SpanInfo`,
    `ClaimInfo`, `RunProducer`, `UnfinishedRuns`, `ReleaseRecord` and `Snapshot`.
    These are the types that the methods return.
  - `firecube` does not export `ChunkManager`. Read the records
    through `product.records`.
- `RunInfo` gains the field `ledger_number`. It is the number of the ledger
  entry that decides the state of the run. `list_runs` and `read_run` set it on
  a store of the ledger layout. It is `None` in every other answer.
- Each maintenance command that needs an open product is a method of `firecube.Product`. The methods are
  grouped as the command tree is, so `firecube zarr metadata apply` is
  `p.zarr.metadata.apply()`.
  - Metadata: `p.zarr.metadata.apply()`, `p.zarr.metadata.set()`,
    `p.zarr.metadata.consolidate()` and `p.adopt()`.
  - Archive: `p.archive.create(archive, ...)`. `archive restore` needs no open
    product, so it is the function `firecube.restore_archive(archive, target, ...)`.
    Each takes the archive once, as a `file://` URI. A plain path raises
    `ValueError`. The suffix names the format: `.zip` is `zip` and `.tgm` is
    `tensogram`. The keyword `format=` decides a name that has no such suffix.
    A `format=` that contradicts the suffix raises `ValueError`.
    `p.archive.create()` takes no exclusive claim.
  - Release: `p.release.create()`, `p.release.verify()`, `p.release.diff()`,
    `p.release.export()` and `p.release.open_store()`.
  - Snapshot: `p.snapshot.take()` and `p.snapshot.restore()`.
  - Index and slots: `p.zarr.index.rebuild()`, `p.zarr.index.verify()`,
    `p.zarr.preallocate()` and `p.zarr.slots()`.
  - Zarr layout: `p.zarr.consolidate_time_coord()`, `p.zarr.upgrade()`,
    `p.zarr.rechunk()` and `p.zarr.multires()`.
  - `p.release.verify()` returns a `ReleaseCheck`.
  - `p.release.open_store()` returns a read-only Zarr store. Every key of the
    store reads at the object version that a pinned release records.
  - `p.zarr.preallocate()` mints the run id `preallocate:<16 hex>` when the
    caller gives none.
  - `p.zarr.slots()` returns the plan that `firecube zarr slots` prints. Pass
    one window of the plan to `p.ingest`.
  - `p.zarr.preallocate()` and `p.zarr.slots()` take the plugin as a class or as
    its registered name and build the plugin context themselves. The caller
    needs no deep import.
- The family `p.chunks` holds the chunk and run maintenance of
  `firecube chunks`. The maintenance commands of `firecube chunks` call it. The
  read commands use `p.records`.
  - `p.chunks.delete_plan()` returns a `ChunkDeletionPlan`. `p.chunks.delete(plan)`
    deletes exactly the records of that plan and plans nothing again. It takes
    `manifest_only` and `storage_only`. It has no `dry_run`, because the plan
    holds the chunk count, the size, the products and the records.
  - `p.chunks.delete_span_plan()` returns a `SpanDeletionPlan`.
    `p.chunks.delete_span(plan)` takes `dry_run`, `force`, `time_dim` and
    `yes_i_really_mean_it`.
  - `delete` and `delete_span` raise `ConfigurationError` for a plan that
    another product, or another storage endpoint, made. They also raise it for
    a plan that their planning method did not make.
  - `p.chunks.runs.abandon()` and `p.chunks.runs.abandon_stale()` abandon runs.
  - `p.chunks.claims.clear()` and `p.chunks.claims.clear_stale()` clear claims.
  - `p.chunks.compact.rebuild()` and `p.chunks.compact.status()` rebuild and
    read the checkpoint.
  - Each method returns a frozen result type. `delete_plan` has no
    `yes_i_really_mean_it`. Pass `include_metadata=True` to include metadata.
- `firecube.list_products(base, *, driver=None)` lists the product stores under a
  base URI. It returns one `ProductLocation` for each store, with the label or
  `None`. `firecube chunks --all-products` calls it.
- `p.snapshot.diff(before, after)` returns a `SnapshotDiff`. `p.zarr.validate()`
  returns a `ZarrValidation`.
- The families `p.advise`, `p.catalog` and `p.parquet` call the code that the
  commands `firecube advise`, `firecube catalog` and `firecube parquet` ran.
  - `p.advise.batch_size()` returns a `BatchSizeAdvice`. `p.advise.compliance()`
    returns a `ComplianceReport`.
  - `p.catalog.intake()` returns the catalog document as a `dict`.
  - `p.parquet.validate()` returns a `ParquetValidation`.
    `p.parquet.consolidate()` returns a `ParquetConsolidation`.
  - `p.parquet.consolidate()` takes the keyword `report`. It is a callable that
    receives the progress lines. Its default is `None`.
  - A method of a family that works on one format refuses a product of another
    format. It raises `ConfigurationError` that names both formats.
    `p.advise` and `p.zarr.validate()` need `zarr`. `p.parquet` needs `parquet`.
    `p.chunks` and `p.catalog` take every format.
- `firecube` exports the names that the methods of the product need. They are
  the seven families `ProductChunks`, `ProductChunkRuns`, `ProductChunkClaims`,
  `ProductChunkCompact`, `ProductAdvise`, `ProductCatalog` and `ProductParquet`.
  They are also `list_products`, the frozen result types, and four existing
  types: `IngestResult`, `DiscoveryRequest`, `SourceItem` and
  `ResolvedIndexRecord`. The page `docs/reference/python-api.md` lists them.
  - The four names `ProductIdentity`, `RevisionRun`, `MultiresResult` and
    `MultiresPlan` are exported too. A public signature names each of them.
  - A type that is only a field of a result is not exported. An example is the
    entry type of `MultiresPlan`.
- The module `firecube.errors` holds the Firecube-specific errors of the
  public surface. Import them from it. The page `docs/reference/exceptions.md`
  lists them.
  - It has `FirecubeError` and the Firecube classes that the `Raises` sections
    name. One of them is `RemovedConfigKeyError`. `p.ingest` and
    `p.zarr.preallocate()` raise it when `options` holds the key `output_name`,
    which Firecube no longer accepts. Import it from `firecube.errors`.
  - A public call also raises documented built-ins, such as `TypeError`,
    `ValueError`, `FileNotFoundError` and `RuntimeError`. The module does not
    hold them.
  - Each name is the class that its defining module defines. An `except` clause
    that names the old module keeps matching.
  - Every class derives from `FirecubeError`, so `except FirecubeError` catches
    each of them. Before, `GroupNotFoundError` was only a `KeyError` and
    `NotAGroupError` was only a `ValueError`. They keep these bases.
  - `import firecube.errors` imports no maintenance or ingestor module. A name
    loads on its first access.
- `p.ingest` runs a plugin into the product as one recorded run, from Python.
  It takes the plugin as a class or as its registered name, never as an
  instance. It takes the source URIs, the options, the resume and force
  switches, and one slot window of a plan. It refuses a local source that does
  not exist, an `upload_workers` below 1, and `dry_run` for a plugin that
  overrides `run`. A handle that was opened with no name, on a store that
  records no label, takes the `PRODUCT_NAME` of the plugin.
- `IngestResult` gains the field `run_id`. It names the run record under
  `.firecube/runs/`.
- `write_mode` is a required keyword of `p.ingest`, `p.zarr.preallocate()` and
  `p.zarr.slots()`. It is `"direct"` or `"staged"`. A call without it raises
  `TypeError`. An unknown value raises `ValueError`. The library never picks a
  write mode for you, as the CLI never does with `--write-mode`.
- Run records name the producer of the run in `meta.producer`. The record holds
  the plugin name, distribution and version, the Firecube version and a digest
  of the run configuration. The `source.kind` field is `vcs`, `editable`,
  `wheel` or `unknown`. A `null` value means the value is unknown.
  - `firecube ingest` writes it to the `run_started` and `run_failed` records.
  - `firecube zarr preallocate` writes it to the `run_started`,
    `run_completed` and `run_failed` records.
  - The `run_completed` record of an ingest and the span records do not carry it.
- A product can hold an exclusive maintenance claim, with the domain
  `<product>:maintenance:exclusive`. The maintenance commands take it, except
  `archive create`. A command refuses while another claim,
  or another run that is not terminal or is damaged, exists on the product.
  The claim binds the label that the store records, so a second spelling of the
  product URI cannot bypass it.
- A recorded writer now refuses to run while another owner holds the exclusive
  maintenance claim.
  - `firecube ingest` and `firecube zarr preallocate` (also without a
    coordinate) raise `ProductUnderMaintenanceError`.
  - `firecube zarr index rebuild` prints the rendered refusal and exits 1.
  - `firecube archive restore` and `firecube archive create` raise
    `ArchiveClaimError`. `firecube chunks delete` raises `ManifestError`.
  - Firecube records one `run_failed` for a refused ingest or preallocate.
  - A refused archive restore, archive create, delete or index rebuild leaves
    no run record. A refused archive restore also writes nothing into the
    target.
  - `firecube archive create` and `firecube chunks delete` check the claim
    again after they acquire their own claim.
  - If the claim is stale, clear it with `firecube chunks claims clear`, or
    abandon its run with `firecube chunks runs abandon`.
  - A `firecube zarr preallocate` without a coordinate records the start of
    its run before its first write. It checks the exclusive claim at that
    point.
- The command group `firecube snapshot` captures the metadata documents of a
  product. The commands are `take`, `list`, `show`, `diff` and `restore`. A
  snapshot holds the exact bytes of every Zarr metadata document and of the
  control-plane documents. A Zarr v2 document that sits beside a `zarr.json` is
  a metadata document. It holds no chunk. Snapshots live in the new directory
  `.firecube/metadata/`.
  - `firecube snapshot take` makes an `observation` snapshot and takes no claim.
  - A maintenance run makes a `coherent` snapshot while it holds the exclusive
    maintenance claim.
  - `firecube snapshot take --inventory` also records the size and the sha256
    digest of every object in a digest inventory, and names it in the snapshot.
    It reads every chunk, in blocks. It refuses, and writes nothing, if a
    metadata document changes meanwhile. Without the flag no chunk is read.
  - `firecube snapshot restore <record hash>` puts the metadata documents of a
    snapshot back onto a product. It is the undo of a bad Zarr metadata
    revision. It takes the exclusive maintenance claim, takes a snapshot first,
    and is recorded as the maintenance operation `snapshot_restore`. Restore
    the snapshot that it takes to undo the restore. The command refuses the
    alias `latest`.
  - `snapshot restore` writes no chunk. It refuses and writes nothing if the
    data layout changed since the snapshot. A layout change is an array or group
    that appeared or went, or a new shape, chunk grid, codec, data type or fill
    value. It refuses a snapshot or a product that holds both Zarr formats.
- The command group `firecube zarr metadata` changes attributes in the metadata
  documents of a product with a recorded Zarr metadata revision. The commands
  are `revisions`, `list`, `apply`, `set` and `consolidate`. There is no
  `firecube migrate` command and no alias for it.
  - `revisions` lists the Zarr metadata revisions that installed packages
    register. `list` lists the ones that a product records.
  - A run of `set` or `apply` takes the exclusive maintenance claim and writes
    its plan before its first write. It takes a coherent snapshot before the
    change and no snapshot after it, because the plan holds the new bytes. A run
    of `consolidate` that has an image to refresh takes the claim and records a
    run. It writes no plan and takes no snapshot.
  - A real run needs a control plane. On a store that has none, it exits 1 and
    writes nothing. Run `firecube adopt` first. `--dry-run` prints the
    plan and writes nothing.
  - Run the same `apply` command again to resume an interrupted run. A run of
    `set` is not resumed: abandon it and call `set` again.
  - The latest completed run of a metadata revision decides. If you give the
    options of that run, the command writes nothing. If you give other options,
    including those of an earlier run, the command applies them. Firecube
    refuses the same id at another version of its distribution.
  - A resume with other options than the interrupted run refuses. A journal that
    an older version wrote records no options and matches any options.
  - The run checks before each document write that it still holds the exclusive
    maintenance claim. If the claim is gone, the run exits 1 before the next
    document.
- The command `firecube adopt` gives a Zarr store that Firecube did not write a
  control plane.
  - `firecube adopt` on a Zarr format 2 store prints a warning on
    stderr. The warning says that Firecube cannot append to the store and that
    ingest and preallocate do not support it. A Zarr format 3 store prints no
    warning.
- `firecube zarr metadata set KEY=JSON...` changes the attributes of one node.
  Pass `--remove KEY` to take an attribute away, and `--node` to name the node.
  The root group is the default. A value that is not valid JSON is a plain
  string, so `title=Daily` sets `"Daily"` and `product_version=2` sets the
  number 2.
  - Each call is an ad-hoc Zarr metadata revision. Firecube generates its id,
    `firecube:ad-hoc-<uuid4>`, and you never choose it. `--note TEXT` keeps free
    text in the record of the change.
  - A rebuild from plugin code does not reproduce an ad-hoc change. The command
    warns once on stderr if a plugin produced the store. It warns on a dry run
    too. `firecube zarr metadata list` marks ad-hoc runs.
  - There is no built-in metadata revision `firecube:set-attrs` and no
    `--set` option of `apply`. `apply` takes `--option KEY=VALUE` for a plugin
    metadata revision.
  - An interrupted ad-hoc run is not resumed. Abandon it with
    `firecube chunks runs abandon`, then call `set` again.
- A plugin can name the root attribute that holds the version of its dataset.
  Declare the class variable `VERSION_ATTRIBUTE` on the ingestor, for example
  `VERSION_ATTRIBUTE = "dataset_version"`. A value that is not a non-empty
  string raises `TypeError` when Python defines the class. `firecube release
  create` reads the attribute and refuses a version that differs from it. The
  Zarr metadata revision code writes the attribute, and a release never does.
  A plugin without the class variable gets no check.
- A plugin can register its own Zarr metadata revision in the entry-point group
  `firecube.zarr.metadata.revisions`. The public contract is
  `ZarrMetadataRevision`, `StoreView`, `AttributePatch`, `ZarrMetadataPlan`,
  `ReleaseRecord`, `NodeView` and `ABSENT`, all in `firecube.plugin_sdk`. The guide
  "Write A Zarr Metadata Revision" explains the contract.
  - A Zarr metadata revision never creates a release. The contract has no
    `from_release` and no `to_release`.
  - Firecube sorts the attributes of a plan into physical, interpretation,
    descriptive and unknown classes.
  - A run changes interpretation attributes only with `--allow interpretation`.
    It changes unknown attributes only with `--allow unknown`.
  - A run never changes a physical attribute.
- A run of a Zarr metadata revision sets the root attribute
  `firecube_last_modifier`. It names the operation `zarr_metadata_revision`, the
  run and the time. The run id of a Zarr metadata revision starts with
  `zarr-metadata-revision-`. Its snapshot carries the trigger
  `zarr-metadata-revision-before`. The runs of `zarr upgrade` and `zarr rechunk`
  record the operations `zarr_upgrade` and `zarr_rechunk`. A release and a
  snapshot restore set no root attribute.
- `firecube zarr metadata list` marks a Zarr metadata revision that a
  `snapshot restore` undid. The row shows the state `undone` and the keys that
  the restore rewrote. After the restore, `firecube zarr metadata apply` applies
  the metadata revision again.
  - A completed Zarr metadata revision records a digest of each value it wrote.
    A completed restore records the keys it rewrote to another value. For each
    key, the latest write decides.
  - A restore that rewrote only some keys of a metadata revision still marks it
    undone. A restore that stops before it completes marks nothing.
  - Only `apply` and `list` read this state. An ingest, a `depends_on` check and
    a release record do not.
  - The order of the records is the wall-clock order of their start.
- The command group `firecube release` names a finished state of a cube. The
  commands are `create`, `list`, `show`, `verify`, `diff` and `export`. A release
  binds a version string to a coherent snapshot and an inventory. Releases live
  in the new directory `.firecube/releases/`. A release is `copied` or `pinned`.
  A release never writes a Zarr document of the cube. It sets no root
  attribute. It applies no Zarr metadata revision and runs no upgrade. If the
  cube is not ready, `release create` refuses, writes nothing and names the
  command to run first.
  - `firecube release create VERSION --output URI` copies the release to a new
    artifact and verifies the copy against the inventory. A URI that ends in
    `.zip` writes one local ZIP file. Any other URI writes a plain Zarr store,
    local or on S3. Nothing may exist at the output. Firecube writes the release
    record only after the check passes.
  - The artifact holds the objects of the cube, its own release record and a
    `refs/current.json` that names the release. Opening or restoring the
    artifact shows its own release as current.
  - `firecube release create VERSION --retain-versions` records the S3 version
    id of every object and copies no bytes. It is experimental. It needs a
    versioned S3 bucket and the `fsspec` storage driver. It refuses the
    `obstore` driver, an unversioned or suspended bucket, and an object without
    a version id. A lifecycle rule that expires noncurrent versions destroys the
    pinned bytes. The command refuses, and writes nothing, if an enabled rule
    of that kind covers the prefix of the product. It also refuses if it cannot
    read the lifecycle of the bucket. The message names the permission
    `s3:GetLifecycleConfiguration`. Grant it, then run the command again.
  - A rerun of a pinned release checks every pin, the bucket versioning and the
    lifecycle before it makes the release current. It refuses if a pin is lost
    or the versioning differs from the record. It also refuses if the lifecycle
    cannot be read or expires noncurrent versions of the product.
  - `--output` and `--retain-versions` exclude each other, and one is required.
    There is no `--archive`, `--archive-full` or `--inventory` option. Use
    `firecube archive create --since VERSION` for an incremental backup, and
    `firecube snapshot take --inventory` for a pin without bytes.
  - `--dry-run` prints what the release would write and what the cube does not
    meet. It hashes no object and exits 1 when something is unmet.
  - `--note TEXT` keeps free text in the release record.
  - If the plugin that produced the cube declares a version attribute, the root
    attribute must hold VERSION. Otherwise the command refuses and names
    `firecube zarr metadata apply`. If no plugin resolves, one line says that
    Firecube did not check the attribute.
  - The record lists the Zarr metadata revisions that completed runs applied to
    the cube. The record is created once and never changes.
- `firecube release verify` checks the artifact or the version pins of a release
  against its inventory. It never reads the live cube, so it does not see an
  edit of a live chunk. A ZIP artifact reports whether it is present, missing or
  changed. A store artifact reports whether it is intact. Both list the changed,
  lost and added keys, and an artifact may hold nothing else. A pinned release
  reports the bucket versioning, the lifecycle and the listed versions. The JSON
  output holds this check under the key `objects`. Its fields `versioning` and
  `lifecycle` are `unchanged` or `changed`. The versioning is `changed` when it
  differs from the recorded state. The lifecycle is `changed` only when it cannot
  be read or a rule now expires noncurrent versions of the product. The text
  line reads `versioning:`.
  `--sample N` checks N random versions instead of all. The command exits 1 when
  an artifact is missing or differs, a version is lost, a bucket setting
  changed, or no such release exists.
- `firecube release diff VERSION [OTHER]` compares a release with the live cube,
  or two releases. It reports the metadata documents and nodes that differ. It
  lists the Zarr metadata revisions applied between the two sides and the arrays
  whose shape differs. It lists the data objects that one side adds, drops or
  changes. It compares data objects only when both sides carry an inventory of
  the same kind. The live cube has none, so a comparison with it says so. The command exits 0 whether
  or not the sides differ, and 1 when a release does not exist.
- `firecube release export VERSION --output URI` copies a pinned release to a
  plain Zarr store or a local ZIP file and verifies the copy. It reads each
  object at the version that the release pins, so a later delete or overwrite
  does not change the export. It writes nothing to the cube and does not change
  the release record. It refuses a release that has an artifact already. A
  product restored from the artifact is not an independently verifiable copy:
  its release still pins the version ids of the source.
- `firecube archive restore` restores an incremental backup. It follows the
  markers down to the full backup, checks every backup before it writes, and
  applies the backup chain oldest first. A broken backup chain writes nothing
  and records no run. If a write fails in the middle of the chain, the target
  stays partly restored. `firecube archive create --since` refuses an
  incremental archive that deletes a key whose name holds a control character,
  such as a newline. Restore cannot restore such a key. Write a full archive
  instead.
- `firecube release create --output` and `firecube archive create` refuse a
  local product that holds a file the storage driver does not list. The
  `obstore` driver does not list a name that ends in `#<digits>`, such as
  `payload#12`. Rename such a file. The `fsspec` driver already refused it.
- A zip archive can hold the reserved root entry `firecube-archive.json`, the
  marker of a backup. The marker has the keys `version`, `mode` (`full` or
  `incremental`), `previous_release`, `previous_backup_uri`,
  `previous_backup_digest`, `inventory`, `metadata_manifest` and `deleted_keys`.
  `firecube archive info` prints the mode, the version, the previous release and
  the number of deleted keys. Restore never writes the marker into the product.
  `archive validate` does not count it as a product key.
- The storage capability `ObjectVersions` lists the versions and delete markers
  of a versioned S3 bucket. The `fsspec` driver reports it on S3 only.
- Every release, every `firecube archive create` of a product and every
  `firecube snapshot take --inventory` writes an inventory manifest under
  `.firecube/releases/inventories/`. It lists every object of the product with
  its size and digest, or its S3 version. The inventory is exact only while no
  writer runs, so stop the other writers before you create the release.
- `firecube archive create --since REF` writes an incremental ZIP archive. REF
  is a release version, or a snapshot taken with `snapshot take --inventory`
  whose archive an earlier `archive create` recorded. The archive holds each
  object that is new or changed since REF, every Zarr metadata document and the
  list of deleted keys. `archive restore` applies the chain.
  - Every `archive create` of a product, full or incremental, takes a snapshot
    and a digest inventory. It records their ids, the archive URI, the archive
    digest and the predecessor in its run record.
  - The predecessor is the archive that REF records. If REF has none,
    the command refuses and names a full `archive create`.
  - An incremental create refuses any existing output, also with `--overwrite`.
  - The command does not check the health of the chain of its predecessor.
  - `archive create` of a ZIP archive to a `.tgm` path is a usage error.
    Restore picks its reader by the suffix.
  - A ZIP archive stores its entries uncompressed, because chunks are already
    compressed. `--compression` applies to a Tensogram archive only.
- The template option `zarr_unit_write_buffer` (off by default) makes a
  `DirectZarrIngestor` run join the region pieces of a stored unit and write the
  complete unit together. If a unit is not supplied completely, the run writes it
  piece by piece. It needs `zarr_region_write_concurrency` at 1, the default.
- A run that loses a write claim to another writer now stops and records
  `failed` with `ClaimLostError`. The `run_failed` record names the claim in
  `meta.lost_claim`. Inspect the group before you recover.
- `--dry-run` exists on `firecube ingest`, `firecube snapshot take`,
  `firecube release create`, `firecube zarr multires` and
  `firecube zarr index rebuild`. It also exists on `firecube zarr metadata set`,
  `firecube zarr metadata apply`, `firecube snapshot restore` and
  `firecube adopt`. A dry run writes
  nothing. It makes the refusals of the real run, except the ones listed below.
  - `firecube ingest --dry-run` exits 1 when the resume guard, the index, the
    fresh-target rule or an exclusive maintenance claim would block the run.
  - The dry runs of `firecube zarr metadata set`, `firecube zarr metadata apply`
    and `firecube adopt` do not check for a held exclusive maintenance claim.
    The dry run of `firecube zarr preallocate` does the same. They exit 0 while
    the real run exits 1.
  - A dry run of `firecube ingest` does not check the staged sparse-window
    refusal. It does not run the pod-startup drift check of a DirectZarr
    product. It does not resolve a remote `AUTO` irregular axis.
  - `firecube release create --dry-run` hashes no object. It prints what the
    cube does not meet and exits 1 when something is unmet.
  - `firecube snapshot restore --dry-run` lists the document changes that a
    restore would make, and writes nothing.
- The root option `firecube --debug` prints the traceback of an error. The
  variable `FIRECUBE_DEBUG=1` does the same.
- `firecube zarr compare` reports each differing attribute key on its own line,
  as `attrs[<key>] <left> != <right>`. It treats identical NaN attribute values
  as equal.
- `ExecutionParams` is a public class in `firecube.ingestor.api`. It holds how a
  run executes. The fields are `write_mode`, the slot window (`slot_start`,
  `slot_end`, `slot_size` and `slot_group`), the static-array owner
  (`static_owner_slot_start` and `suppress_static_emission_for_non_owner`) and
  `dry_run`. A plugin reads it from `IngestContext.execution`.
- `firecube zarr metadata set`, `firecube zarr metadata apply`,
  `firecube snapshot restore`, `firecube adopt` and `firecube release create`
  ask for confirmation on a terminal. Off a terminal, they exit 2 unless you
  pass `--yes-i-really-mean-it`. `--dry-run` skips the question.
- `firecube zarr upgrade` upgrades a Zarr v2 product to Zarr v3 in place. It
  takes `-t/--target`, `--dry-run`, `--yes-i-really-mean-it` and `-f/--format`.
  It takes no `--write-mode`. The Python call is `p.zarr.upgrade()`.
  - It writes one `zarr.json` beside each v2 node. It moves and rewrites no chunk.
  - It compares the v2 view with the v3 view bit for bit. Then it deletes every
    v2 document and the root document last. If the comparison fails, the command
    deletes the new documents and exits 1.
  - The run holds the exclusive maintenance claim. It takes a coherent snapshot
    before it writes, and none after. If the run stops, run the same command
    again to resume it.
  - A store that records no label exits 2 and names `firecube adopt`. Run
    that command first.
  - A Zarr v3 store exits 0 and changes nothing.
  - A node with no v3 form exits 2 and changes nothing. Examples are a string
    dtype, the order `F`, the codec gzip and a Delta filter.
  - An array with a null v2 fill value must store every chunk. If a chunk is
    missing, the command exits 1 and changes nothing.
  - The result is an ordinary writable v3 product. It holds no v2 document.
- `firecube zarr rechunk` copies a Zarr product into a new output with another
  layout. The layout is the chunks, the shards, the codecs and the chunk key
  encoding of every array. The command never writes the source. The Python call is
  `p.zarr.rechunk()`. It takes no `--write-mode`.
  - `-t/--target` names the existing source product and `--output` names the
    new product. The command takes no `-i/--input-data`. The output must not
    exist. It takes the label of the source. `--product-name` sets another
    label. With `--format json`, the key `output` holds the URI of the output.
  - Set the layout with `--chunks`, `--shards`, `--codec`, `--chunk-key-encoding`
    and `--zarr-format`. `--shards none` gives unsharded arrays.
  - A chunk size in hours, such as `time=24h`, needs a regular, described time
    axis. Otherwise the command exits 2 at planning. Give a count of steps.
  - A layout change admits numeric and datetime dtypes only. A string array
    exits 2 at planning and the command writes nothing.
  - The source must record a label, and a pin must hold it. A snapshot with an
    inventory pins the source, and so does a pinned release. The pin whose
    snapshot was taken last wins. A copied release pins nothing. A release is
    not needed. Run `firecube adopt` and `firecube snapshot take --inventory`
    first. A source with no pin exits 2 and names that command.
  - With a pinned release, the payload copy reads the source at the recorded
    version. This needs the `fsspec` driver. The final comparison
    (`strict_compare_zarr_stores`) reads the live source, values included. With
    a snapshot inventory, the command hashes the source against the inventory
    after the copy. A source that changed since its pin is refused. Take a new
    snapshot with `--inventory`.
  - The command writes the chunks, then every array and group document with the
    root last. It then compares the new product with the source bit for bit,
    checks the source against its pin, and writes a completeness record.
  - If a check fails, the command writes no record and exits 1. Firecube
    refuses such a product as a source.
  - If the run stops, run the same command again to resume it. Firecube refuses
    an output that holds anything else. It also refuses a resume with another
    layout, `--workers` or `--memory-budget`.
  - If you omit `--codec`, each array keeps the codecs that follow
    `sharding_indexed`, such as `crc32c`. `--codec` replaces the whole chain.
    `--shards none` on a source with such codecs exits 2 and writes nothing.
    Add `--codec` to declare the chain. A codec after `sharding_indexed` other
    than `zstd`, `blosc` or `crc32c` exits 2.
  - `--workers N` sets the writer threads. The default is 4. Each thread writes
    only its own output shards.
  - `--memory-budget` sets the bytes that the plan lets all writers hold. The
    default is `2GiB`. It is a plan figure, not a memory ceiling. The read
    buffers of the store library are not counted.
  - If the budget is too small for a direct read, the copy runs in two stages.
    It keeps scratch arrays at `<output URI>.rechunk-scratch` and deletes them
    after each array.
  - `--dry-run` prints the plan, the expected memory and the scratch size. It
    creates no output and writes no control plane.
  - `--zarr-format 2` exports a Zarr v2 product. It has v2 documents only and
    no shards. A zstd codec needs `level`, such as `zstd:level=3`.
  - A v2 export gives an integer array the fill value `null` and writes every
    chunk. A time-valued int64 array with a NaT fill keeps its fill.
  - Not every v3 product has a v2 form. A layout with shards, a big-endian
    dtype or a codec outside bytes, zstd, blosc and crc32c exits 2.
- `firecube zarr metadata consolidate` refreshes the consolidated metadata
  image of a product. After an append, the default reader of zarr-python and
  xarray reads the old shapes until you run it. The Python call is
  `p.zarr.metadata.consolidate()`. It takes `-t/--target`, `--dry-run` and
  `-f/--format`, and no `--write-mode`.
  - It rebuilds the image of every group that already has one. It writes the
    deepest group first and the root last. It writes no chunk and no other
    document.
  - The run holds the exclusive maintenance claim. It is recorded as the
    maintenance operation `zarr_metadata_consolidate`.
  - A product with no image, or with current images, exits 0 and writes nothing.
  - A store that holds both Zarr v3 and v2 documents exits 1 and writes nothing.
  - `--dry-run` lists the documents the command would write.
  - A store that records no label exits 2. Run `firecube adopt` first.
- `firecube ingest` logs one warning when a run grows or adds an array. The
  warning applies if the root `zarr.json` holds a consolidated image that the
  run does not refresh. It names
  `firecube zarr metadata consolidate --target <uri>`. Run that command after
  the ingest. The warning does not cover a stale image of a child group.
- `firecube zarr compare --strict` compares two stores bit for bit. NaN
  payloads, signed zeros, fill bytes, attributes, dimension names and each
  consolidated metadata image count. A difference exits 1, not 3.
  - A layout difference only warns and exits 0. Layout is the chunks, the shards,
    the codecs and the chunk key encoding.
  - A v2 store compared with a v3 store may differ only where the v2 format
    requires it. Give the source store first.
  - A store that holds both v2 and v3 metadata exits 2.
  - The Python call is `strict_compare_zarr_stores` in `firecube.plugin_sdk`. It returns
    a `StrictCompareReport`.
- The digest inventory of a snapshot, a release or an archive hashes each object
  in blocks of 8 MiB, so memory use stays bounded.
  - `firecube release verify` of a copied release hashes the objects of the
    artifact and lists the changed, added and lost keys. The JSON output has
    the keys `changed_keys`, `lost_keys` and `added_keys` only when the list is
    not empty.
- The storage protocol gains three calls. They matter to you only if you write a
  storage driver.
  - `read_version` of `ObjectVersions` takes the keywords `start` and `end` and
    reads one byte range of one version. It checks the version that the store
    answers.
  - `hash_object` returns the size and sha256 digest of one object, read in
    blocks.
  - The capability `StagedUploads` lists and deletes the staging files that a
    stopped local write leaves. Only local bindings report it.
- A run record that Firecube cannot read as a valid record is now `damaged`. A
  run is `complete`, `failed`, `abandoned`, `started` or `damaged`. The statuses
  `orphaned` and `unknown` no longer exist. A zero-byte `run.json` with no event
  segments is no run for 120 seconds after its last change. After that it is
  damaged. If Firecube cannot read the file's age, the record is damaged at once.
  - A run record is also damaged in three more cases. Its `run_id` differs from
    the name of its directory under `runs/`. Its `run_stale_threshold_s` or
    `updated_at` holds a boolean, or a number that is not positive and finite. Its
    entry under `runs/` is a file, not a directory. A missing or `null` field
    stays valid.
  - A damaged run blocks every writer that a started run blocks. The maintenance
    and resume refusals name the run and print the command that abandons it. The
    exit code is 1. The refusal of an ingest to a fresh output names no run and
    no command.
  - A damaged run that has event segments also stops the commands that read the
    spans. These are `chunks list` and `chunks compact rebuild`. Each exits 1,
    names the run and prints the abandon command.
  - An ingest with `validate_zarr=true` or `force_reingest=true` reads the
    spans too, and a damaged segment stops it the same way. A `force_reingest`
    with no slice keys meets the segment only after its payload writes. A plain
    `resume_existing` append reads no history and is not stopped.
  - The printed abandon command carries `--yes-i-really-mean-it` when the run
    has event segments. Without segments it carries no such flag. Every refusal
    that prints the command follows this rule.
  - A damaged run is never stale. `firecube chunks runs abandon --all-stale`
    skips it and lists it as skipped.
  - `firecube chunks runs list` shows the run with the status `damaged` and the
    reason. It prints `-` in the `State` column, because the age of a damaged
    run cannot be trusted. `--status damaged` selects these runs.
    `--status started` does not.
  - `firecube chunks runs abandon --run-id` abandons a damaged run. This
    includes a run with no readable `run.json` and no event segments. It also
    includes a stray file under `runs/` and a `run.json` that is a directory.
    The abandon deletes that file or directory first.
  - If a damaged run has event segments, it can have completed. The abandon
    then needs `--yes-i-really-mean-it`, also in a terminal. Without the flag it
    exits 2 and writes nothing. `--dry-run` prints what leaves the projection
    and says that the abandon needs the flag.
  - One case has no recovery. A run is complete, and one of its event segments
    is unreadable. The abandon of that run writes no ledger entry and leaves the
    status `complete`. It exits 0. The printed abandon command does not repair
    the run.
  - `firecube archive restore` of a Tensogram archive restores each run with the
    status that the archive records. A run whose archived record holds no valid
    status is restored as damaged. Before, it was restored as complete.
  - The abandon deletes no payload from the store.
  - The page "Abandon A Damaged Run" in the operator documentation describes
    the recovery.
- `StorageDriverConfig.from_options()` builds the `driver=` argument of
  `firecube.open_product` from plain values. Use it to open an S3 product from
  Python.
  - The keywords are `driver`, `endpoint_url`, `access_key`, `secret_key`,
    `region`, `path_style` and `anonymous`.
  - It raises `ValueError` for an unknown driver, an endpoint that is not a URL,
    or only one of `access_key` and `secret_key`.
  - It takes no session token.
  - A setting that you give in `driver=` is never overridden by the environment.

### Changed

- `firecube.Product` is a class of its own. It holds the handle that
  `firecube.open_product` opens and has no other base class than `object`. The
  attribute `identity` is read-only. Assigning to it raises `AttributeError`.
- `p.archive.create()` and `firecube.restore_archive()` take the archive once.
  Before, they took the reference, the local path and the format as three
  keywords. Pass the archive as a `file://` URI, as `--archive` takes it. Drop
  `archive_path=` and `archive_format=`. Pass `format=` only for a name that has
  no `.zip` or `.tgm` suffix.
- `p.archive.create()` and `firecube.restore_archive()` admit an archive as the
  CLI does. One admission serves both calls.
  - A `file://` URI that names a host, such as `file://localhost/x.zip`, raises
    `ValueError`. The text is the text of `--archive`.
  - A `format=` that contradicts the suffix raises `ValueError` before any
    write. `format="zip"` on a `.tgm` name and `format="tensogram"` on a `.zip`
    name are examples.
  - An unknown `format=` raises a `ValueError` that names `format`, not
    `archive_format`.
  - The case of `format=` does not matter, as the case of `--archive-format` does
    not. `format="ZIP"` works and means `zip`.
  - A call that creates a Tensogram archive raises `DeprecationWarning`. The text
    is the text of the CLI notice.
  - `firecube archive create --archive file:///x.zip --archive-format
    tensogram`: before, it exited 0 and wrote a Tensogram archive under a `.zip`
    name that `archive restore` cannot read. Now it exits 2 before any write.
    It prints this on stderr, with a blank line before the last line:

    ```text
    Usage: firecube archive create [OPTIONS]
    Try 'firecube archive create --help' for help.

    Error: --archive names a .zip file, but the archive format is tensogram. Name a .tgm file, or use --archive-format zip.
    ```
- The `RuntimeError` of a closed handle ends with `open it again to use it`.
  Before, it said `open it again to build a manager`. The public class has no
  manager.
- `p.ingest` refuses the key `run_id` in `options`. The engine assigns the run
  id. Do not pass the key in `options`.
- The four checks of an ingest input exist once, in `p.ingest`. The order is
  `dry_run`, the local source, `upload_workers`, then the reserved option keys.
  The CLI maps each library error to its exit code and message.
- `firecube chunks delete` and `firecube chunks delete-span` refuse a plan when
  the store changed since the plan was made. The command exits 1 and prints
  `The records of ... changed since the plan was made`. Before, the common
  race was a reingest during the confirmation prompt. The command then kept
  the data and exited 0 with a warning. Run the command again to make a new
  plan.
  - A changed store is a planned record that was rewritten, trimmed or deleted,
    or the same store reached through another endpoint.
  - A writer that publishes in the instant after the last check can still cost
    payload. The deletion can then raise `StalePlanAfterDeletionError`.
    A deletion with `storage_only=True` skips the record commit and its check.
  - A successor record with the same write timestamp, status and extent is not
    detected.
  - The deletion also reads the ledger head of each planned product, to find a
    changed store.
  - `firecube chunks delete-span` also reads more of the store than before.
    The command stays among the commands that read the whole history of runs
    until v0.2.0, because `delete_span_plan` lists every span.
- `firecube chunks delete --all-products` prints the summary of the products that
  it already deleted when a later product refuses a stale plan. The command then
  prints the same `Error:` line and exits 1. Before, it printed the `Error:` line
  and no summary, so the output did not show which products it had deleted.
- A deletion plan is opaque. `ChunkDeletionPlan` and `SpanDeletionPlan` have no
  public constructor and compare by identity.
  - A plan holds a private snapshot that it took when `delete_plan` or
    `delete_span_plan` made it. `delete` and `delete_span` act on that snapshot
    only.
  - `plan.chunks` and `plan.spans` are a listing for the reader. If you edit
    them, the deletion does not change. `plan.bases` is read-only.
  - A plan that `delete_plan` or `delete_span_plan` made in this process works
    on every handle of the same store, a handle that you opened later included.
    A handle of another store refuses it.
  - A plan has no public constructor. Building a plan, or calling
    `dataclasses.replace` on one, raises `TypeError`.
  - A plan that reaches `delete` or `delete_span` and was not returned by the
    planning call is refused with `ConfigurationError`. A copy is one example.
    The store stays unchanged. The message names `delete_plan`, or
    `delete_span_plan` for `delete_span`, and tells you to make the plan again.
  - A plan does not survive another process or pickling. Make the plan again in
    the process that deletes.
- `p.chunks.runs.abandon(run_id, *, reason, yes_i_really_mean_it=False)` takes the
  acknowledgement that `firecube chunks runs abandon` asks for.
  - A damaged run that has event segments raises `ConfigurationError` without
    `yes_i_really_mean_it=True`. The abandon makes the spans of the run leave
    the records. Before, the method abandoned it with no acknowledgement.
  - `abandon` and `abandon_stale` raise `ConfigurationError` for an empty or
    blank `reason`. The text is `The reason of an abandon must not be empty.`
    The call writes nothing.
  - `firecube chunks runs abandon --run-id X --reason ""` on a stale run: before,
    it exited 0 and abandoned the run. Now it exits 2, prints
    `Error: The reason of an abandon must not be empty.` and writes nothing.
  - `firecube chunks runs abandon --run-id X --reason ""` refuses the blank reason
    first. It does so before the confirmation prompt and with `--dry-run`. It
    exits 2 and prints the same `Error:` line. Before, the prompt came first,
    and `--dry-run` printed `Would abandon` for the blank reason.
  - `firecube chunks runs abandon --all-stale --reason "" --yes-i-really-mean-it`
    with one stale run: before, it exited 0 and abandoned the run. Now it exits 2,
    prints the same `Error:` line and writes nothing.
  - Pass a reason that holds a character other than whitespace.
- `p.zarr.multires()` returns a frozen `MultiresResult`, or a frozen
  `MultiresPlan` with `dry_run=True`. Before, it returned a `dict`.
  - Both have the attributes `product`, `group`, `store_uri` and `layers`. The
    attribute `layers` is a tuple.
  - A `MultiresPlan` also has `plan`. It is a tuple of entries with the
    attributes `layer`, `lat_factor`, `lon_factor` and `replaces_existing`.
  - `firecube zarr multires` prints the same JSON as before, with and without
    `--dry-run`.
- The mappings of `ZarrValidation` and `NodeDiff` are read-only. Assigning to an
  item raises `TypeError`. `ZarrValidation` has the mappings `expected_chunks`,
  `max_indices` and `absent_chunk_indices`, and the items of
  `static_marker_failures`. `p.snapshot.diff()` returns the `NodeDiff` objects
  inside a `SnapshotDiff`.
  - `dataclasses.asdict`, `copy.deepcopy` and `pickle` of a `ZarrValidation` or a
    `NodeDiff` raise `TypeError`. The same holds for a `SnapshotDiff` that
    contains a `NodeDiff`. A `SnapshotDiff` of two identical snapshots has no
    `NodeDiff`, and the three calls succeed on it.
  - Call `to_dict()` to get a JSON-ready `dict` from these types. `NodeDiff` and
    `SnapshotDiff` have a `to_dict()` method, as `ZarrValidation` does.
    The JSON output of `firecube snapshot diff` is the result of
    `SnapshotDiff.to_dict()`.
  - `dataclasses.asdict` of a `ChunkDeletionPlan` raises `TypeError`, because
    `bases` is read-only. `dataclasses.asdict` of a `SpanDeletionPlan` also
    returns the private fields of the plan.
  - `ChunkDeletionPlan` and `SpanDeletionPlan` have a `to_dict()` method. It
    returns the public fields only. Serialise a plan with `to_dict()`.
- Two methods refuse a bad argument, as the CLI does. Each raises
  `ConfigurationError` before it does any work.
  - `p.zarr.validate()` accepts `on_timeout="warn"` and `on_timeout="fail"`
    only. Before, it accepted any string.
  - `p.parquet.consolidate()` accepts a string for `codec`. Before, a `codec`
    that is not a string raised `AttributeError`. The message for a valid or an
    unknown codec string is unchanged.
- The library text of `ExclusiveMaintenanceRefusedError` names
  `p.chunks.runs.abandon` and the command `firecube chunks runs abandon`. Before,
  it named the internal method `ChunkManager.abandon_run`. The CLI text does not
  change.
- `p.zarr.preallocate()` raises `firecube.errors.SlotWindowError` for a window
  that does not fit the index. Before, it raised a class of the same name that
  the ingestor defined. That class was no subclass of the core class, so an
  `except` clause for the core class missed it. One class of that name exists
  now. The exit code and the message of the CLI do not change.
- A `run_id` under `[plugins.<name>]` in the config file is refused. The command
  exits 2 and prints the reserved-key text. Before, it accepted the key. Take
  the key out of the config file.
- `firecube parquet consolidate --codec <unknown>` exits 2 and prints
  `Unknown Parquet codec ...`. Before, it exited 1 with a DuckDB error. The
  allowed codecs are `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4`
  and `lz4_raw`. The command refuses any other codec before any SQL runs.
- `firecube ingest` with an input that is wrong twice now reports the
  store fault or the preparation fault first. The second fault is a rule that
  moved into `p.ingest`. The first fault is a store that fails to open, or a
  fault of the CLI preparation. A command with one fault behaves as before.
- Ten maintenance commands now follow one lifecycle. The commands are:
  - `release create`, `snapshot restore` and `adopt`.
  - `zarr metadata set`, `zarr metadata apply` and `zarr metadata consolidate`.
  - `zarr upgrade` and `zarr rechunk`.
  - `archive create` and `archive restore`.
  - Each command checks the product before it does any work. A held claim, an
    unfinished run or a damaged run refuses the command with exit 1. The
    message names the claim owner or the run.
  - A dry run makes the same check and exits with the same code as the real run.
    It takes no claim and writes nothing.
  - A command that has nothing to do reports it only after the check. Before,
    some commands reported it while a claim or an unfinished run blocked the
    product.
  - If you press Ctrl-C while a real run works, the command attempts to record
    the run as failed. It releases the claim and exits 130. Run the command
    again. It needs no abandon.
  - An interrupt after the run completed, during the final release of the
    claims, can leave the run complete. The command still exits 130.
  - An interrupt during the release of the claims repeats the release. The
    command absorbs two such interrupts. A third interrupt ends the command. It
    prints a warning for each claim it did not release and stops the heartbeat of
    that claim, so the claim goes stale. Clear it with
    `firecube chunks claims clear`, or abandon its run.
  - If a storage error stops the write of a run record, the command exits 4
    and attempts to release its claims. This holds for each of the ten commands,
    `archive create` included. Such an error is an `OSError` with the error
    number ENOSPC, EDQUOT, EFBIG, EROFS, EIO, ESTALE or ETIMEDOUT. A full disk
    is one example. Every other command exits 4 for such an error too. An
    `OSError` with no such number still exits 70. Before, a storage error of this
    kind exited 70.
  - A hard kill still leaves the run started and the claim held. A hard kill
    during `archive create` leaves the claim held and no run record. Follow
    "Recover Runs And Claims" in the operator documentation.
  - `adopt` now takes the exclusive maintenance claim. A kill between its two
    records therefore leaves a run that `chunks runs abandon` releases.
  - A command that keeps a journal writes the start record first, then the
    journal, then its first change to the store. This holds for
    `snapshot restore`, `zarr metadata set`, `zarr metadata apply`,
    `zarr upgrade` and `zarr rechunk`.
  - `zarr metadata set` and `zarr metadata apply` record the start of a new plan
    before they take the snapshot of the metadata documents. If the plan is
    refused after the snapshot, the command records the run as failed.
- If the completion record of `firecube release create` cannot be written, the
  command now exits 70, or 4 for a storage error. It attempts to record the run
  as failed. If another process abandoned the run, the command exits 1 instead.
  The release is already current. Run the command again. It reports that the release is current.
  Before, the command exited 0 and warned that the run stayed started.
- `p.adopt()` now raises
  `ExclusiveMaintenanceRefusedError` when a claim, an unfinished run or a
  damaged run blocks the product. The error carries the claim ids in `claims`
  and the run ids in `runs`. Before, the adopt call took no claim.
- A store now has the layout `ledger-v1`. A writer of this version writes
  `.firecube/schema.json` with `schema_version` `v3` and `layout` `ledger-v1`.
  It writes run events with the `schema_version` `v3`, and it still reads `v2`
  events.
  - The ledger in `.firecube/ledger/` decides the state of every run. A run that
    ends takes the next number through a create-if-absent write, so two writers
    never share a number. The `run.json` of the run records the outcome for
    information only.
  - The checkpoint in `.firecube/checkpoint/` holds the stored fold of the
    ledger. A reader starts from it and reads only the entries after it. A
    writer writes a new checkpoint at every 10th entry.
  - The ledger number sets the order of the history, not a time in `run.json`.
    A clock that runs fast or slow no longer changes which run wins.
  - The directory `.firecube/attempts/` holds one marker file for each attempt
    that has not ended. It replaces `.firecube/active/`. A marker holds the
    heartbeat of its attempt. The heartbeat goes stale after 120 s.
  - A run keeps its directory `.firecube/runs/<run id>/`. A writer names its
    event segments `events-<attempt>-<NNNNN>.jsonl`. It never overwrites the
    segment of another attempt.
  - A writer refuses a store whose `schema.json` names another layout. It exits
    1 and writes nothing.
  - A digest inventory leaves out `.firecube/schema.json`.
- The first writer that meets a store of an earlier layout upgrades it. The
  store is a v0.1.8 store, or a store with no `schema.json` that holds a run.
  There is no migration command. A dry run does not upgrade the store.
  - The upgrade reads the whole history of runs of the store. It numbers each run that
    ended, in the order of `completed_at` and then run id. It writes an attempt
    marker for each run that has not ended. It writes a checkpoint. It deletes
    `.firecube/active/` and `.firecube/compact/`. Last, it replaces
    `schema.json`.
  - The upgrade also records the run `ledger-upgrade`, with the ledger token
    `upgrade-fence`. If a run has that id already, the id is `ledger-upgrade-2`,
    and so on. `firecube chunks runs list` shows this run.
  - A kill during the upgrade leaves a store that the next writer upgrades
    again. Every step is safe to repeat. Two writers can upgrade at once and
    reach the same result.
  - The first write after the upgrade scans the whole run history. For each run
    that ended, it also lists the run directory, reads the event segments of a
    complete run and writes its ledger entry. The write of the checkpoint adds
    to this work.
  - The cost of this first write grows with the number of old runs. The
    second write costs far less.
  - Every writer that starts before the swap of `schema.json` pays this cost.
  - Run one ingest, or `firecube chunks compact rebuild`, on a v0.1.8 store
    before many pods start. Then the pods do not all pay the upgrade.
- A v0.1.8 writer is refused on an upgraded store. v0.1.8 refuses a run event
  with another schema version. The upgrade records the run `ledger-upgrade`
  with a `v3` event, so every store that the upgrade touched holds one.
  - A v0.1.8 plain ingest, resume ingest and ingest with `force_reingest=true`
    and no slot range read that run. Each is refused before any write. This holds
    when every other run of this version failed.
  - A parallel-pod ingest of v0.1.8, which is `force_reingest=true` with a slot
    range, is not refused before it writes. It reads no run first. It can write a
    run and a chunk before it fails.
  - Stop every older writer of a store before the first writer of this version
    starts. Going back to v0.1.8 on an upgraded store is not supported.
- `firecube archive restore` now holds the exclusive maintenance claim and sets
  the layout of the target.
  - An ingest that starts during a restore is refused and takes no ledger
    number.
  - The restore never copies the attempt markers, `schema.json` or the
    checkpoint of an archive. A writer writes a new checkpoint at the next 10th
    entry. To write it at once, run `firecube chunks compact rebuild`.
  - If the archive holds a ledger, the target gets the layout `ledger-v1`. If the
    archive predates the ledger, the restore upgrades the restored history under
    its claim. It does this before it records its own completion.
  - If the upgrade inside a restore fails, `schema.json` keeps the old layout.
    The restore run is recorded as failed and takes no ledger number. The next
    writer finishes the upgrade.
  - One case breaks this. If the record of that failure fails too, the restore
    numbers a failed entry in the old-layout store. Every later upgrade stops at
    that entry. No automatic recovery exists.
  - The restore refuses an archive with a damaged ledger before it writes. The
    dry run refuses it too. An example is a checkpoint with no ledger entry.
  - A restore that the command refuses without `--overwrite` does not upgrade
    the existing target. A dry run does not upgrade it either. A restore with
    `--overwrite` upgrades an existing target of the old layout before its
    admission checks.
  - A Tensogram archive records the ledger number of each run. The restore
    replays the runs in that order.
- A maintenance command now checks the product by a listing of
  `.firecube/attempts/`.
  - Every marker refuses the command, except the marker of its own run. This
    holds for a marker that an abandon marked, and for a stale marker.
  - The command then reads the claims of a set of domains by key. The set is the same for every run. It does
    not list `.firecube/claims/`.
  - A refusal that names a run with a stale, ended or abandoned marker prints the
    stale sweep, `firecube chunks runs abandon --all-stale`. An abandon by run id
    leaves the marker. Only the sweep deletes it. A refusal for a live or damaged
    run still prints the abandon by run id.
  - Do not delete a marker by hand. The sweep deletes the marker of an attempt
    only when its heartbeat is stale and its claims are retired.
  - A check on a path that has no `.firecube/` directory writes nothing and
    creates no directory. A command that the check refuses leaves the store as it
    was. A refusal after the run started can leave a snapshot and a record of the
    failed run.
- `firecube chunks delete` and `firecube chunks delete-span` now check the
  product the same way.
  - They refuse while any attempt marker is present. They read claims by key.
  - The check no longer reads the claim records that S3 keeps after a release.
- The storage calls of four commands no longer grow with the number of prior
  runs. The commands are `firecube ingest`, `firecube zarr slots`,
  `firecube chunks list` and `firecube chunks delete`.
  - The cost of `chunks list` grows with the number of stored slots.
  - These commands read the whole history of runs by their job: `chunks runs
    list`, `release list`, `snapshot list` and `archive create`.
  - These commands read the whole history of runs until v0.2.0:
    - `adopt`, `chunks delete-span`, `chunks claims list`, `chunks claims clear`
      and `chunks runs abandon`.
    - `chunks compact rebuild`, `chunks compact status`, `snapshot take`,
      `snapshot restore`, `release create` and `release diff`.
    - `zarr metadata apply`, `zarr metadata set`, `zarr metadata list`,
      `zarr rechunk` and `zarr upgrade`.
  - A refused plain ingest rerun reads the whole history when the checkpoint
    counts a failed run that may hold spans. This is the one exception for
    `firecube ingest`.
  - The count never decreases. It stays when the same run id succeeds later. A
    checkpoint rebuild does not lower it. The exception therefore does not end
    when no failed run holds a span.
  - A command that walks the payload keys costs in proportion to the payload.
    One example is `release verify`.
  - A test lists every command with its cost class. A new command that reads the
    whole history of runs fails the test until its row is added.
  - These paths now send far fewer requests on a store with many prior runs.
    - An append resume, an ingest with a slot range and `force_reingest`.
    - A refused plain rerun, `zarr slots`, `chunks list` and `chunks delete`.
    - A GenericZarr append and the admission check of a maintenance command.
  - With the number of stored slots constant, the request count of a path stays
    flat as prior runs grow. A store with more stored slots reads more
    checkpoint blocks.
- A GenericZarr run now reuses its copy of the time coordinate across
  batches and does not read it again for each batch. It reads the state chunks that a batch overlaps, and no others. A staged
  run lists no payload-discovery key under `.firecube/` when it finds the Zarr
  groups of a target.
  - GenericZarr writes the attribute `firecube_tail_generation` on the time
    array. It replaces the value with a new token each time it cuts the tail of
    a failed batch back to the length before the batch. A store without the
    attribute is at the first generation.
  - A run compares the token before it reuses its copy of the time coordinate.
    Therefore a tail that was cut and then appended back to the same length is
    not reused.
  - A tool that compares the attributes of the time array sees the new
    attribute after a failed batch.
- `ChunkManager` renames its read methods. This affects code that reaches it
  through `firecube.core.controlplane`. Read through `product.records` instead.
  - `list_chunks` is `list_spans`, and `ChunkInfo` is `SpanInfo`. The field
    `slot_ranges` of a `SpanInfo` is half-open. The field `record` keeps the
    inclusive `time_index_ranges`.
  - `list_runs(non_terminal=True)` is `unfinished_runs`.
  - `list_stale_runs` and `list_stale_claims` are `stale_runs` and `stale_claims`.
  - `list_claims` is `held_claims`.
  - `get_resolved_index` is `find_index_record`.
  - `read_run_journal` is `find_run_journal`.
  - `latest_run_producer` is `latest_producer`.
  - `read_release(version=None)` is `current_release()`.
  - `rebuild_compact` is `write_checkpoint`.
  - `scan_runs` and `list_run_journals` are private. Call `list_runs` or
    `find_run_journal`.
  - `ensure_slot_index_model` no longer exists. No command called it.
- `firecube plugins create` generates a plugin that imports only `firecube.plugin_sdk`.
  The plugin requires `firecube>=0.1.9`. It carries the test
  `tests/test_import_boundary.py`, which fails on any other Firecube import. An
  existing plugin is not changed.
- `typing_extensions>=4.5` is now a declared dependency of Firecube. It was
  installed only as a dependency of another package. Firecube needs it for the
  `deprecated` decorator in the stub files of the two deprecated modules.
- `resolve_storage_config` no longer exports storage settings to the
  environment by default. Pass `export_env=True` to export storage settings.
  The CLI passes it. The function is a CLI helper in `firecube.cli._resolve`.
- `firecube archive create --dry-run` and `firecube archive restore --dry-run`
  now refuse four cases that only the real run refused before.
  - A missing input, or a malformed archive or source structure.
  - An existing destination without `--overwrite`.
  - A held write claim.
  - A label conflict.

  Two checks remain real-run-only. One is the CRC check of the payload of a
  standalone (full) zip archive. The dry run of an incremental backup chain
  reads the whole chain, and so reads every member for its CRC. The other is the
  refusal of a symlink at a kept target path under `--overwrite`.
- `firecube archive create --archive-format zip` exits 2, not 1, when you pass
  `--group`, `--start-date`, `--end-date` or `--variables`. The message is
  unchanged.
- The text of `MissingProductNameError` now reads `Option:  --product-name
  <name>`. It read `CLI flag:  --product-name <name>`.
- `firecube zarr index rebuild` records the canonical target URI in its run
  record. It recorded the URI as the user typed it.
- `firecube zarr multires` and `firecube zarr consolidate-time-coord` leave one
  fewer temporary `firecube_chunks_*` directories.
- Releasing a claim now raises `ClaimReleaseError` when its heartbeat write is
  still in flight after `stale_threshold_s`. The claim goes stale. Clear it
  with `firecube chunks claims clear` after its process has stopped.
- Stop every older writer of a product before a writer of this version writes
  to it. The older version can overwrite or delete the claim of a new writer.
- A claim change now compares against the record that the writer read last. A
  stale handle, `firecube chunks claims clear` and the stale-claim sweep no
  longer delete the claim of a new owner.
- A claim record gains the fields `state`, `incarnation` and `revision`. A
  record of an older version reads as held.
- A local product now holds the hidden file `.firecube/claims/.firecube-claims.lock`
  beside its claim records. Do not delete it. NFS is not supported for the
  claims of a local product.
- On S3, releasing a claim now replaces its record with a `released` record.
  Claim listings and admission checks ignore it. No action is needed.
- On a storage protocol that cannot write conditionally, such as `gs` and
  `memory`, claim acquire, renewal and record reads now raise
  `ConfigurationError`.
- A claim listing now raises the listing error when the claims directory cannot
  be listed. Before, it returned no claims.
- `firecube archive validate` on a zip archive now applies the marker checks of
  restore. It reports INVALID for a marker that restore refuses, such as
  `{"mode":"garbage"}`.
- `firecube archive info` on a zip archive prints the marker, when the archive
  has one. The `--format json` output of a zip archive gains the key `marker`,
  which is `null` without a marker.
- `firecube archive create` now writes a ZIP archive by default. It wrote a
  Tensogram archive by default before. Pass `--archive-format tensogram` to keep
  the old format. Name a `.zip` file in `--archive`. A script that names a `.tgm`
  path without the flag now exits 2.
- `firecube archive create --archive-format zip` without `--overwrite` now
  publishes through a hard link, so a lost race cannot replace an archive that
  appeared meanwhile. A filesystem that has no hard links, such as some FUSE
  mounts, makes the command fail. Use `--overwrite` there.
- `firecube_last_modifier` and `firecube_release` are now reserved root
  attributes, so a plugin that declares either name as a root group attribute
  is refused with a `ConfigurationError`. Rename the attribute in the
  `ZarrGroupSpec` of the root group.
- A first write of a GenericZarr product now refuses a dataset whose root
  attributes hold a reserved name, as a DirectZarr product does. The names are
  `firecube_slot_index_model`, `firecube_slot_index_model_identity_hash`,
  `firecube_resolved_index`, `firecube_resolved_index_identity_hash`,
  `firecube_last_modifier` and `firecube_release`. The refusal is a
  `ConfigurationError`, exits 2 and comes before any payload write. The run is
  recorded as failed. Drop these attributes from the dataset. An append does not
  check them.
- A command that reads the journal of a maintenance run now refuses three kinds
  of journal. One records no `schema_version`. One records a `schema_version`
  other than `v1`. One holds an entry with no digest. The command exits 1 and
  names the run.
  This applies to the journals of `zarr metadata set`, `zarr metadata apply`,
  `snapshot restore`, `zarr upgrade` and `zarr rechunk`. No release wrote such a
  journal. A build of this version from before the journal format settled did.
- `firecube zarr multires` now refuses while another run holds the exclusive
  maintenance claim. `firecube zarr consolidate-time-coord` does the same
  unless you pass `--dry-run`. Both print the refusal and exit 1. Neither takes
  a claim or records a run. Stop the maintenance run, or wait for it to end,
  before you start either command.
- `firecube chunks snapshots` is now `firecube chunks compact`. The commands
  are `firecube chunks compact rebuild` and `firecube chunks compact status`.
  The old name stays as a hidden alias for one release. Use the new name in
  scripts.
- The command `firecube chunks compact rebuild` now writes the checkpoint at
  the head of the ledger. It reads every block that the checkpoint names and
  rebuilds a damaged or missing one. It writes nothing for a ledger with no
  entry. Run it after a long tail of entries or after damage to the checkpoint.
  - `firecube chunks compact status` reports the checkpoint number, the ledger
    head, the tail, the age and the manifest. The tail is the number of entries
    after the checkpoint.
  - The `--format json` output of both commands has new keys.
  - The output of `rebuild` has the keys `product`, `checkpoint`, `head`,
    `written`, `manifest` and `repaired`. Read `checkpoint` and `head` in place
    of `generation`. Read `manifest` in place of `snapshot_path`. Stop reading
    `records`, `locked` and `remote`.
  - The output of `status` has the keys `exists`, `checkpoint`, `head`, `tail`,
    `manifest`, `blocks`, `active_spans`, `written_at`, `age_seconds` and
    `age_human`. Read `checkpoint` in place of `generation`. Stop reading
    `records` and `completed_before`.
  - The upgrade deletes the files of `.firecube/compact/` after it writes the
    checkpoint. A directory that holds a permanent guard file stays with that
    file. Firecube does not read the old contents. If the upgrade cannot write
    the checkpoint, it warns and goes on, and readers replay the ledger.
  - The manifest value `latest_pointer` and
    `describe_control_plane()["latest_pointer"]` name the file
    `.firecube/checkpoint/_hint.json`.
  - Firecube ignores the old `.firecube/snapshots/` directory and
    `.firecube/LATEST.json`. Delete these files if you no longer need them.
  - The metric names do not change.
  - The text output of `rebuild` now says "checkpoint", not "compact cache".
    - A rebuild prints `Rebuilt checkpoint for <product>`.
    - A dry run prints `Would rebuild checkpoint for product`.
    - A refusal prints `Cannot rebuild checkpoint for <product>`.
    - Change a script that matches the old text to match the new text.
- `-t/--target` is now the one spelling of the product URI on every command
  that takes one. `firecube zarr preallocate` and `firecube zarr slots` now take
  `-t` as the short form.
  - It replaces `-p/--product` on `firecube zarr validate`, `firecube parquet
    validate`, `firecube parquet consolidate`, `firecube catalog intake` and
    `firecube advise`.
  - It replaces `-s/--source` on `firecube archive create`.
  - It replaces `-n/--product-name` on `firecube chunks`.
  - Update your scripts. An old flag fails with exit 2 and a hint that names the
    new one.
- The store records the product label once, in `.firecube/product.json`. Every
  command that takes a target reads it back. The CLI never infers the label from
  the URI path. A command that reads the label refuses a store without one. It
  exits 2 and names `firecube adopt`. Run that command once on each
  store that predates this version.
- `firecube zarr index show`, `firecube zarr index verify`, `firecube zarr
  multires` and `firecube zarr consolidate-time-coord` no longer take
  `--product-name`. They read the label that the store records. Stop passing the
  flag to these commands. `firecube zarr index rebuild` keeps `--product-name`,
  with no short form.
- A command that gets a label that differs from the recorded label exits 2.
  This includes `firecube ingest --product-name`, `firecube zarr slots` and
  `firecube zarr preallocate`. `--product-name` is optional on these write
  commands. It sets the label only the first time a store records one. The order
  is `--product-name`, then `default_product_name` in the config, then the
  plugin `PRODUCT_NAME`.
- `firecube archive restore` keeps the label that the archive records. It no
  longer takes the label from the name of the target. If the archive records no
  label, the command exits 2 unless you pass `--product-name <label>`. If you
  pass a label that differs from the archive label, the command refuses it. If
  the target store records another label, the command exits 2 without a write.
  For an archive that records no label, add `--product-name` to your restore
  scripts.
  - The command checks the label of the target a second time, under its claim.
    A writer can stamp another label after the first check. The command then
    exits 2, records no run and writes nothing into the target.
- `firecube chunks list`, `firecube chunks delete` and `firecube chunks claims
  list` take either `--target` or `--all-products`. Without one of them they
  exit 2. They no longer fall back to the `[storage]` base URI of the config
  file. A scan of the base URI prints `[chunks] scanning base <uri>` on stderr
  first.
- Every command now ends with one exit code from a single table.
  - 0: the command did what you asked.
  - 1: a check found a problem or the library refused the operation.
  - 2: the invocation or the configuration is wrong.
  - 3: `firecube advise compliance --strict` found warnings and no errors. No
    other `--strict` option uses it.
  - 4: storage, a path or an optional dependency failed the command.
  - 70: an unexpected error. It is a bug.
  - 130: the operator interrupted or declined the command.
  - `firecube advise compliance --strict` exits 3 for warnings or info, and 1
    for errors. It exited 2 before.
  - `firecube zarr index show` and `firecube zarr index verify` exit 1 when the
    store has no index record. They exited 3 before.
  - An unexpected error prints one `Error:` line and a hint to use `--debug`.
    Check any script that tests for a code other than 0 or 1.
- `-f/--format` takes `table`, `json` or `csv` on every command that has it.
  `table` replaces `text` on `firecube advise compliance`. Use `-f table` or
  leave the flag out.
  - `firecube archive info` no longer offers `csv`.
  - `firecube archive list` and `firecube archive validate` now offer `json`.
  - `firecube zarr index show --json` is now `-f json`.
- `firecube plugins list` prints the name, the module and the first line of the
  description of each plugin in `table`, `csv` and `json`. The JSON output was a
  list of names. It is now a list of objects with the keys `name`, `module` and
  `description`. If one plugin cannot report its descriptor, the command fails.
  Use `firecube plugins describe <name>` to see one plugin.
- The plugin class owns the output format. `GenericParquetIngestor` and
  `GenericTensogramIngestor` now record `parquet` and `tensogram` in the
  manifest and in the run records. They recorded `zarr` before, unless you
  passed `--output-format`.
- `firecube ingest`, `firecube zarr slots` and `firecube zarr preallocate`
  refuse seven keys: `write_mode`, `slot_start`, `slot_end`, `slot_size`,
  `slot_group`, `suppress_static_emission_for_non_owner` and
  `static_owner_slot_start`. The refusal applies to `--option` and to
  `[plugins.<name>]` in the config file. Pass the matching flag, such as
  `--write-mode`, instead.
- A run from Python that sets no `write_mode` now uses `direct`. The default
  was `staged`. The CLI still requires `--write-mode`. A run in `direct` mode
  does not get the checks that only `staged` makes. These are the sparse-window
  refusal, the incomplete-units and promotion checks, and the second
  fresh-target check before upload. If you call the ingestor from Python and
  need those checks, pass `ExecutionParams(write_mode="staged")` in the
  context.
- A data writer now refuses a store that holds Zarr v2 metadata. The writers are
  `firecube ingest`, `zarr preallocate`, `zarr slots`, `zarr multires` and
  `zarr consolidate-time-coord`. The refusal exits 2, names
  `firecube zarr upgrade` and comes before any write. Run that command on a
  Zarr v2 product before you write to it.
  - The refusal covers a store that holds both formats, and a v3 root with a
    child group that has v2 documents only.
  - `firecube ingest --dry-run` makes the same refusal and exits 2.
  - A path that does not exist and an empty directory pass.
  - `firecube adopt`, `firecube release create` and `firecube snapshot`
    keep working on a store with v2 metadata only.
  - `firecube release create` refuses a store that holds both formats. It exits
    1 and writes nothing.
  - A store holds both formats only during `firecube zarr upgrade`. Run the same
    command again to finish an interrupted upgrade.
- A DirectZarr run with `resume_existing` now skips the slots that a finished
  run wrote and writes the other slots. Before, it wrote every slot again and
  left two spans over each slot. A run with `force_reingest` replaces the slots
  and records the replacement. A run with neither option is refused, as before.
  - A slot that only a failed or abandoned run touched is not skipped.
  - A slot that a finished run wrote in part is skipped whole. To complete such a
    slot, or to extend it with another variable, run with `force_reingest`.
  - A resume over a slot window is no longer refused.
  - A resume in staged write mode that writes a chunk only in part keeps the
    stored slots of the chunk and completes.
  - The promotion still refuses the resume when it cannot merge. Then complete
    the chunk in direct write mode, or run with `force_reingest`. The cases
    that stay refused are:
    - A strided write into the chunk.
    - A target driver without conditional writes.
    - A unit above 1 GiB decoded.
    - A target array that encodes its units otherwise than the workspace array.
    - A clipped unit that the target outgrew.
    - A target object that has no array metadata.
    - A slot window that fills a stored unit only in part.
  - A resume in direct write mode is refused when a one-dimensional
    `WriteIntent` of the plugin has a negative time index. The refusal applies
    while the skip is active: `resume_existing` without `force_reingest`, and
    complete runs cover slots on the store. Use an absolute index or
    `force_reingest`.
  - A resume is refused on a store that has a damaged event segment of a
    complete run.
  - If your plugin or script relied on the overwrite, move it to `force_reingest`.
- A GenericZarr run now fails with a `ConfigurationError` when the dataset of
  `build_dataset` cannot be appended. Before, the run completed and wrote
  nothing. The error has three causes. No data variable carries the time
  dimension. The dataset lacks the time dimension. Or the dataset has the
  dimension and no time coordinate variable. The run raises
  `PipelineFailedBatchesError`, and its `first_failure` holds the
  `ConfigurationError`. A dataset of length 0 on the time dimension, and a
  `None` dataset, stay quiet. Change the `build_dataset` of the plugin. It must
  return the declared time dimension, a time coordinate variable and at least
  one data variable that carries the dimension.
- The CLI commands now call the methods of `firecube.Product`. Their flags do
  not change, and a command that has one error behaves as before. Where a
  command has more than one error at once, the refusal that appears first can
  differ. The command now checks the recorded product label before the
  static-owner setting.
  - A float `upload_workers` in a config file is now truncated to an integer.
  - `firecube zarr preallocate`, `firecube zarr slots` and the `index` commands
    hand the plugin the normalised product URI as its target. Before, they
    handed it the raw `--target` text.
- `resolve_product_name`, `resolve_slot_window` and `resolve_storage_config` are
  CLI helpers now. They live in `firecube.cli._resolve` and left
  `firecube.core.runtime` and `firecube.core.product.identity`. The library takes
  the values as arguments: `product_name` and `driver` of `firecube.open_product`,
  and `slot_window` of `p.ingest`. Pass them there instead of calling the helpers.
- `StorageDriverConfig` can be constructed directly. Before, a construction from
  code outside the tests raised `RuntimeError`, and only the two factories of
  the CLI boundary could build one. `from_options()` is the documented way to
  build one for `driver=`. The validation of the fields stays.

### Deprecated

- Firecube deprecates the creation of Tensogram archives. `firecube archive
  create --archive-format tensogram` still works and prints a warning. v0.2.0
  ends the creation of `.tgm` archives. The restore of existing `.tgm` files
  stays, and so does Tensogram as an ingest output format. Write ZIP archives
  instead.
- Firecube deprecates the modules `firecube.ingestor.api` and
  `firecube.core.api`. Import from `firecube.plugin_sdk` instead.
  - Every name stays importable until v0.2.0. That release will drop both modules.
  - Each module emits one `DeprecationWarning` per process. It fires on the
    first attribute access of any name of the module. The warning names
    `firecube.plugin_sdk` and v0.2.0.
  - If that name is not in `firecube.plugin_sdk`, the warning says so. Keep the old
    import for that name and open an issue.
  - A type checker flags a call to a deprecated function. It does not flag a
    class or a constant.
- Firecube deprecates a plugin read of `self.engine_config.<field>` for the eight
  fields that moved to `ExecutionParams`: `write_mode`, `dry_run`,
  `slot_start`, `slot_end`, `slot_size`, `slot_group`,
  `static_owner_slot_start` and `suppress_static_emission_for_non_owner`.
  - During a run, the read still returns the value of the run. It emits a
    `DeprecationWarning` that names `ctx.execution.<field>`.
  - Firecube will remove the forward in v0.2.0. Read `ctx.execution.<field>`
    instead.
  - `EngineConfig(<field>=...)` raises `ConfigurationError`. The message names
    `ExecutionParams(<field>=...)`. Pass the value in `ExecutionParams`.
  - A read on an `EngineConfig` built outside a run raises `ConfigurationError`.

### Removed

- `firecube.Product` has no `session` and no `manager`. The keyword
  `product_class` of the core `open_product` is gone. Read the control plane
  through `p.records`. Change state through the families, such as `p.chunks`.
- The top-level `firecube` no longer exports six names that a build of the
  development branch exported. This changes only code built from that branch.
  - `ZarrMultiresBuilder` and `MultiresConfig`: call `p.zarr.multires()`. It
    takes the settings as keywords.
  - `ReleaseVerification`: no public call returns it, so it has no successor.
    `p.release.verify()` returns a `ReleaseCheck`.
  - `PreallocateHost`: no public call takes or returns it, so it has no
    successor.
  - `StoredLayout` and `LayoutDifference`: import them from
    `firecube.plugin_sdk`.
- Firecube removes the `--output-format` option of `firecube ingest`. The plugin
  declares its output format. Run `firecube plugins describe <name>` to see it.
- Firecube removes `--option dry_run=true`. The old option wrote data. Use
  `firecube ingest --dry-run`.
- Firecube removes the `--quiet` option of `firecube chunks`. Remove it from your
  scripts.
- Firecube removes the short options `-n`, `-p` and `-s`, and does not reuse
  them. Use `--target`, or `--product-name` where the command records a label.
- Firecube removes the result fields `ZarrMetadataRevisionResult.release`,
  `ZarrMetadataRevisionResult.after_snapshot` and `UpgradeResult.after_snapshot`.
  A Zarr metadata revision creates no release and takes no snapshot after its
  write. Stop reading these fields.
- Firecube removes the options `--archive`, `--archive-full` and `--inventory`
  of `release create`. See the entry for `release create` under Added.
- A release record is schema `v2`. It has no `previous`, `runs_since_previous`,
  `producer`, `producer_status` or `retention` key. Firecube refuses a `v1`
  release record and reads no earlier one. Create a release again with
  `release create`.
- Firecube removes the module `firecube.operations` and has no module
  `firecube.sdk`. No release shipped either name, so only code built from the
  development branch is affected. Import the plugin names from
  `firecube.plugin_sdk`, which has no alias for the old name. Call the method of
  the product instead of the function of `firecube.operations`. The common
  cases are:
  - `adopt_product` is `p.adopt()`, and `create_archive` is `p.archive.create()`.
  - `restore_archive` is `firecube.restore_archive(archive, target, ...)`.
  - `create_release_for_product` is `p.release.create()`, and the other
    release functions are `p.release.verify()`, `.diff()`, `.export()` and
    `.open_store()`.
  - `take_snapshot_for_product` is `p.snapshot.take()`, and
    `restore_snapshot_for_product` is `p.snapshot.restore()`.
  - `preallocate_product` is `p.zarr.preallocate()`, and `plan_slots` is
    `p.zarr.slots()`.
  - `upgrade_product` is `p.zarr.upgrade()`, and `rechunk_product` is
    `p.zarr.rechunk()`.
  - `apply_zarr_metadata_revision` is `p.zarr.metadata.apply()`, and
    `consolidate_zarr_metadata` is `p.zarr.metadata.consolidate()`.
  - `rebuild_index_record` is `p.zarr.index.rebuild()`, and `ZarrMultiresBuilder`
    is `p.zarr.multires()`.
  - `create_ingestor` has no public successor. The methods build the plugin
    instance themselves.
- The CLI no longer exports `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
  `AWS_DEFAULT_REGION`, `AWS_ENDPOINT_URL` and `AWS_S3_ADDRESSING_STYLE` from the
  storage settings of a command. In a plugin, read the corresponding `FIRECUBE_*`
  variables or `ctx.storage.output.driver` instead. A variable
  that you set yourself in the environment stays.

### Fixed

- A GenericZarr first write to an existing root group now keeps the stored
  attributes that the dataset does not set. Before, the write replaced the
  stored attributes with those of the dataset.
  - For a key in both, the value of the plugin wins. A value that
    `firecube zarr metadata set` wrote is therefore replaced on a first write.
  - A stored key that the plugin does not set stays.
  - If the write raises an exception, the stored keys that the plugin does not
    set stay. A key that the plugin sets can already hold its value. The write
    does not roll it back. A retry ends with the retry's value for every key it
    sets.
  - An append is unchanged. It restores the stored attributes as a whole and
    adds no key of the dataset.
  - A first write to a group other than the root is unchanged.
- Every command that starts observability now shuts it down when its Click
  context closes. Before, a later command in the same process kept the log
  stream of the first command. This affects a caller that runs several commands
  in one process, such as a test runner.
- A second `configure_tracing` after `shutdown_tracing` in one process now
  installs a live tracer provider. Before, it kept the shut-down provider and
  logged an already-shutdown warning.
  - A tracer that your code requested before `shutdown_tracing` stays bound to
    the shut-down provider. It exports no later span. Call
    `opentelemetry.trace.get_tracer` again after the reconfigure.
- Firecube no longer takes over or shuts down a tracer provider that it did
  not create. Before, Firecube added its processors to the provider that your
  application had installed, and `shutdown_tracing` shut that provider down.
  - If your application installed an OpenTelemetry `TracerProvider`, Firecube
    leaves it as it is. Your provider exports the Firecube spans.
  - `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_DEBUG` add no Firecube exporter to
    your provider. Configure the exporter on your provider.
  - A provider that Firecube created stays its own. If `configure_tracing` runs
    again while that provider is live, Firecube reuses it and adds no second
    processor. It does not treat the provider as one that your application
    installed.
- `firecube zarr metadata apply` ignores the root attribute
  `firecube_last_modifier` when it compares a document with the result of a
  run. It now agrees with `list`. Take a snapshot while an earlier run of the
  same metadata revision is in effect, then run `snapshot restore`. Both
  commands now report the metadata revision applied.
- `firecube snapshot restore` refuses while a claim is held on the product or a
  run is unfinished or damaged. This holds when the documents are already in
  place, and for a rerun of an interrupted restore. The message names the claim
  and the run, and prints `firecube chunks claims clear` and
  `firecube chunks runs abandon`. A dry run refuses alike and exits 1. Before,
  the command printed that nothing is written.
- `firecube zarr metadata list` and `apply` refuse a journaled run whose run
  record is damaged, and name the run. A journal whose run was never recorded,
  with no `run.json` and no segments, is still read as a journaled run.
- `firecube zarr metadata apply` compares every Zarr metadata document as
  canonical JSON when it resumes an interrupted run. Key order and whitespace
  do not count. Before, only the root document ignored them, and a
  document below the root had to match byte for byte.
- A Zarr metadata revision whose `AttributePatch` sets a value that JSON cannot
  carry is refused at plan time. Examples are NaN, Infinity, a NumPy scalar and
  a NumPy array. A subclass of `float` or `str` from NumPy counts too. The
  command exits 1 and names the key. It writes no Zarr document and no plan
  journal. The snapshot and the record of the failed run can remain.
- The JSON log formatter writes `asctime` in UTC. Before, it wrote the local
  time of the process followed by the letter `Z`.
- A command no longer exits 70 for a run record that it cannot read. It exits 1
  and names the run. See the entry on damaged runs under Added.
- Firecube refuses to continue when it cannot list the runs of a product.
  Before, a failed listing of `.firecube/runs/` read as no runs, and a writer
  went ahead.
- `firecube release verify` and a rerun of a pinned release report
  `lifecycle: changed` in two cases only. The first is a lifecycle that cannot
  be read. The second is a rule that now expires noncurrent versions of the
  product. Before, any other change of the lifecycle gave `changed`, and the
  rerun refused.
- The stale-run sweep skips a maintenance run whose exclusive maintenance claim
  is fresh, so `firecube chunks runs abandon --all-stale` no longer abandons a
  live run. `firecube chunks runs list` can still mark that run stale.
- A completion or failure record raises `RunAlreadyTerminalError` and writes
  nothing, if another writer recorded the run as terminal. Before, the record
  could replace the `run.json` of a run that another process had abandoned. The
  writer that ended a run can still continue it.
- `firecube release create` exits 1 and says that another process abandoned the
  run, if that happens before the completion record. If the work itself failed,
  the command keeps the original exit code and prints a warning.
- `firecube release create --retain-versions` runs the checks of the lifecycle
  and the versioning under the claim. The checks run before the command records
  the start of the run and takes the snapshot. A refusal leaves no run and no
  snapshot.
- `firecube release create` records its run as started before it takes the
  snapshot and the inventory. After a kill in those steps, run
  `firecube chunks runs abandon` to free the claim, then create the release
  again. The inventory leaves out the records of the run that takes it.
- A claim heartbeat no longer truncates the claim file. A concurrent claim
  listing could fail with `ControlPlaneCorruptionError`.
- A late heartbeat no longer recreates a claim that was cleared or released.
- A claim record that is `null`, a list, an empty object or has a non-numeric
  heartbeat now raises `ControlPlaneCorruptionError`.
- The `fsspec` storage driver listed a local file whose name holds `#`, `?`, a
  tab or a newline under a wrong key, or raised `ValueError`. The listing now
  returns the literal name. Commands that list a local product, such as zip
  archive creation and metadata snapshots, no longer fail on such a name.
- `firecube archive restore` of a backup chain now applies the deleted keys of
  each incremental backup before its objects. The restore also deletes the empty
  directories that those deletions leave. A Zarr array whose rank changed
  between two releases restores.
- `firecube chunks compact status` exits 1 and names the file when the
  checkpoint hint is damaged. It does the same when the manifest that the hint
  names is missing or damaged. Run `firecube chunks compact rebuild` to write
  the checkpoint again. The hidden alias `firecube chunks snapshots status` does
  the same.
- A deletion that spans several products left the claims of the earlier
  products in place when the claim of a later product conflicted. It now
  releases every claim it acquired before it refuses.
- The heartbeat of a deletion claim could write the claim file again after the
  cleanup deleted it. The cleanup now releases the claim and stops the
  heartbeat.
- A claim listing no longer fails with `ControlPlaneCorruptionError` on the
  in-flight temporary of a local atomic write. If a killed older version left a
  `.firecube-atomic-*.tmp` file in `.firecube/claims/`, delete that file by hand.
- `firecube parquet validate` now exits 1 when a file is invalid or no file is
  found. It exits 4 when the target does not exist. It exited 0 in both cases.
- `firecube zarr consolidate-time-coord` now exits 1 when no group has a time
  coordinate. It exited 0 and printed no error.
- The refusal of half of a set of S3 credentials now names the variables
  `FIRECUBE_ACCESS_KEY` and `FIRECUBE_SECRET_KEY` and the config keys
  `access_key` and `secret_key`. Set both of the pair.
- `firecube archive restore` of a backup chain copies no attempt marker and no
  key under `.firecube/active/`. Before, it could copy the markers and the store
  mark of the archived product. The restored store holds no marker of the
  archive.
- `firecube adopt` adopts a store whose only runs are failed or abandoned
  `adopt` runs. Before, the command reported that the store has a control plane
  and adopted nothing. A run that is not a failed or abandoned `adopt` run still
  makes the store a product.
- `firecube chunks runs abandon --all-stale` lists a stale claim as left when its
  owner id names both a finished run and a started run. Before, the sweep left
  such a claim out of its report.
- `firecube chunks runs abandon --all-stale` skips a run whose record turns
  damaged during its abandon. It lists the run as skipped and keeps the bytes of
  the record. Before, the abandon could replace them.
- The run summary field `storage_client_errors` and the metric
  `firecube_storage_client_errors_total` no longer count a storage call that
  answers not found. Before, each such answer counted as an error.
- On the `obstore` driver, a probe for a directory now asks for the immediate
  children only. Before, it listed every key below the directory. This affects
  `isdir` and so `exists` of a directory on a remote store.
  - A staged ingest on S3 now lists a fixed set of names under `.firecube/`,
    whatever the number of claim records. Before, the listing grew with the
    number of claim records.
  - The probe still pages through a directory with more than 1,000 immediate
    children. It reads no key below them.
- On the `fsspec` driver with S3, `ls` of a directory that does not exist no
  longer lists the parent directory. Before, s3fs fell back to the parent.
  - A resume or a plain rerun on a product with many runs listed the parent
    directory page by page. Now an `ls` of a missing directory does not depend on
    the number of sibling names.
  - An ingest with a slot range now looks up `product.json` directly. Before, a
    cached listing answered the lookup.
- A conditional write that Ceph answers with HTTP 409 now counts as a refused
  write, as HTTP 412 does. This holds for `fsspec` and `obstore`. Before, a claim
  takeover that lost a race raised an I/O error. It now raises
  `ClaimConflictError`.
- A `force_reingest` of one group no longer replaces the spans of another group
  that covers the same slots.
- A run that another process abandoned stays abandoned. If its owner completes
  it afterwards, the completion is void. `run.json` records `abandoned`. The
  command exits 1 and names the abandon and the command to run again. Before,
  the completion could undo the abandon, and the spans of the run showed again.
- The order of the history follows the ledger number, not `completed_at`. A span
  of a run that completed with a fast clock no longer reappears after a delete.
- A `force_reingest` whose commit is refused no longer records its run as
  `complete`. The run is `failed`. Before, the run was `complete` for a short
  time before it became `failed`.
- A delete changes no span when its payload removal fails. Before, the delete
  could record the change for its target and for collateral spans.
- A delete keeps the slots of a collateral span that lie outside the removed
  chunks. A collateral span is a span that shares a chunk with the deleted span.
  The delete replaces it whole only when all its slots lie in removed chunks.
  Before, the delete always replaced it whole.
- An obstore storage error from a read of a run record now exits 4. The errors
  are denied, unauthenticated, not found and generic. Before, they exited 70.
- A run whose first failed batch holds a configuration error now exits 2. A
  reserved root attribute in a GenericZarr ingest is one example.
- `archive restore` exits 0 when only the maintenance record of a complete
  restore fails to write. The command prints `Warning: run <run-id> is complete,
  but its maintenance record is not written: <error>`. The run stays `complete`
  and Firecube frees its claims. Before, the same failure made the command exit with
  a non-zero code, although the restore was complete. Any error of that write
  becomes the warning, a storage client error of the obstore driver included.
  An interrupt still stops the command (decision of 2026-11-23).
- A restart can replace the attempt of a run that another process still holds.
  Once Firecube detects the replacement, that process records nothing more for
  the run. Firecube detects it when it refuses the completion of that process.
  - The process records the run again only if it starts the run again.
  - A failure record or a span event of the old process no longer reaches the
    new attempt after that refusal. Before, the failure record numbered a
    failed entry for the new attempt.
  - Before the detection, the old process can still write an event segment of
    its own attempt.
  - The new attempt completes the run as usual.
- A restart of a run that the upgrade carried over now abandons the legacy
  attempt of that run first, as any restart does. After the run completes, the
  stale sweep removes the legacy marker and leaves the run `complete`.
  - Two such runs that restart at the same time each abandon their own legacy
    attempt.
- The refusal after an interrupted upgrade now names the cause. It says that the
  upgrade stopped after its fence. It names the run of an older release that
  ended after that. It says that `schema.json` still names the old layout.
  - The message no longer tells you to run the command again. Do not run it
    again.
  - It names the recovery "An upgrade interrupted while an older writer ran" on
    the page `docs/operations/chunk-manager/recover.md`. Follow that recovery
    with every writer stopped.
  - The error class does not change.
- `firecube chunks runs abandon --all-stale` no longer lists a run as abandoned
  when a newer attempt of that run is already running. The sweep checks this when
  it lists the markers. It lists the run under "Skipped fresh". Before, it listed
  the run under the abandoned runs. A restart that starts after that listing
  can still appear as abandoned.
- A writer that joins a run that the control-plane upgrade carried over is no
  longer refused. Before, the refusal read the absent attempt of such a run as
  different from the attempt of the upgrade.
- The checkpoint no longer answers wrongly when two spans share one key. Once a
  checkpoint covers the collision, a question about overlapping spans or slot
  coverage returns the answer of a full replay of the ledger. A checkpoint that
  an earlier build of this release wrote is rebuilt from the ledger at the next
  checkpoint write. Until that write, `spans_overlapping` can still return no
  span for such a collision. The replay that filters by footprint also misses
  it. Stores of v0.1.8 hold no checkpoint, so they need no action.
- A staged DirectZarr run that writes a chunk or shard only in part now
  completes. Before, the promotion refused it with `written only in part`. The
  run reads the stored cells of the target for the cells that it did not write.
  It promotes the merged unit with a conditional write. A resume over a
  chunk that a direct run wrote in part keeps the stored slots.
  - If the target object changed after the run read it, the promotion is
    refused and the target keeps the changed object. Run again.
  - A conflict on a later merged unit leaves the earlier merged units
    published. The run is recorded as failed.
  - The merge needs a target driver with conditional writes, and a unit of at
    most 1 GiB decoded. Otherwise the refusal stays. Use `--write-mode direct`.
  - A merged shard with absent inner chunks is larger than the shard of the
    target. Every decoded cell is the same.
  - On a local target, the conditional write leaves `.firecube-claims.lock` in
    the directory of each merged unit. The inventory, snapshot, release and
    archive commands skip the file.
- `p.zarr.preallocate()` and a direct `p.ingest` on S3 write the arrays to the
  endpoint of `driver=`, with the keys of `driver=`. Before, a store that these
  calls opened for the array writes did not carry the settings of the product.
  The `fsspec` driver then took the endpoint of the environment or of a cached
  client. The calls now write to no other endpoint.
- On the `obstore` driver, an S3 endpoint with the scheme `http` no longer
  panics with `Expected config prefix to start with aws_`. Before, a read of a
  dataset, or the pickle of a store, raised it.
  `list_products` still finds nothing on S3 with `obstore`. So
  `firecube chunks --all-products` finds no product there.

## [0.1.8] - 2026-11-02

### Added

- `DirectZarrIngestor` region writes (`IndexedWrite.region`,
  `WriteIntent.region`) accept arrays of any rank of 3 or more. `y_slice`
  selects the first axis after time and later axes are written in full, so a
  forecast or ensemble cube such as `(time, realization, forecast_period,
  level, y, x)` can be written one member at a time instead of one whole slot.
  `channel_index` stays a rank-4 selection and is refused on higher ranks.
- `IndexedWrite.slot` and `WriteIntent.slot` accept a zero-argument callable
  payload, resolved once at dispatch like region and static payloads, so a
  whole-slot payload is read only when it is written.
- `ZarrArraySpec(engine_owned=True)` and `ItemInfo(values={...})` declare
  rank-1 per-slot arrays in `DirectZarrIngestor` plugins. `firecube zarr
  preallocate` inspects every source item, on any time axis, and requires
  `--input-data`. It writes the array whole and marks it materialized. Ingest
  workers only verify the array and raise `SchemaDriftError` on a mismatch.
- `firecube zarr preallocate` refuses per-slot values that the array cannot
  hold. It refuses them before it creates the array.
  - For an integer array, it refuses NaN, infinity, a fraction and an
    out-of-range number.
  - For a bool array, it refuses any value other than `bool` or
    `numpy.bool_`.
  - For a float array, it refuses a finite number too large for the dtype.

  It does not refuse other roundings, such as a large integer into `float32`.
- Ingest into a target where the engine-owned array is not materialized is
  refused with the preallocate command. Ingest into a slot that preallocate
  did not see is refused in the same way.
- Preallocate and ingest never take over an existing array that lacks the
  engine-owned marker, whatever the array holds. Both refuse it. Delete the
  array and run preallocate again.
- If preallocate fails and handles the failure itself, run it again to finish
  the work. If a run was killed outright, take these steps:
  1. Clear its claim with `firecube chunks claims clear`.
  2. Abandon its run with `firecube chunks runs abandon`.
  3. Run `firecube zarr preallocate` again.
- Ingest reads the engine-owned markers from the array's own metadata, so
  stale consolidated metadata does not hide them. Append resume reads the
  stored array metadata when it classifies slots, writes and fills.
- `--archive-format [tensogram|zip]` option on `firecube archive create`.
  `--archive-format zip` packs a Zarr product into a single local
  `.zip` file that opens as a Zarr zip store. The default stays `tensogram`.
  Zip archives contain the whole product, so `--group`, `--start-date`,
  `--end-date`, and `--variables` are rejected.
- `firecube archive info`, `list`, `validate`, and `restore` accept local
  `.zip` archives.
- `firecube archive restore` writes a zip archive through the configured
  storage driver. Before it deletes the target or restores any entry, it
  refuses an archive that holds an entry outside the target. Such an entry has an absolute name,
  a backslash, or an empty, `.` or `..` segment. The error reads `Unsafe entry
  '<name>' in archive <path>`.
  - The restore also refuses a corrupt entry, an archive without a root
    `zarr.json`, and a `zarr.json` entry that is not valid Zarr v3 metadata.
  - With `--overwrite`, the restore deletes the old store but keeps
    `.firecube/claims/`, `.firecube/schema.json` and the records of its own
    run.
  - If the target, or a kept path inside it, is a symlink, the restore refuses
    the overwrite and deletes nothing.
- `firecube archive create` records each run in the source product's control
  plane. The record holds the start time, group, date window, variables and
  size of the archive.
  - If the source has a `.firecube/schema.json` file, the command takes the
    maintenance claim of the product. Use credentials with write access to the
    source.
  - The command refuses anonymous storage (`--storage-anonymous`) and exits
    with code 2. Use credentials that can write to the source.
  - If the command cannot write the record, it exits with code 1. The archive
    file stays in place. The message names the archive path and the record
    error. The run of the failed create can stay `started`. Abandon it with
    `firecube chunks runs abandon` before you retry with `--overwrite
    --yes-i-really-mean-it`.
  - If the source has no `.firecube/schema.json` file, the command writes no claim and no
    record, and does not modify the source.
- Host code outside the engine can now bind the index of a plugin the way the
  engine does, through the public method `BaseIngestor.bind_index_at_startup(ctx)`.
  - When a run preallocates a product or plans slots, the engine calls the method itself.
    A call before either operation is not a prerequisite.
  - The method runs the same binding that ingest runs at start-up. Pass it the plugin context of the run.
  - Each call resolves the index again.
  - If the `index_spec` of a `DirectZarrIngestor` plugin returns `None`, the plugin has no binding.
  - Call the method. Do not override it.
- `PipelineResult.failure` holds the `FirecubeError` that failed a batch. It is
  `None` on success and for any other exception. If the error carries a
  structured message, read its `context` and `recovery`. Otherwise read
  `PipelineResult.error`.
- `TimeAxis.grid`, `TimeAxis.explicit` and `TimeAxis.discovered` accept a
  `calendar` for a source that is not on the Gregorian calendar.
  - The accepted names are `360_day`, `noleap` (alias `365_day`), `all_leap`
    (alias `366_day`) and `julian`.
  - An irregular axis on such a calendar also needs `units`.
  - A regular axis on such a calendar needs `slot_count`. It does not accept
    `mode="floor"` or `end_date`.
  - A monthly `360_day` axis is a grid with `cadence_s=2592000`.
- Firecube stores the time coordinate of a calendar axis as CF-encoded numbers
  with `units` and `calendar` attributes. A reader decodes the numbers in that
  calendar. Firecube refuses a value on any other calendar. It does not
  relabel the value.
- `calendar` defaults to `"proleptic_gregorian"`. The names `"standard"` and
  `"gregorian"` are aliases of it. A Gregorian axis stores `datetime64` with
  no `units` or `calendar` attribute, as before.
- `firecube zarr preallocate` writes the whole coordinate of a calendar axis.
  Run `firecube zarr preallocate` before the first ingest into a calendar
  group.
  - An ingest that runs earlier fails, in direct and in staged mode. The
    error names the command.
  - A new preallocate run that changes the epoch, `units` or calendar of a
    stored coordinate fails. No Zarr data or metadata outside `.firecube/`
    changes. Firecube records the failed run.
  - On a regular calendar axis with a non-empty window, the dry run prints
    `first` and `last` as calendar dates, followed by the calendar name in
    parentheses.
  - An irregular calendar axis prints no `first` or `last` date in the dry
    run. An empty window on a regular calendar axis prints `None` for
    `first` and for `last`.
  - A slot window does not limit the grid of a regular calendar coordinate.
    The dry run adds `; window not applied to calendar coordinate` to the
    line.
  - A regular calendar axis accepts an empty slot window.
- `firecube zarr index show --derived` prints the first and last values of a
  calendar axis as calendar dates. It decodes the dates in the same way as
  the `firecube zarr preallocate` dry run.
- `firecube chunks list --time-range` and `firecube chunks delete
  --time-range` exit with a non-zero code if a recorded span bound does not
  parse as a Gregorian date. An example is 30 February on a `360_day`
  calendar. The error names each span, and `delete` deletes nothing. Spans
  with ordinary bounds filter as before.
- `firecube zarr multires` accepts `-g`/`--group`, `--lat-name` and
  `--lon-name`.
  - `--group` names the group that holds the dataset. Without it, or with `/`
    or an empty value, the command uses the root group. The levels go to
    `<group>/multires/<res>deg`.
  - `--lat-name` and `--lon-name` name the coordinates to coarsen. They
    default to `lat` and `lon`.
  - The command refuses a named coordinate that is missing, not 1-D, or not
    on its own dimension. It writes nothing then.
- `--option` on `firecube zarr index verify` and `firecube zarr index
  rebuild` passes plugin options to the plugin that resolves the index. Use it
  for a plugin whose `index_spec` reads its options. `verify` accepts
  `--option` only with `--plugin` and exits with code 2 otherwise.
- A `DirectZarrIngestor` plugin declares `ZarrGroupSpec(group="/")` to write
  its cube at the store root. A `GenericZarrIngestor` plugin returns `["/"]`
  from `get_batch_groups` for the same result. The plugin guides describe
  both. A schema that declares the root group beside a named group stays
  refused.
- `--input-data stac://<host>/<api-root>/collections/<id>` reads the source
  granules of one STAC API collection. `firecube ingest`, `firecube zarr
  preallocate` and `firecube zarr slots` search the API at
  `https://<host>/<api-root>` when they need the items. They read every result
  page and hand the href
  of each asset whose roles contain `data` to the plugin. The default suffix
  list does not apply. `--input-filters` narrows the assets on the basename of
  the href. Requires the new `stac` extra: `uv pip install
  'firecube[stac]'`. Firecube imports the STAC client only when a search runs.
  Static `catalog.json` catalogues are not supported. If every source of a
  run is a `stac://` URI and the search finds no asset, the refusal names
  `--stac-search` and lists no file suffixes. If the run also reads a file
  tree, the refusal keeps the suffix list and names both.
- The command refuses a `stac://` source in two cases of broken paging. In
  the first, a `next` link repeats an earlier request. In the second, five
  empty result pages in a row each carry a `next` link. The error says that
  the results may be incomplete.
- STAC assets with different collection, item id and asset key tuples never
  share an identity. Firecube writes `%` as `%25` and `/` as `%2F` in each
  part. A part with neither character stays as it is.
- `--stac-search <json>` filters the item search of every `stac://` source
  with the keys `datetime`, `bbox`, `intersects` and `ids`. Any other key,
  `collections` included, exits with code 2, and so does `--stac-search`
  without a `stac://` source. The run record keeps the `stac://` sources,
  the filter as given and the resolved item ids.
- A `stac_search` table in the plugin configuration filters the item search
  in `firecube ingest`, `firecube zarr preallocate` and `firecube zarr slots`.
  `--stac-search` replaces the whole table. The same key rules apply to the
  table.
- Each command discovers the source items at most once. Index binding,
  batching and preallocation read that one discovery.
- The run records of `firecube ingest` and `firecube zarr preallocate` keep
  the `stac://` sources, the filter and the item ids under `stac_discovery`.
  This includes the `run_failed` record of `firecube ingest`.
- `--input-data` may be repeated, and its schemes may be mixed in one run.
  `IngestContext.sources` and `PluginContext.sources` hold every source.
  `PluginContext.source` raises `ConfigurationError` when there are several.
- `ctx.materialize` reads the href of a `SourceItem`. It downloads an
  `http://` or `https://` href into the run's workspace with one anonymous
  `GET`. It raises `UnsupportedSourceSchemeError` for a scheme that Firecube
  cannot open. For a `file://` href it returns the file itself.
- A plugin class that declares `SOURCE_ITEMS = True` receives `SourceItem`
  objects instead of href strings in `filter_item`, `inspect_item` and the
  build hooks. A STAC item carries its collection, item id, asset key,
  datetime, bbox, media type and roles.
- `discover()`, `DiscoveryRequest` and `SourceItem` in `firecube.core.api`
  discover the sources of a run from library code.

### Changed

- `--input-data` of `firecube ingest`, `firecube zarr preallocate`
  and `firecube zarr slots` takes `file://`, `s3://` and `stac://` URIs only.
  - A bare or relative path, another scheme or an uppercase scheme exits with
    code 2. The message suggests the `file://` URI for a path.
  - To migrate, write `--input-data file:///abs/path` instead of
    `--input-data /abs/path`.
  - An empty value counts as no `--input-data` in all three commands.
    `firecube zarr preallocate` and `firecube zarr slots` passed it on before.
  - The plugin receives each URI as given. `firecube ingest` no longer turns a
    `file://` value into a local path.
  - If a plugin needs a local path, call `local_path_from_target` from
    `firecube.core.api`.
  - If a run has one `file://` source, `PipelineBatch.data_path` holds its
    local path.
- The refusal for a legacy index record now names the library function that
  rebuilds the index. A Python caller reads that name in the message. The CLI
  prints the command `firecube zarr index rebuild` instead. The
  `firecube zarr slots` warning about a legacy index record follows the same
  rule. The exception type stays the same.
- A refusal that asks you to run `firecube zarr preallocate` now names the
  library function that does the same for a Python caller. The CLI prints the
  command. Four refusals change:
  - An engine-owned array is not materialized.
  - An engine-owned slot holds no value.
  - A managed time coordinate slot holds no value.
  - A target array is shorter than the declared time axis.

  The exception types stay the same.
- Refusals now carry their facts and their recovery steps as data.
  - A refusal printed by the CLI names only the command. The "from Python"
    note is gone.
  - A refusal raised to a Python caller names parameters and library
    functions. It names no flag and no command. Text that you match on
    changes.
  - `FirecubeError.recovery` lists the operations that the message suggests.
    `FirecubeError.message` holds the message. `FirecubeError.context` holds
    its facts.
  - These three hold data only for an error that carries a structured
    message. For an error built from plain text, `message` is `None`, and
    `context` and `recovery` are empty. The text stays in `str(error)`. Keep
    reading `str(error)` as the fallback.
  - The CLI quotes values that hold spaces in the commands that it prints.
    This holds for the `firecube zarr preallocate` and `firecube ingest` hints.
  - A run error that Firecube records, and `PipelineResult.error`, keep the
    Python wording.
  - If `firecube zarr preallocate` cannot record the end of a run or cannot
    release its claim, it also prints the recovery command on stderr. The log
    line names the library function.
- Two config errors now raise `ConfigurationError` subclasses:
  `ConfigFileError` and `RemovedConfigKeyError`. Before, they raised
  `click.UsageError`. If you catch
  `click.UsageError` around library code, catch `ConfigurationError` instead.
  The CLI still prints the same text and exits with code 2.
- `PipelineFailedBatchesError` and `AppendBatchFailed` are now subclasses of
  `FirecubeError`. A handler for `FirecubeError` now catches them. They are
  still subclasses of `RuntimeError`.
- `firecube zarr slots` refuses a plan of more than 1,000,000 ranges. The
  refusal names the range count, and the range count and slot size of each
  group. It also names the smallest `--slot-size` that gives an executable plan
  within the limit. If no such size exists, the refusal says so. To emit the plan anyway,
  add `--yes-i-really-mean-it`. A plan of exactly 1,000,000 ranges is emitted.
  The JSON costs about 390 bytes per range, so 44 million ranges are about
  17 GB.
- `firecube zarr slots` prints one hint on stderr for a plan of more than
  100,000 ranges. The output format (`v1` JSON, table and CSV) is unchanged.
- `firecube zarr slots` now plans one range per slot by default for a plugin
  that declares neither chunks nor shards. This holds only if no
  worker-written array of the target requires larger ranges. Version 0.1.7 planned the whole axis as one
  range. To choose the range size, pass `--slot-size`.
- A DirectZarr plan covers the stored chunk or shard of every worker-written
  array that the target already has. Plans therefore fit stores that an
  earlier release created. An explicit `--slot-size` that would split one is
  refused. The refusal names the multiple that the slot size needs.
- A `DirectZarrIngestor` run can time out at shutdown while it waits for
  in-flight batches. If workspace cleanup is enabled, Firecube now keeps the
  staged workspace and logs an error that names its path. Before, it deleted
  the workspace under the running writes. Remove the workspace once the writes
  have stopped.
- A staged `DirectZarrIngestor` promotion now refuses a target array that has
  grown into a chunk or shard where the workspace array ends. The target stays
  untouched. Promoting that unit would overwrite cells the run never wrote. If promotion refuses, rerun after the other writer has
  finished.
- The target-growth check runs when promotion starts. If another process grows
  the target after the check and before the files are published, promotion is
  not refused. It can then overwrite cells the run never wrote.
- A staged `DirectZarrIngestor` promotion now refuses a changed data chunk
  that no recorded write of the run covers. The target stays untouched, and the
  error names the chunks. An example is a reused `--workspace` that holds stale
  chunks that differ from the target. Rerun with a fresh workspace. The
  refusal does not apply to the seeded chunks of a managed time coordinate.
- A time-indexed array that ingest workers write, and that declares neither
  `chunks=` nor `shards=`, is now created with one slot per chunk. If Zarr's
  own chunks for the whole array already hold one slot each, Firecube keeps
  them without a warning. Otherwise the array gets time chunk 1, Zarr chooses
  the other dimensions for one slot, and the array is unsharded. Firecube then
  logs a warning that names the chosen chunks. Before, the array got one dense
  chunk.
- An array that declares `shards=` and no `chunks=` keeps its shards. The time
  coordinate and engine-owned arrays keep dense chunks, and existing arrays
  keep their layout.
- Slot-window workers now check the chunk or shard layout stored in the
  target. They refuse a window that covers a stored unit only in part. This
  includes stores that an earlier version created with an undeclared array.
  Align each slot window to the stored chunk or shard of every worker-written
  array.
- A slot-window worker now refuses a write to an engine-owned array at a slot
  outside its window. The refusal comes before the worker dispatches the data
  writes of the batch, in direct and staged mode.
- A `DirectZarrIngestor` write intent aimed at an array that `zarr_schema()`
  does not declare now raises `ConfigurationError` before the batch dispatches
  its writes. This holds in direct and staged mode. Setup files under the
  target and `.firecube/` can already exist. Timestamp intents are exempt.
  Before, Firecube wrote such an intent unchecked. Declare the array in
  `zarr_schema()` or stop emitting intents for it.
- `firecube` now requires `zarr>=3.2.1`.
- `firecube` now requires `xarray>=2026.2.0`. Older releases lose values in
  region writes to sharded arrays.
- The dev dependency group now requires pytest 9.0 or later. The test suite
  uses the built-in `subtests` fixture of pytest 9. Update pytest in your
  development environment.
- A staged `DirectZarrIngestor` promotion now publishes a delta instead of the
  workspace tree. It uploads the units the run rewrote and the changed
  auxiliary objects. It neither uploads nor compares the seeded chunks of a
  time coordinate that Firecube manages. The promotion plan marks them
  `engine-managed`.
- A staged `DirectZarrIngestor` promotion never shrinks an array.
- A staged `DirectZarrIngestor` promotion keeps the existing attributes of
  the target when it publishes array metadata.
- A staged `GenericZarrIngestor` promotion is unchanged and still uploads the
  whole workspace tree. A run can rewrite a whole stored unit with only fill
  values. On a local target, the previous data of that unit stays in place.
- A direct-mode `DirectZarrIngestor` run no longer keeps the written and absent unit
  keys of every write in memory. Staged runs record them as before.
- Slot-window (parallel) `DirectZarrIngestor` runs now open each array once
  per writer for region writes, not once per write.
- A slot-window run does not detect growth of an array by another process
  while it runs. An example is `firecube zarr preallocate` run again with a
  larger slot count. Do not change the slot count of a target while a
  slot-window run writes to it.
- On a local target, promotion now replaces each uploaded object whole. The
  replacement is a new file. Its owner is the user that ran the promotion, and
  a symbolic-link destination becomes a regular file.
- A run killed during promotion can leave `.firecube-publish-*.tmp` files in
  the target. Delete them.
- Two failures of concurrent staged runs remain. Claim files that runs
  rewrite while they heartbeat are not replaced whole. A peer that lists claims
  at that moment can still fail with a control-plane corruption error. A
  parallel upload in which one object fails can still hang instead of raising.
- `firecube archive create` no longer prints the codec on the size line of
  its summary. The line now reads `Size: <n> MB`.
- `firecube chunks delete-span` now exits 1 when it reports errors. Before, it
  printed them and exited 0. Check scripts that read its exit code.
- `firecube chunks delete-span` now refuses a CF-encoded time array whose
  dtype cannot represent NaT, unless the array declares a `_FillValue`. This
  covers every integer dtype other than `int64`. Declare a `_FillValue` on
  the array before you run the command.
- The dimension check of an existing cube now lists only the top level of each
  group. It runs before every batch of an ingest into an existing cube. Before,
  it listed every object under the group. Its cost no longer grows with the
  number of chunk objects in the store. On a store of 173,283 objects, the
  check fell from about 1.8 s per batch to under 0.01 s. No action is
  required.
- A claim-conflict error now names the owner of the claim. It prints the
  `firecube chunks claims clear` command for the claim. If one recorded run
  owns the claim, it also prints the run, its status and the
  `firecube chunks runs abandon` command for that run. If no recorded run or
  several runs own the claim, the error says so (#86).
- Every `firecube chunks runs abandon` command that Firecube prints now runs
  as printed. The command carries `--product-name` with the product URI and
  `--run-id` with the run. Replace the `<reason>` placeholder. In a script,
  add `--yes-i-really-mean-it` (#86).
- The refusals of `firecube archive create`, `archive restore` and the
  chunk deletion commands now print the `firecube chunks claims clear` command for
  each blocking claim. Before, they named `firecube chunks runs abandon`
  without arguments. If one recorded run owns the claim, they also print the
  status of that run and the abandon command for that run (#86).
- The claim that `firecube zarr preallocate` takes while it sets up the schema
  now carries the id of the preallocate run. Its conflict error names that run.
  If the run cannot record its terminal state, the log names the library
  function that abandons the run, and stderr shows the command. If the run
  cannot release the claim, the log names the library function that clears the
  claim, and stderr shows the command (#86).
- Ingest no longer builds the conflict detail when it retries a claim that
  another writer holds. The intermediate retries of the schema setup skip the
  detail. Its final attempt still builds it, even if the setup then converges
  (#86).
- The reason of `IndexedWriteCompilationError` now names the type and the
  message of the underlying error when a coordinate does not resolve. Update
  any code that matches the old reason text.
- Every option that takes a URI follows one rule. If a script passes a value
  that the rule refuses, change the value.
  - The scheme must be lowercase `file://` or `s3://`.
  - A `file://` URI names no host, not even `localhost`. It names a path below
    the root.
  - An `s3://` URI names a bucket.
  - The command refuses a URI with `?`, `#` or a control character.
  - The command reads a `file://` path as written. It does not decode `%20`.
  - Before, the rule differed between commands. `archive create` read
    `FILE:///tmp/a.tgm` as a path under the working directory. The `chunks`
    commands accepted `gs://` and `file://localhost/`.
- A refused URI names its option. For example, the message reads `Invalid value
  for '--target': URI scheme required (file:// or s3://).` The sentence `Bare
  names are no longer supported` is gone.
- `firecube zarr index show`, `verify` and `rebuild` refuse a `--target`
  without a URI scheme. The other commands that take `--target` already did so.
- `firecube ingest` words its storage-type refusal like the other commands. The
  message now reads `--storage-type '<type>' is incompatible with URI scheme
  '<scheme>'`.
- The package description in the metadata of the distribution now reads "A
  plugin-driven batch ingestion engine for building and maintaining
  operational analysis-ready data cubes." You do not need to act.

### Removed

- Firecube removes the module paths `firecube.core.formats.discovery` and
  `firecube.core.formats.input_filters`. `discover_input_files`
  and `KNOWN_EXTENSIONS` are no longer importable from `firecube.core.formats`.
  Import `discover_input_files` from `firecube.core.api`. Import
  `KNOWN_EXTENSIONS` from `firecube.core.discovery`.

### Fixed

- A `GenericZarrIngestor` data variable whose raw integer values carry CF
  packing attributes (`scale_factor`, `add_offset`, `_FillValue`,
  `missing_value`, `_Unsigned`) now appends. Force-reingest and resume
  overwrite it too. Firecube writes the raw values unchanged and keeps the
  stored packing. Before, every batch after the first failed with xarray's
  "Key 'add_offset' already exists in attrs".
  - A batch whose packing or dtype differs from the stored array raises
    `SchemaDriftError` before any write.
  - A packing that float64 arithmetic cannot reproduce exactly raises
    `ConfigurationError` on append. Declare such a variable with another packing
    or as decoded values. The refused packings are:
    - an integer wider than 32 bits, and a packed float
    - a `scale_factor` or `add_offset` so large that the arithmetic overflows
    - an `add_offset` too large for the `scale_factor`
    - a `_FillValue` that differs from `missing_value`, and a `missing_value`
      with several values (#114).
- `ctx.materialize` of a `file://` href returned a path below the working
  directory that did not exist. It now returns the file.
- `firecube archive create`, `archive restore`, `archive info`, `archive
  validate` and `archive list` refuse an `--archive` value without a URI
  scheme. They exit with code 2 and name the `file://` form to use. Before,
  `create` and `restore` accepted any bare path. Before, `info`, `validate` and
  `list` accepted a bare path to a `.zip` archive (#17).
- A `file://` URI whose path holds a space, a `%`, a quote or a non-ASCII
  character now names that path. Before, these commands encoded the path and
  used another location, such as a directory named `sp%20ace`:
  - `archive info`, `archive validate` and `archive list`
  - `catalog intake`, `parquet validate` and `parquet consolidate`
  - `advise batch-size`, `advise compliance` and `zarr validate`
- `firecube parquet consolidate` accepts a product path or an output path that
  contains a quote. The command escapes the quote in its SQL statement.
- A URI with a host, a query or a fragment no longer stops `archive create`,
  `archive info` or `zarr index show` with a traceback. These commands exit with
  code 2 and a message.
- An `--archive` value that starts with `~user` for an unknown user no longer
  stops the archive commands with a `RuntimeError`. They exit with code 2 and a
  message.
- Refusals no longer print a recovery command that fails to run. Each command
  now carries the options that it needs and names only options that the
  command has.
  - The refusal for a legacy index record names a working
    `firecube zarr index rebuild` command. The `firecube zarr slots` warning
    for a legacy index record does the same.
  - The refusal of `firecube ingest` for a store shorter than the plugin
    expects names a working `firecube zarr preallocate` command.
  - The advice for an unsorted existing coordinate names a working
    `firecube zarr validate` command.
  - The force advice of `firecube chunks delete-span` names the options that
    the command has.
  - The slot group refusal of `firecube zarr preallocate` no longer names
    `--slot-group`. That command has no such option.
  - The advice of `firecube zarr index verify` names the `firecube zarr index
    rebuild` command with the target, plugin and product name.
  - The advice for a blocked range in `firecube zarr slots` names a working
    `firecube chunks delete-span` command.
- `firecube zarr index rebuild` now prints an error line and exits with code 1
  for an index whose root attrs and record disagree. Before, it printed a
  traceback.
- `firecube zarr index verify` and `firecube zarr slots` now print a recovery
  that works. Before, they told you to run `firecube zarr index rebuild`, and
  that command refuses these states. Each state now has its own text.
  - If the root attrs hold the resolved-index hash and
    `.firecube/index/current.json` is absent, `verify` exits with code 1.
    Restore the file. Or remove the root attrs
    `firecube_resolved_index_identity_hash` and `firecube_resolved_index`,
    then run `firecube zarr index rebuild` with the plugin that wrote the data.
  - If the root attr `firecube_resolved_index_identity_hash` differs from the
    record, `verify` exits with code 1. Remove that attr, then run
    `firecube zarr index rebuild`. The command writes the attr again from the
    record.
  - If the plugin resolves an index that differs from the record,
    `firecube zarr slots` warns. Use the plugin that wrote the product, or a
    new target.
- `firecube zarr consolidate-time-coord` now reports a backfilled
  `ConsolidatedTimeCoord` event only after Firecube records the event. Before,
  it reported the backfill before the record. A failed record could then leave
  a report of work that did not happen.
- `firecube zarr consolidate-time-coord` now refuses to rewrite and reseal a
  coordinate that carries a `firecube_coord_managed` stamp. It refuses even when
  consolidated metadata, at the root or in any group below it, predates the
  stamp. The command now reads the live metadata of the root and of every group
  below it. Before, it could read consolidated metadata that predated the stamp
  and rewrite the coordinate.
- `firecube archive restore` of a Tensogram archive no longer creates
  consolidated metadata. `firecube zarr multires` no longer creates it either.
  Before, both commands wrote it at the root of a store that had none.
  - If the store already has consolidated metadata, both commands rewrite it
    after the last write. The rewritten metadata lists every group and array
    that they wrote.
  - If you open a restored store with the xarray defaults, the open works.
    xarray warns that it fell back to the slower read without consolidated
    metadata. To silence the warning, pass `consolidated=False`.
- These operations now read the own metadata of each array and each group. A
  consolidated snapshot that is older than the store no longer decides what
  they do. Append resume and `firecube archive create` have exceptions, which
  the items below name:
  - Append resume. It reads the live array metadata when it determines the
    initial write cursor. An append into a store whose snapshot predates growth
    no longer resumes at the old length and overwrites slots. Classification of
    the slots can still use the own snapshot of a group.
  - Staged resume. It no longer limits seeding to the length that a snapshot at
    the root records. The own snapshot of a group no longer makes it skip
    seeding. Before, a staged resume that skipped seeding could publish fill
    values over target cells next to the new data.
  - The state update of a span deletion.
  - `firecube zarr validate` and `firecube zarr compare`.
  - `firecube archive validate` on a zip archive. It now reports a child
    document that does not parse.
  - `firecube archive create`. A group whose arrays carry no dimension names
    is still read through the own snapshot of that group, if it has one.
  - The order of a new Tensogram archive. `firecube archive create` now writes
    the groups in name order. In each group it writes the data variables in
    name order, then the coordinates in name order. `firecube archive info` and
    `firecube archive list` show the same order on every run. Archives made
    before keep their order.
  - `firecube advise compliance` and `firecube catalog intake`.

  `firecube archive info` and `firecube archive list` of a zip archive show
  the live metadata. Before, each of these operations could act on the
  snapshot.
- `firecube archive restore --overwrite` of a `.tgm` archive now checks the
  archive before it deletes anything. It reads the archive version and runs the
  quick structural check of every message. If the archive fails a check, the
  command exits with an error. It deletes and replaces no existing data. It
  can already have written the control-plane records of the restore: its claim,
  its run under `.firecube/runs/archive-restore-*/`, and
  `.firecube/schema.json` if that file was absent. Before, it deleted the
  target first and then failed on a bad archive.
  - On a local target, the overwrite keeps `.firecube/claims/`,
    `.firecube/schema.json` and the records of its own run. It deletes the rest
    of the old target. The restore releases its claim when it ends.
  - If the command cannot record a failure or release the claim, it prints a
    `Warning:` line. Before, such an error replaced the restore error. The
    warning does not replace it now. A failure to record the start of the run
    still surfaces as the error itself.
  - If a symlink is the target, or lies on a kept path under `.firecube/`, the
    command refuses the overwrite and deletes nothing.
  - On a local target, a restore that stops during the replacement leaves its
    run in the `started` state. Check the status with `firecube chunks runs
    list`. Abandon the run with `firecube chunks runs abandon` only if it is
    still `started`. Then run the restore again with `--overwrite
    --yes-i-really-mean-it`.
  - The command treats a remote target as before. A remote `.tgm` root restore
    replaces the whole store.
- `firecube chunks runs abandon` now releases the write claims that the run
  alone owns. Before, the claims stayed and a resume after a killed writer
  failed with a claim conflict (#86). The command prints `Released claim
  <domain>` for each claim it deletes. It prints `Left claim <domain>` for a
  claim it keeps, because the owner matches more than one run or the claim
  changed. Clear such a claim with `firecube chunks claims clear`. Abandoning
  a run that is still alive also removes its slot guards. Its heartbeat writes
  the claim again at its next beat. The beat interval defaults to 30 s. The
  claim can therefore return within seconds of the abandon. Stop the run
  before you abandon it.
- If `firecube chunks runs abandon` cannot list the claims, it now exits 1 and
  prints the error. Before, it reported success and left the claims in place.
  Firecube has already recorded the run as abandoned. Run the same command
  again to release the claims (#86).
- `firecube chunks runs abandon` on a run that is already terminal now
  releases the claims that the run still owns. Before, it released nothing.
  The run keeps its status (#86).
- A committed `firecube chunks runs abandon --all-stale --yes-i-really-mean-it`
  now releases the claims of runs that an earlier abandon ended and a crash
  interrupted. It lists the claims once and prints each `Released claim` and
  `Left claim` line, also when it abandons no run. If it cannot list the
  claims, it exits 1 and abandons no run. Run it again (#86).
- The `--all-stale` sweep releases a claim only when the claim is stale. A
  claim is stale 120 s after its last heartbeat. The sweep checks this again
  just before it deletes the claim. It keeps a fresh claim and prints
  `Left claim <domain>`. A process that still renews a claim keeps it. Stop
  that process. Then run `firecube chunks runs abandon` for the run, or
  `firecube chunks claims clear --force` for the claim (#86).
- Without `--yes-i-really-mean-it`, the `--all-stale` sweep is a dry run. It
  deletes nothing and abandons no run. It now also lists the claims. It prints
  `Would release claim <domain>` for each claim that a committed sweep
  releases. It prints `Would leave claim <domain>` for each claim that the
  sweep keeps. It lists only kept claims whose owner includes a terminal run
  or a run in the sweep (#86).
- `firecube zarr slots` no longer holds the whole plan in memory. It writes
  each range as it computes it, so the number of ranges does not change its
  memory use. A plan of 44 million ranges needed more than 100 GB.
  The remaining-coverage intervals and the resolved index stay in memory.
- `DirectZarrIngestor` no longer loses slots silently when writers share a
  chunk or shard along time. The writers are slot-window workers,
  `pipeline_workers` threads in one process, and staged promotion. Firecube
  now refuses windows that would split a stored unit (see Changed).
- A write to a slot outside a 1-D array now raises `IndexError`. Before,
  Firecube ignored the write.
- A window that splits a shard of a group that declares shards and no chunks
  is now refused at the start of the run. The refusal comes before any array
  data or metadata is written to the target, in direct and staged mode.
  `.firecube/` run records can already exist.
- Writers in one process now serialize per stored unit when they address a
  local store in one of these ways:
  - by a file path or a `file://` URI
  - by a symbolic link
  - by a supplied `LocalStore`

  Firecube keys other supplied stores by their URI label. Two spellings of
  one remote store, such as `s3://bucket` and `s3://bucket/`, still take
  separate locks.
- With `pipeline_workers` of 2 or more, two batches of one run could carry
  different payloads for one static array (`WriteIntent.static`). This
  happened in direct and staged mode. Both batches could succeed, and the later one silently
  replaced the earlier. The check, the write and the marker stamp of a static
  array now run under one lock per array in the process. The batch that finds
  the array already written compares its payload. It fails with
  `SchemaDriftError` if the payload differs, as a resume does. Which payload
  stays depends on which batch takes the lock first.
- A `GenericZarrIngestor` refill or overwrite (`force_reingest`) could lose
  values written within one stored chunk. This happened when Dask computed the
  pieces of that chunk as separate tasks, which left some slots with their
  old values. Firecube now aligns the Dask tasks of a region write to the
  stored chunks. The required xarray release aligns them to shards as well, so
  a write whose inner chunks share a shard keeps every value.
- A payload or static write intent aimed at a preallocated or coord-managed
  time coordinate is now verified against the stored values. Identical values
  cause no write. Different values raise `SchemaDriftError`. Before, the
  intent overwrote the stored values.
- Staged runs now refuse to promote a chunk or shard that they do not write
  completely. This covers sparse windows, serial runs, and partially written
  rows or channels. Before, promotion reset the unwritten cells to the fill
  value.
- A staged `DirectZarrIngestor` run can rewrite a whole chunk or shard with
  only the fill value. Promotion now replaces the old data of that unit in the
  target, so it reads back as the fill value. Before, promotion kept the old
  values. This holds only when `zarr_write_empty_chunks` is off, the default.
- `DirectZarrIngestor`'s `zarr_write_empty_chunks` option no longer changes
  the process-wide configuration of Zarr. Concurrent writers with different
  settings no longer receive each other's.
- Concurrent staged runs into one local target no longer fail with Zstd or
  JSON decode errors from reading a half-written file. Each uploaded object
  now replaces the old one whole, so a reader sees the old or the new object.
  S3 and GCS uploads are unchanged. See the "Run Parallel Zarr Writes"
  operations guide.
- `firecube chunks delete` no longer tries to delete span, run, and schema
  records from storage: their keys are not storage objects. On local products
  the attempt failed with "Missing local target base", and on S3 it deleted
  nothing. The command now reports how many matched records have no storage
  objects and points to `firecube chunks delete-span` for span data.
- `firecube chunks delete-span` works on cubes with static data variables
  such as `lat_bnds` and `lon_bnds` (#83). Arrays without the span's time
  dimension are skipped and listed in one warning per span. Before, they
  failed the delete. A span in which no array carries the time dimension is
  refused. An array with unknown dimensions is also refused.
- `GenericZarrIngestor` span records no longer list static data variables.
  They list time-indexed variables only.
- A `delete-span` fill that fails its pre-flight checks now changes nothing.
  The checks find a missing listed array, a range outside an array, and a
  state array that does not fit. Before, the data variables could be
  NaN-filled while the state array still read `present`. A storage failure
  during the write itself is not rolled back.
- `delete-span` fills CF-encoded int64 and float time arrays (`units`
  containing `since`) with NaT. Before, it wrote the Zarr fill value of the
  array, normally `0`. That value decodes as the reference epoch, a valid date.
- Resuming or force-reingesting into a DirectZarr store no longer fails with
  `IndexError` when the plugin writes a 0-d static array. An example is a CF
  `spatial_ref` grid mapping (#84). The replay check now reads static arrays
  of any rank.
- A rank-1 time-indexed array that declares `shards=` but not `chunks=` now
  gets inner chunks that divide its shards, at most 256 slots each. This
  applies to arrays that ingest workers write, to engine-owned arrays
  and to the time coordinate. Existing arrays keep their layout, and
  preallocate still accepts them.
- Before that fix, `firecube zarr preallocate` gave an array of this kind
  `min(256, slots)` slots per chunk. The array was a worker-written array or a
  time coordinate on an exact or irregular axis. This failed with "not
  divisible by the shard's inner chunk size" if that number did not divide the
  shards. An example is 512 slots in shards of 100. Ingest without
  preallocate let Zarr choose, which failed the same way for many shapes.
- An observed time coordinate (`RegularTimeAxis(mode="floor")`) that
  preallocate creates is the exception to that fix. It is unsharded with
  `min(256, slots)` slots per chunk, and its declared shards are not used, as
  before.
- A serial or staged `DirectZarrIngestor` run with `pipeline_workers` above 1
  could overwrite slots that another batch had just written. This happened
  when the time chunk of an array holds more than one slot and the array grew
  during the run. Each region write and each 1-D slot write took its array
  handle before it took its locks. Each now reads the shape of the array while
  it holds its locks. A write to a slot beyond the extent of the array is
  refused with `IndexError` after the locks are taken, and nothing is written.
- In a serial staged run, a write with a negative `ts_index` could overwrite
  target cells the run never wrote, if the array grew afterwards. The
  run recorded the write against the wrong array shape. Firecube now resolves
  a negative `ts_index` once, against the workspace array, before the batch
  records its footprint. A negative `ts_index` into an array that the
  workspace does not hold yet is now refused with `ConfigurationError`. Emit an
  absolute slot instead.
- On S3 with the fsspec storage driver, the dimension check no longer fails
  with `FileNotFoundError`. It failed when another process created an array
  after this process had listed the store. The check now lists each group
  again and reads the `zarr.json` file of each array directly. No action is
  required.
- Firecube now refuses a Gregorian time value outside the `datetime64[ns]`
  range, about 1677-09-21 to 2262-04-11. Before, a value handed to a Gregorian
  axis or written to a Gregorian coordinate wrapped to a wrong date without an
  error. For example, 2500-01-01 became 1915-06-14. The error names the range.
- `firecube archive create --archive-format tensogram` now refuses a store
  with a non-Gregorian time coordinate. The error names the coordinate.
  For a plain Zarr store, the command records nothing. For a Firecube
  product, it attempts to record the run as failed. Before, the command
  dropped the coordinate and wrote an archive without a time axis.
- A second ingest run into a store that holds calendar-valued time objects no
  longer crashes. Before, the run failed and recorded null coverage bounds.
- `firecube zarr consolidate-time-coord` now leaves a preallocated
  calendar time coordinate unchanged.
- `firecube zarr validate` no longer reports the unwritten slots of an encoded
  calendar coordinate as duplicates. It still reports a repeated value on every
  other coordinate.
- A `DirectZarrIngestor` plugin can declare attributes on the root group
  `"/"`. Before, firecube refused every root-group attribute. Now the
  root-specific refusal covers only the four names of the index mirror:
  `firecube_resolved_index`, `firecube_resolved_index_identity_hash`,
  `firecube_slot_index_model` and `firecube_slot_index_model_identity_hash`.
  The root document keeps the mirror beside the plugin attributes. When
  `zarr preallocate` stamps the attributes, it still rejects the reserved
  array-attribute names, for example `firecube_run_id` and `_FillValue`.
- `firecube zarr preallocate` writes the attributes of every declared group.
  Before, it left the attributes of a group empty. If a cube was preallocated
  without them, run `firecube zarr preallocate` again to add them.
- `firecube zarr validate` finds the time dimension of a `DirectZarrIngestor`
  cube. It reads the marker of the preallocated time coordinate. Before, it
  found no time dimension, skipped every array and reported the cube as valid.
  Now a report that checked no array is not valid. The command exits with code
  1 and a note names `--time-dim`. If the cube has no marked time coordinate,
  pass `--time-dim`.
- `firecube zarr validate` counts a static array that it evaluated as a
  checked array. A report that evaluated a static array no longer carries the
  note that no array was checked. That note no longer makes the report not
  valid either. A static array without the `firecube_static_written` marker
  still makes the report not valid.
- `firecube chunks delete-span` works on spans of a `DirectZarrIngestor`
  cube. Before, it could not find the arrays of such a span.
  - It reads the bare array names that the span records, under the group of
    the span.
  - It keeps the engine-managed time coordinate. It deletes no chunk of it.
  - It no longer fails because DirectZarr records a state array that does not
    exist. It takes the removed slots from the chunk grids of the arrays.
  - The dry run counts only the chunk keys that exist in the store.
- `firecube chunks delete` deletes the chunk objects of a chunk record through
  the storage driver of the product. It deletes the one object that the record
  names. This covers chunk-record objects only. The deletion of span payloads
  and of control-plane files is unchanged.
  - Glob characters in a product name or key, such as `[` or `*`, no longer
    reach the objects of another product.
  - A chunk record whose key is absolute, holds `.` or `..`, or points
    outside the product is refused. The command deletes nothing for it and
    reports an error.
  - With the obstore driver, the command now removes the object.
- `firecube chunks delete -n <product URI>` needs no storage configuration.
  The command deletes from the product that the URI names. Before, it deleted
  from the `target_path` of the configuration.
- `firecube archive create` writes a `.tgm` archive of a cube that has a
  `datetime64` time coordinate with a NaT fill value, or a string coordinate.
  Before, the command failed. Firecube archives the NaT fill value as it
  archives a NaT in the data. It skips a string coordinate, as it skips other
  text coordinates.
- `firecube archive create` leaves no partial `.tgm` file after a failure.
  Before, a failed run left the half-written archive in place.
- `firecube archive validate` reports a `.tgm` archive with no messages as
  not valid.
- `firecube archive create` and `firecube archive list` print `(root)` for a
  group whose recorded name is empty. Before, `create` printed an empty name
  and `list` printed `message <n>`. A group recorded as `/` prints as `/`.
- `firecube archive restore` restores the compressors of a `.tgm` archive on
  the locked xarray version. Before, it dropped them without a message, and
  on xarray 2026.9.0 it failed. If firecube cannot rebuild a compressor, it
  logs a warning that names the array and the codec.
- `firecube archive restore` of a `.tgm` archive whose group is `"/"` keeps
  `.firecube/` in a local target. Before, it removed the control plane. A
  remote target is unchanged: the restore still replaces the whole store.
- `firecube archive restore` of a `.tgm` archive refuses a local target that
  holds any content other than `.firecube/`, unless you pass `--overwrite`.
  Before, it accepted a target without a root `zarr.json` and left the old
  content beside the restored arrays. A remote target is unchanged: the
  restore does not check it and can replace existing data.
- `firecube zarr multires` no longer fails on xarray 2026.9.0. Before, it
  raised `TypeError` about an unexpected `skipna` argument. The results on
  float data are unchanged.
- `GenericTensogramIngestor` writes every source of a run to the `source_uri`
  field of the archive metadata. For several `--input-data` values, it joins
  them with a comma and a space. Before, it read `PluginContext.source`, which
  raises `ConfigurationError` when a run has several sources.
- The first write of a `GenericZarrIngestor` run to the store root keeps the
  other keys of the store, `.firecube/` included. Before, the write used the
  Zarr mode `w`. That mode deletes everything under the group path, and under
  the root group that path is the whole store.
- If the first batch of a `GenericZarrIngestor` run at the store root fails,
  the repair deletes only the arrays of the root group. Before, it deleted the
  root group, and that deletes the whole store, `.firecube/` included.
- A root group that holds no arrays counts as new when `GenericZarrIngestor`
  checks the time array of an existing store. The check reads the root group
  live and not through the consolidated snapshot. The root document exists
  before any array does, and the repair of a failed first batch keeps it.
- `firecube archive create --archive-format tensogram` archives the arrays of
  the root group beside the subgroups of the store. An example is a cube at the
  root with a `multires/` group. Before, a store with subgroups archived the
  subgroups only, and the root arrays were missing from the archive.
- A pod run id that carries a group name now yields the decoded group name.
  Firecube recovers the group from the run id when the run record holds no
  `slot_group`. Before, the recovered name stayed percent-encoded, for example
  `a%2Fb` for the group `a/b`.

## [0.1.7] - 2026-09-19

### Added

- `--storage-anonymous` presence-only flag on the storage option group and matching
  `FIRECUBE_S3_ANONYMOUS` environment variable for opting into unsigned S3
  requests. Precedence follows the existing storage-option shape: CLI flag,
  then env var, then `[storage].anonymous` in the config file, then the
  default (`false`). To force authenticated access when env or config
  requests anonymous, unset the env var or edit the config; there is no
  `--no-storage-anonymous` opt-out flag.
- `anonymous` field in the `[storage]` config-file section, and matching
  public `StorageConfig.anonymous` and `StorageDriverConfig.anonymous`
  fields for programmatic runs. Both are importable from
  `firecube.core.api`.

### Changed

- `discover_input_files` and `WorkspaceManager._materialize_remote_uri` now
  route source reads through the configured storage driver via the internal
  `open_source_filesystem` helper. `--storage-driver obstore` now covers
  source-side discovery and remote-input materialization; previously it
  applied only to the write-domain Zarr store.
- Concurrent remote materialization uses a per-URI lock instead of a single
  process-wide lock. Distinct source URIs now materialize in parallel; an
  identical URI is still deduplicated to one download and its cache entry
  is shared with waiters. A failing download releases its per-URI lock so
  a retry can proceed.
- `IngestResult.storage_result` reports `files_written=0` and
  `bytes_written=0` for direct-mode S3 runs, matching direct-mode local
  runs. It previously held totals for the whole store. Manifest, CLI
  output and metrics are unchanged (they were already `null` for direct
  runs).
- With `force_reingest=true` the "Non-terminal run(s) exist ... proceeding"
  warning is no longer logged and the resume-guard log line reports
  `runs_enumerated=0`.

### Fixed

- Direct-mode ingests to S3 no longer list the entire target store when a
  run completes. The listing grew with the number of objects already in
  the store and its result was never reported; on large stores it
  dominated run time.
- The resume guard no longer reads every run record to look for a
  time-coordinate seal; it reads the seal's own record.
- With `force_reingest=true` the resume guard no longer scans all run
  records for non-terminal runs, since the result was ignored in that
  mode.
- `firecube chunks claims clear --domain X` and `--all-stale` now work when
  the store filename differs from the logical product name (e.g. dated or
  versioned stores like `<name>_20260501.zarr`). Previously the command
  compared the logical product name recorded in the claim with the store
  name taken from the URI and failed with
  `ValueError: claim domain '...' does not belong to product '...'`
  whenever the two differed. `firecube chunks claims list` was unaffected.
  Operators can now recover stale claims through the CLI without
  out-of-band recovery workarounds.
- `firecube catalog intake` no longer hides read errors behind
  "No catalogable dataset groups found". If the store cannot be listed at
  all (bad credentials, unreachable endpoint), the command now fails with
  the underlying error. If an individual group cannot be read (e.g.
  malformed metadata), the underlying exception is logged at WARNING level
  with the store URI, so operators can see why it was skipped. Groups
  that are readable but need the plain-Zarr fallback do not produce
  warnings.
- `firecube catalog intake` generated Zarr entries now use `chunks: {}`
  instead of `chunks: "auto"`. Stores with object-dtype variables (e.g.
  string metadata) previously failed to open from the generated catalog
  with `Can not use auto rechunking with object dtype`. Datasets still
  open lazily and dask-backed, now using the store's on-disk chunking;
  pass a different `chunks` value when opening the entry to override.
- Anonymous S3 buckets are now readable without providing empty-string
  credentials or setting `AWS_SHARED_CREDENTIALS_FILE=/dev/null`. With
  `--storage-anonymous` (or the matching env or config setting), fsspec receives
  `anon=True` and obstore receives `skip_signature=True`. Anonymous mode
  applies only to `s3://` URIs; `file://` targets ignore it.
- Concurrent remote input materialization no longer serializes distinct
  downloads through a single process-wide lock, so parallel workers
  fetching different source URIs no longer wait on one another.
- `--storage-anonymous` is now honored through the `ChunkManager` binding
  round-trip; previously `storage_config_from_binding` dropped the flag,
  silently breaking anonymous S3 reads during real ingest.
- `--storage-anonymous` combined with `--storage-type local` and an `s3://`
  source now works; a target-type gate in `StorageDriverConfig.from_storage_config`
  previously zeroed the flag for non-S3 target types.
- `_s3_fs_kwargs_from_storage_config` restored URI-based behavior; legacy
  callers that pass a `storage_type="local"` config with an `s3://` URI
  receive correct fsspec kwargs again.
- `firecube catalog intake --storage-anonymous` generates `storage_options`
  with `anon: true`; the generated YAML previously hardcoded `anon: false`.
- `discover_input_files` with `--storage-driver obstore` on a single-object
  `s3://` source now returns the object; obstore previously returned an
  empty list for single-object prefix queries.
- `discover_input_files` on a `file://` source now returns plain paths;
  previously it returned `file://` URIs, breaking `local_path()` resolution
  and HDF5 content sniffing.
- Concurrent `_materialize_remote_uri` calls for the same URI use
  reference-counted per-URI locks; a failed first download no longer
  causes a race condition where subsequent threads skip the retry.

## [0.1.6] - 2026-09-16

### Added

- Showcase notebooks for Sentinel-3 fire detections, a Firecube 101 NetCDF-to-Zarr
  walkthrough, and MTG FCI L1C parallel ingestion benchmarks, with saved outputs
  and downloadable notebooks.
- Optional `firecube[patterns]` extra and
  `firecube.ingestor.extensions.parse_pattern(pattern, text)` helper for parsing
  filename fields with Trollsift, preserving field names and types.
- `GenericZarrIngestor.write_lock` context manager for plugin hooks that read
  the target store while batches are being written.
- Run metrics report skipped timestamps and batches not attempted after a
  failure. Dashboards calculating batch totals must include
  `batches_not_attempted` alongside succeeded and failed batches.
- Optional coverage fields record the stored chunk length and the ranges and
  repair results of failed writes. Readers of control-plane event files must
  tolerate absent `chunk_len_used`, `time_index_ranges`, and `meta.repair` fields.

### Changed

- `firecube plugins create` rejects plugin names that do not start with a letter
  or that contain characters other than letters, digits, `-`, and `_`. Class names
  derive from the snake-case plugin ID, so `MyCoolPlugin` becomes
  `MyCoolPluginIngestor` and `HTTPServer` becomes `HttpServerIngestor`.
  `--write-strategy` with `--template parquet` or `base` is a usage error.
- Generated plugin projects declare `license` as an SPDX expression string, and
  their registration test loads the `firecube.plugins` entry point. The Zarr
  templates include a `ZarrStorageConfig` class with commented chunking,
  compression, and sharding settings, and the generated README covers input
  filters, reruns, output groups, and, for DirectZarr, parallel slot writes.
- The generated `GenericZarrIngestor` declares the time dimension once as an empty
  `TIME_DIM` constant, and ingestion stops with `NotImplementedError` until the
  author sets it. Its `read_dataset` reader carries a commented two-line NetCDF
  example, and it links the guides for zip archives, filename fields, and paired
  files, which now target that reader.
- Development tooling uses ruff 0.16.5, which also formats Python code blocks in
  Markdown.
- `GenericParquetIngestor` requires a fresh target for each run. Resume and
  force-reingest are refused; preserve existing targets and write to a new URI.
  Runs retain exclusive ownership through promotion, and duplicate or
  out-of-product part paths are rejected.
- Source discovery uses `--input-filters` on ingestion, slot planning, and
  preallocation. Positive patterns add files to built-in discovery; `!` patterns
  exclude files and always take precedence. Explicit patterns are case-sensitive,
  including for single-file inputs; built-in suffix matching remains
  case-insensitive. CLI filters replace saved filters, and `--input-filters '[]'`
  restores the defaults.
- `GenericZarrIngestor` commits batches in order and stops after the first failed
  batch to avoid appending past a gap. With `pipeline_workers>1`, batch
  preparation runs in parallel. Failed and unattempted batches are reported
  separately.
- Retrying a failed run requires `--option resume_existing=true` to keep
  successful writes and retry incomplete data, or `--option force_reingest=true`
  to overwrite matching timestamps. Neither option bypasses timestamp or schema
  constraints.
- Sharding configurations with `zarr_sharding=true` and `zarr_chunk_shape` now
  require `zarr_shard_shape`. Add a shard shape or disable sharding.
- Non-empty `zarr_time_encoding` settings, including `time_encoding` returned by
  `get_zarr_config()`, raise a configuration error because they are unsupported.
- `zarr compare` returns exit code 1 instead of 3 for data mismatches.
  Layout-only differences produce a warning and exit code 0. Update wrappers
  that check the previous mismatch code.
- Direct-mode run summaries report null upload counters (`files_written`,
  `bytes_written`, and `duration_s`), including in `metrics.storage`.
  Consumers must handle these values as optional; staged runs report upload
  measurements.
- Chunk-alignment warnings appear once per group and chunk length, followed by
  a run summary. The final short write is exempt only on the last batch.
- The Tutorials navigation section is now Showcase. Plugin-author guides cover
  source discovery and filters, archive and paired-file readers, and Zarr
  layout configuration. Examples now live under Showcase.
- Firecube now requires `packaging>=24.2` for SPDX license validation.

### Removed

- `include_patterns` CLI, configuration, and SDK settings. Replace
  `--option 'include_patterns=["*.csv"]'` with `--input-filters '["*.csv"]'`
  and rename the configuration or SDK key to `input_filters`. Custom discovery
  hooks must apply these filters explicitly, for example by forwarding
  `self.engine_config.input_filters` to
  `discover_input_files(..., preferred_globs=...)`.
- The private `GenericZarrIngestor._write_lock` attribute. Plugin hooks must use
  the public `write_lock` context manager.

### Fixed

- Generated plugin projects pass `ruff check` with current ruff, and quotes in
  `--author` or `--license` no longer produce an invalid `pyproject.toml`.
- The generated Zarr ingestor raises when `read_dataset()` returns data without
  the `time_dim_name` dimension instead of writing a mostly empty cube, the
  generated DirectZarr ingestor fills unwritten slots with NaN instead of 0.0, and
  the generated base ingestor refuses a missing or remote target instead of
  writing to the current directory.
- Staged ingestion now publishes every batch to local and S3 targets. Previously,
  only the last batch reached the target, causing data loss.
- Staged appends into a chunk that already holds data keep the existing slots.
  Previously, appending or force-reingesting one slot of a multi-slot chunk in
  staged mode replaced its neighbours with fill values and reset their state
  markers.
- Variables without the time dimension, such as bounds, are stored once instead
  of being copied onto every time step. Generated plugins pin
  `data_vars="minimal"`, `coords="minimal"`, `compat="equals"`, and
  `join="exact"` in `xr.concat`. A later run whose static variable differs
  from the stored values, or adds a new one, raises `SchemaDriftError` naming
  the variable, on append and on force-reingest alike; add the time dimension
  to the variable or create a new store.
- Group attributes keep their first-write values across appends. The second
  batch of a fresh staged run previously wrote empty attributes. When a later
  append batch carries different attributes, the run logs one warning listing
  the changed keys and keeps the stored values; tuple-valued attributes no
  longer trigger that warning.
- Chunk seeding is idempotent for arrays that use the dot chunk-key separator
  as well as the default slash form.
- The post-write integrity check verifies the coordinate values of touched
  slots as well as their state markers, so a store whose timestamp coordinate
  was overwritten no longer promotes silently.
- `GenericZarrIngestor` force-reingest overwrites matching timestamps in place,
  refills deleted or failed slots, and appends new tail timestamps. Resume skips
  present timestamps and refills incomplete slots, including batches that combine
  overlap with new data.
- Failed append batches mark overwritten slots as failed, truncate partial
  tails, remove incomplete new groups, and restore the resume position.
  Successfully committed groups remain available, and retries recover both the
  overwritten region and appended tail.
- Append and overwrite operations include time-aligned auxiliary coordinates
  and reject missing or extra arrays before writing. Datetime values that cannot
  round-trip through the stored encoding are rejected.
- Append operations reject duplicate, missing, or unsorted timestamps and
  non-contiguous overlaps. New timestamps must follow the committed maximum,
  including earlier batches in the same staged run; insertion into an existing
  time axis is refused.
- Legacy stores missing the timestamp-state array now report a typed refusal
  with recovery guidance. A direct run with `--option resume_existing=true`
  upgrades the group; read-only use treats existing timestamps as present and
  logs a warning.
- Coordinates retain their source CF encoding when chunk settings are applied.
  The configured time chunk length also applies to the time coordinate and
  timestamp-state array in non-sharded writes.
- Coverage and deletion alignment use stored chunk sizes. Split overwrite and
  append batches produce one coverage record per batch and group.
- `zarr validate` returns exit code 1 for invalid stores, inspects every array
  in the requested group, and accepts unwritten slots in sparse DirectZarr
  stores. Omitted fill-only chunks are reported as informational.
- Failed ZIP extraction preserves pre-existing and shared destination
  directories. Cleanup removes partial output only from fresh destinations
  owned exclusively by the failed extraction; existing or shared directories
  may retain partial writes.
- Span replacement chooses the most recently started run and tolerates omitted
  fill-only chunk keys. `chunks list --include-replaced` includes failed-run
  spans and removes duplicate history records.
- Chunk deletion lists other affected spans before deleting shared chunks and
  requires `--yes-i-really-mean-it`. Completed region fills are skipped unless
  `--force` is passed. Invalid state ranges are reported as errors and leave
  the affected span active.
- Region deletion reads current array metadata, so stale consolidated metadata
  no longer hides arrays. Staged metadata initialization reports unexpected
  failures consistently.
- `chunks delete --time-range` filters by data timestamps. Help and no-match
  messages distinguish data time from record time and show the accepted date
  range format.
- `zarr compare` accepts inferred storage settings without explicit storage
  flags.
- Built-in discovery includes `.hdf`, `.he5`, and `.nc4` files. Empty inputs
  raise a configuration error before ingestion unless empty sources are allowed
  or a slot range is active. Discovery runs once per ingestion run.
- Plugin scaffolds honor author and license arguments and recommend editable
  installation. License values are normalized using SPDX identifiers and
  expressions; unknown values receive a `LicenseRef-` prefix. Plugin installation
  output identifies copied and editable installs.
- CLI errors provide valid JSON-list examples, required write-mode guidance,
  and actionable recovery options for failed runs. Routine schema checks and
  chunk listings produce less log noise.
- Ingestion no longer implies support for `--option dry_run=true`: ingestion
  writes normally. Use `--dry-run` on supported deletion and preallocation
  commands to preview those operations.

## [0.1.5] - 2026-09-03

### Added

- New concepts page `docs/concepts/reproducibility.md`: the tiered
  reproducibility contract (value-identical always; byte-identical only in a
  pinned environment) and where its provenance records live.
- New reference page `docs/reference/control-plane-spec.md`: normative
  specification of the `.firecube/` control-plane layout and file formats
  (run records, WAL events, claims, snapshots, index records, versioning),
  pinned to the code by `tests/sdk/test_control_plane_spec_consistency.py`.
- `preallocate` now materializes `RegularTimeAxis` time coordinates densely at plugin-declared chunk size (default `min(256, T)`); previously-NaT-filled spec-loop arrays are filled and marker-stamped in place.
- New `TimeAxis` intent-named constructors (`TimeAxis.grid`, `TimeAxis.observed`, `TimeAxis.explicit`, `TimeAxis.discovered`) on `firecube.ingestor.api` and `firecube.core.api`: sugar over the raw axis dataclasses, producing identical index identities.
- `firecube zarr preallocate`: new `--slot-start`/`--slot-end` flags bound the coordinate materialization window explicitly (default: the full declared extent).
- New: `firecube zarr consolidate-time-coord` — maintenance command for existing cubes with per-slot time coordinate chunks; `--dry-run` reports proposed changes without mutation; consolidation seals the cube (further ingest to it is refused).
- New reserved attribute names: `firecube_preallocated`, `firecube_coord_managed`, `firecube_consolidated_at`.
- `RegionZarrWriter.write_timestamp` is now marker-aware: sealed time coordinates are drift-checked (`SchemaDriftError` on mismatch) rather than overwritten; legacy (unmarked) cubes retain existing create-on-demand behavior.
- New WAL event: `ConsolidatedTimeCoord` — records time-coordinate consolidation in the control-plane log.
- `extract_all_from_zips` extracts a batch of ZIP archives, serially by
  default or concurrently via `workers=`, returning an `(extracted, failures)`
  pair in which every input archive appears exactly once; a failed archive is
  reported instead of aborting the batch and its partial output is removed.
- New engine option `extract_workers` (default 4): number of parallel
  archive-extraction workers for plugins that extract source-archive batches.
  Independent of `pipeline_workers`; set with `--option extract_workers=N`.
- `IndexedWrite` and `IndexedWriteCompilationError` are now documented in the
  public API reference. `IndexedWrite` appears in `docs/reference/templates.md`
  under Schema And Write Types (both `firecube.ingestor.api` and
  `firecube.core.api` facades). `IndexedWriteCompilationError` appears in
  `docs/reference/exceptions.md`. The DirectZarr plugin guide
  (`docs/guides/plugins/direct-zarr.md`) gained a section on letting the
  engine resolve slots by returning `IndexedWrite` elements from `build_write_intents`.
- `IrregularTimeAxis` axis type for `IndexSpec`: declare an irregular time axis
  with an explicit tuple of coordinate values when items are not evenly spaced.
  Importable from `firecube.core.api` and `firecube.ingestor.api`.
- `AUTO` sentinel: set `IrregularTimeAxis(values=AUTO)` to let the engine
  discover coordinates at planning time by calling `inspect_item` on every
  source item before preallocate. Importable from `firecube.core.api` and
  `firecube.ingestor.api`.
- `MissingIrregularCoordinateError`: raised during `AUTO` discovery when an
  item returns `ItemInfo(coordinate=None)` or when two items share the same
  coordinate. Inherits from `ConfigurationError`. Importable from
  `firecube.core.api` and `firecube.ingestor.api`.
- `NoDiscoveredItemsError`: raised during `AUTO` discovery when no items are
  found for an `IrregularTimeAxis` group. Inherits from `ConfigurationError`.
  Importable from `firecube.core.api` and `firecube.ingestor.api`.
- `ItemManifestEntry` and `validate_manifest_entries`: content-addressed item
  manifest types used by the engine to plan `IrregularTimeAxis` axes and hand
  deterministic per-item work to parallel workers. Importable from
  `firecube.core.api` and `firecube.ingestor.api`.
- `--dry-run` flag for `firecube zarr preallocate`: runs discovery and resolves
  the index without writing any Zarr arrays, claim files, or control-plane
  records. Output matches `firecube zarr index show --json`.
- `--derived` flag for `firecube zarr index show`: computes and prints derived
  coordinate values for `regular_time` groups from the stored epoch, cadence,
  and size. Read-only; no files are written.
- `WriteIntent.data` now accepts `Callable[[], np.ndarray]` in addition to
  `np.ndarray | Any`. The callable is resolved exactly once at dispatch time,
  immediately before the writer call. Eager payloads remain valid; existing
  plugins run unchanged. Supported for `kind="region"` and `kind="static"`;
  other kinds raise `TypeError` at construction.
- `IntegerAxis` axis type for `IndexSpec`: declare a zero-based integer axis
  with a fixed `slot_count` when items map to an integer position rather than a
  timestamp. Importable from `firecube.core.api` and `firecube.ingestor.api`.
  A single `IndexSpec` can mix `IntegerAxis` and `RegularTimeAxis` groups.
- `ResolvedIndexRecord`: on-disk control-plane record written to
  `.firecube/index/current.json` after the engine resolves an `IndexSpec`.
  Stores the `identity_hash` of the resolved spec; subsequent runs verify the
  hash before writing. Importable from `firecube.core.api` and
  `firecube.ingestor.api`.
- `firecube zarr index` CLI command group with three subcommands:
  - `firecube zarr index show --target <uri> --product-name <name>` — print the
    current resolved-index record; add `--json` for machine-readable output.
  - `firecube zarr index verify --target <uri> --product-name <name>` — confirm the
    record can be read and is not a legacy format.
  - `firecube zarr index rebuild --target <uri> --plugin <name> --product-name <name>`
    — regenerate the record from a plugin's `index_spec()` declaration.
    Use this to migrate cubes written by Firecube v0.1.4.post1 and earlier.
- Per-topic API reference pages (templates, hooks, context, exceptions,
  slot-range parallelism, extensions, core utilities) behind a Reference
  overview, each opening with a summary table. Coverage now includes the full
  `BaseIngestor` hook surface, exception types, `PluginContext`, multi-group
  writes via `get_batch_groups`, and the `firecube.core.api` helpers, with
  usage examples on the hooks plugins implement.
- Plugin guide for customizing source discovery.
- `firecube.ingestor.extensions` declares an explicit `__all__`.
- `zarr_codecs` configuration option (introduced by #25 for `GenericZarrIngestor`)
  is now also available to `DirectZarrIngestor` plugins via `--option zarr_codecs='[...]'`.
  Previously the option was declared but unreachable for `DirectZarrIngestor` plugins
  because the template config class was not wired. Closes #25, #40.
- Per-array codec overrides on `ZarrArraySpec` (for `DirectZarrIngestor` plugins):
  optional `filters`, `serializer`, and `compressors` fields accept Zarr v3 codec
  dicts in the same format as `zarr_codecs`. Per-array values take priority over
  the template-level default. `compressors = ()` (empty tuple) explicitly disables
  compression for that array while other arrays use the template default
  ("compress-except-X" pattern). Requires `zarr_compression = true` at the
  template level. Closes #40.
- `zarr_codecs` now accepts full Zarr v3 codec pipelines (filters → serializer →
  compressors in order). Previously only a single compressor entry was accepted;
  multi-element lists were rejected with "chains are not supported". Pipeline
  ordering is validated against zarr's `codecs_from_list`. Closes #40.
- Codec drift detection: `DirectZarrIngestor` schema verification now checks
  declared codec configuration against the on-disk array metadata on resume. A
  mismatch raises `SchemaDriftError` naming the offending field (`filters`,
  `serializer`, or `compressors`). Applies to all arrays including static
  (`time_indexed = false`) arrays. Re-ingest from scratch is the only migration
  path, consistent with existing shape/dtype/chunks drift policy. Closes #40.
- Versioned documentation with `mike`: each stable release publishes docs under
  its full version (for example `/0.1.4/`) with a `latest` alias as the site
  default; pre-releases publish under their own version only and never become
  the default; `main` is tracked as `/dev/`. New `docs-deploy` workflow deploys
  automatically on pushes to `main` and on published GitHub releases.
- PR-time security scanning in CI: trivy (vulnerabilities, secrets, licenses)
  on pushes and pull requests, plus GitHub dependency review with a
  GPL/AGPL/SSPL license deny-list on pull requests.
- `py.typed` marker (PEP 561) so plugin authors get IDE type support for
  `firecube` imports.
- `firecube zarr slots` now accepts `--option` and resolves typed plugin
  config via `TierConfigurator`, matching `firecube zarr preallocate`.
- New `zarr_region_write_concurrency` template config option (integer, default
  1) controls the maximum number of concurrent region writes per slot. Values
  < 1 are rejected at config validation time.
- `firecube zarr compare` subcommand and `compare_zarr_stores()` /
  `ZarrCompareReport` in `firecube.core.api`: read-only equivalence check of
  two Zarr stores (paths, shape, dtype, chunks, dimension names, public attrs,
  static marker, values). Exit `3` on mismatch, one stderr line per
  difference.
- `static_owner` field in the `firecube zarr slots` JSON plan: the range with
  the smallest `slot_start` per group, for schedulers that route static-array
  writes to one worker. Additive to the existing plan schema.
- `--suppress-static-emission-for-non-owner` and `--static-owner-slot-start`
  flags for `firecube ingest` (and the matching `EngineConfig` fields): a
  slot-range worker skips static-array writes unless its `--slot-start`
  equals the owner value from the plan. Requires `slot_start`; serial runs
  reject the flag and always write statics.
- `zarr_write_empty_chunks` typed template option (boolean, default `False`):
  passes Zarr's `array.write_empty_chunks` setting through as a scoped config
  for the write phase only. The effective value is reported in batch metrics
  as `zarr_write_empty_chunks_effective`.
- `firecube zarr validate` reports `static_marker_failures` for the validated
  array when a static array lacks the `firecube_static_written` marker.
- New public exports on `firecube.core.api` (and `firecube.ingestor.api`
  where applicable): `ExtentUnknownError`, `UnboundedAxisError`,
  `RESERVED_ARRAY_ATTRS`, `assert_attrs_safe`, `FIRECUBE_STATIC_WRITTEN_ATTR`,
  `resolve_index_spec`, `extract_all_from_zips`, `BatchResourceRegistry`,
  `physical_chunk_keys_for_region`, `chunk_axis_range`, and
  `axis_selection_is_chunk_aligned`.
- `extract_hdf5_from_zip` and `stream_hdf5_from_zip` accept an explicit
  `member=` argument; archives with several HDF5 candidates are now rejected
  with the candidate list instead of silently picking the first.

### Changed

- `firecube plugins create` generates a complete plugin with one reader
  function unimplemented instead of hook stubs that raise. Each template is
  its guide's own listing: `write_product_item` (base), `read_dataset` (zarr),
  `read_table` (parquet), and `read_product_item` (DirectZarr) raise
  `NotImplementedError` naming the file they were called for; every hook is
  already wired to them. On a fresh DirectZarr scaffold `firecube zarr slots`,
  `preallocate`, and `plugins describe` work immediately, and `ingest` fails
  at the reader. The empty `PluginConfig` subclass is gone (attach one when
  the product needs typed options), the generated `pyproject.toml` carries
  `[tool.ruff]`, `[tool.pyright]`, and a commented `[tool.uv.sources]` hint
  for a local Firecube checkout, the generated test file holds one real
  registration test instead of guidance text, and the generated README states
  that the project has its own environment. Scaffolding tests now render
  every template, drive the hooks, and lint and typecheck the rendered
  project with its own config, so the templates cannot drift from the API
  unnoticed.
- `firecube plugins create` defaults to the `zarr` template (with the `xarray`
  write strategy) instead of `base`, both at the interactive prompt and with
  `--non-interactive`; `base` is the advanced custom-pipeline choice and must
  now be requested explicitly.
- `EngineConfig` rejects `pipeline_workers < 1` and `pipeline_batch_size < 1`
  at construction instead of accepting them silently.
- `ResolvedIndexConflictError` message now includes a field-level diff (groups symmetric difference, per-group axis changes, top-level name/scalar changes) alongside the two truncated hashes -- no more hash-only conflict messages.
- `verify_array_spec` now rejects an on-disk sharded array when the declared
  spec has `shards=None`, even at `zarr_region_write_concurrency=1`. Previously
  this mismatch was silently accepted. Operators with sharded arrays and a
  non-sharded spec must either recreate the array with matching shards or update
  the spec.
- `docstring_style` pinned to `google` in `mkdocs.yml`; numpy-style docstrings
  converted to match.
- CI test lanes: the `test` job excludes `docs_static` and `snapshot`. The
  `docs` job runs them.
- `iso_to_epoch_s` now rejects naive ISO 8601 strings and accepts only UTC-
  explicit inputs (`Z`, `+00:00`, or `-00:00`). Consumer action: callers
  passing naive timestamps must append `Z` (or `+00:00`).
- `ZarrTemplateConfig.zarr_compression` now defaults to `True` (was `False`), aligning
  firecube with zarr-python v3's default codec pipeline (`ZstdCodec(level=0)`). Explicit
  `zarr_compression = false` still disables compression. Because PR #25 never shipped
  a release, no user-visible behavior changes vs. the last tagged version (v0.1.4.post1).
- Dependency updates: `cryptography` 50.0.0, `aiohttp` 3.14.3,
  `virtualizarr` 2.7.1, `healpix-geo` 0.2.1,
  `opentelemetry-exporter-otlp` 1.44.0, `mkdocs-material` 9.7.7,
  `setuptools` 83.0.0, `actions/checkout` v7.
- README SBOM dependency tables synced with `uv.lock`; added `mike` to the
  docs dependency group and its SBOM table entry.
- Reorganized plugin documentation and plugin author examples.
- `read_hdf5_array` preserves the source dtype instead of casting everything
  to `float32`; pass `dtype=` for an explicit cast. Callers relying on the
  implicit `float32` cast must now request it.
- A `DirectZarrIngestor` run whose declared regular axis has no fixed extent
  fails with `UnboundedAxisError` (a `ConfigurationError`) naming the group,
  instead of a raw `ExtentUnknownError`, in serial and parallel modes alike.

### Removed

- Engine option `pipeline_parallel`. Execution mode is now decided solely by
  `pipeline_workers`: 2 or more runs the parallel pipeline, 1 runs
  sequentially. Migration: replace `pipeline_parallel=true` with
  `pipeline_workers=2` (or more) and delete `pipeline_parallel=false`.
  Leftover keys in `--option` flags or config files now fail loudly at
  option validation. Previously `pipeline_parallel=false` was silently
  ignored whenever `pipeline_workers` was above 1.
- Removed unused `ItemInfo.key` and `ItemInfo.group` fields. These were placeholders.
- `docs/reference/api.md` and `docs/reference/advanced-plugin-api.md`, replaced
  by the per-topic pages. Deep links to their headings no longer resolve.
- `SUPPORTS_SLOT_RANGE_PARALLELISM` class variable and the `SlotRangeCapable`
  Protocol/mixin: DirectZarr parallelism is now declared exclusively via
  `index_spec(ctx) -> IndexSpec | None`. Plugins that still inherit from
  `SlotRangeCapable` must drop the base class. They must set `PRODUCT_NAME` explicitly.
- `slot_index_model()` hook on `BaseIngestor`: replaced by `index_spec()`.
  The legacy `SlotIndexModel` record is still readable for backwards
  compatibility with cubes written by v0.1.4.post1 (see `firecube zarr index
  rebuild` to migrate).
- `timestamp_to_ts_index()` hook: engine-owned slot resolution now handles
  timestamp→slot mapping via `IndexSpec`'s `resolve_index_spec`.
- `global_expected_time_count()` hook: derivable from `IndexSpec` groups
  directly. A plugin needs no callback.
- `filter_items_to_slot_range()` hook: replaced by
  `firecube.ingestor.runtime.index_binding.filter_items_by_index`, called by
  the engine after `IndexSpec` resolution.
- Migration for 0.1.4.post1 plugins: remove all six symbols from your plugin
  class. Implement `index_spec()` returning an `IndexSpec`. Implement
  `inspect_item(item, ctx) -> ItemInfo | None` so the engine can place each
  item in the resolved index. See `docs/operations/firecube-index.md` for
  the migration procedure including `firecube zarr index rebuild`.

### Fixed

- `firecube plugins create --template zarr --write-strategy zarr-python` no
  longer generates a plugin that crashes at startup: the DirectZarr scaffold
  passed the removed `end=` keyword to `RegularTimeAxis` (now `end_date=`),
  which every engine startup and `firecube zarr slots`/`preallocate` call hit
  before the author had written a line. Scaffolded plugins now depend on
  `firecube>=0.1.5`, the first release carrying the API the templates use;
  the old `>=0.1.0` floor let `uv sync` resolve a release without
  `IndexedWrite`/`TimeAxis`, so the plugin failed to import and silently
  disappeared from `firecube plugins list`.
- Float-dtype arrays with a finite fill value (for example `-999.0` sentinels)
  are no longer unopenable by xarray: the stamped `_FillValue` attribute now
  carries the base64-encoded IEEE-754 form xarray decodes for float dtypes,
  instead of a bare number that made `xr.open_zarr` raise `TypeError`.
  Integer, bool, and string fills are unchanged; NaN and NaT fills still
  stamp nothing.

- `click` is now declared as a runtime dependency; it was imported by the CLI
  but reached installations only transitively, so a minimal install could not
  run `firecube`.

- Concurrent multi-process ingests no longer crash at startup with
  `ControlPlaneCorruptionError` ("Expecting value: line 1 column 1") when one
  process's resume guard lists runs while a peer is writing its `run.json`:
  run metadata is now published through a new atomic-replace filesystem
  primitive (`AtomicWriter.replace_atomic`; temp file + rename locally, a
  single whole-body PUT on object stores), and the WAL reader skips a
  zero-byte `run.json` with no segments as an in-flight peer write instead of
  raising.

- `firecube zarr compare` and `compare_zarr_stores` no longer crash with an
  IndexError on stores containing a zero-dimensional array (for example a CF
  grid-mapping scalar such as `spatial_ref`); scalar values are now compared
  like any other array.

- `firecube zarr compare` and `compare_zarr_stores` no longer materialize
  whole arrays into memory: values are compared in chunk-aligned slabs
  bounded by a fixed byte budget, so product-scale cubes compare in constant
  memory instead of being killed by the OOM killer. Comparison also treats
  NaT (and complex NaN) like float NaN: two stores holding NaT in the same
  positions — for example the unfilled slots of a partially ingested dense
  time coordinate — now compare equal instead of reporting `values differ`.

- `include_patterns` is documented as additive to the built-in `.zip`/`.h5`/
  `.nc` selection; the reference previously stated that it replaced them.
- `SlotAxis.__post_init__` now rejects `bool` and non-integral `cadence_s`
  values that previously slipped through Python's `int` subclass semantics;
  accepted types are Python `int` and `numpy.integer` subclasses
  (e.g. `np.int64`).
- DirectZarr arrays declaring a `fill_value` now carry the matching
  `_FillValue` attribute, so xarray masks unwritten cells when reading with
  `mask_and_scale=True` (#49). Only JSON-safe scalars are stamped: NaN, NaT,
  and datetime fills are skipped to keep array metadata valid strict JSON and
  the stores openable by xarray. Resuming into an existing store backfills the
  attribute once.

- Bulk stale-sweep operations (`abandon_stale_runs`, `clear_stale_claims`)
  no longer re-list the full runs/ or claims/ directory once per stale item.
  Each mutation-time re-check is now a targeted per-item read. On S3, the
  cost of a sweep with `S` stale items over a product with `N` total items
  drops from `O(N × S)` object reads to `O(N + S)`. Behavior is unchanged
  (race semantics, orphan-handling, and partial-abandon crash recovery are
  all preserved). Fixes #26.

### Security

- ZIP extraction helpers (`extract_hdf5_from_zip`, `stream_hdf5_from_zip`,
  `extract_all_from_zips`) reject member names that could escape the
  extraction root (`..` segments, absolute paths, Windows drive prefixes)
  with `ValueError` instead of extracting them.

## [0.1.4.post1] - 2026-07-24

### Changed

- Package metadata only: added PyPI project URLs. No code changes relative
  to 0.1.4.

## [0.1.4.post0] - 2026-07-24

### Changed

- Package metadata only: updated the PyPI package description. No code changes
  relative to 0.1.4.

## [0.1.4] - 2026-06-29

### Added

- Project governance docs: `CONTRIBUTING.md` (contributor workflow, lint/test
  gates) and `CODE_OF_CONDUCT.md`.

### Changed

- The `tensogram` optional dependency (and the `test` extra) now requires
  `tensogram`, `tensogram-xarray`, and `tensogram-zarr` `>=0.22,<0.23`
  (previously `>=0.21,<0.22`). Reinstall the extra (`uv sync --extra tensogram`)
  after upgrading.
- Container image now carries an `org.opencontainers.image.vendor="EUMETSAT"`
  label.

### Fixed

- Concurrent slot-index model negotiation on a **local** filesystem no longer
  intermittently fails with `slot-index record is not valid JSON: ... (char 0)`.
  The local control-plane atomic write (`current.json`, write-claim locks) now
  publishes content atomically via a temp file plus `os.link` instead of an
  exclusive-create `open("xb")`, which on local disk made only the filename
  appear atomically and left a zero-length window a concurrent reader could
  observe. Create-if-not-exists semantics are unchanged (`os.link` still raises
  on an existing target); S3 and obstore backends were already content-atomic
  and are unaffected.
- Generated Intake catalogs now reference the registered `zarr` driver short
  name instead of the non-resolvable module path `intake_xarray.zarr.ZarrSource`,
  which made `intake.open_catalog(...).read()` fail at open time with "No plugins
  loaded for this entry". Parquet entries are unchanged.
- `firecube plugins install --editable` now verifies the installed plugin in a
  fresh interpreter. An editable install writes a `.pth` file the current
  process has not loaded, so the post-install check could spuriously report a
  successfully installed plugin as missing.
- The CLI table formatter accepts any `Iterable` of rows, not only a
  materialized `list`, so generator-backed command output renders correctly.

## [0.1.3] - 2026-06-22

### Added

- `ZarrGroupSpec.attrs` (optional `Mapping[str, Any]`) lets DirectZarr plugins
  declare group-level Zarr attributes, written verbatim onto the group's
  `zarr.json` at schema setup. Convention-agnostic — firecube does not interpret
  the mapping; reserved firecube-internal attribute names are rejected. The
  sibling of the existing per-array `ZarrArraySpec.attrs`. Importable from
  `firecube.ingestor.api`.

### Fixed

- CF-1.8 advisor (`firecube advise compliance`): CF010 ("data var missing
  `units`") no longer flags **grid-mapping container** variables. A variable
  referenced via a `grid_mapping` attribute is a CRS container that carries no
  units by CF design, so requiring units on it was a false positive.
- Parallel slot-range ingestion to an `s3://` target no longer crashes at pod
  startup with `OSError: [Errno 22]` / S3 `PreconditionFailed`. Two distinct
  object-store concurrency hazards are resolved:
  - The control-plane write-claim's exclusive-create now treats S3's
    `412 PreconditionFailed` (returned when a concurrent pod wins the
    create race) as "already exists", so losing pods retry and converge
    instead of aborting the whole run. Local and obstore backends were
    unaffected.
  - Startup metadata reads (the existing-cube dimension-compatibility check)
    now issue a single-shot GET instead of a conditional/range-cached read, so
    a pod reading a group's `zarr.json` while another pod is creating it no
    longer fails with `412 PreconditionFailed`.

## [0.1.2] - 2026-06-22

### Added

- `ZarrArraySpec` gains four new fields for DirectZarr write parity: `shards`
  (per-dimension shard shape), `attrs` (array-level metadata), `dimension_names`
  (explicit Zarr v3 dim labels), and `time_indexed` (set `False` for static
  coordinate arrays such as lat/lon). Schema hash and `verify_array_spec`
  honour all new fields.
- Static array write support: `WriteIntent.kind="static"` dispatches to
  `RegionZarrWriter.write_static`. Static arrays are created at declared shape,
  excluded from time-axis preallocation, and write-once-enforced via the
  `firecube_static_written` marker attribute — resume rejects divergent data
  via `SchemaDriftError`.
- Reserved array attribute guard: `assert_attrs_safe` in
  `firecube.core.zarr._reserved_attrs` prevents plugins from overriding
  firecube-managed internal attributes.
- CF-time decode helper `decode_time_array` (importable from `firecube.core.api`)
  dispatches on `(dtype, attrs)`; output preserves decoded `datetime64`
  resolution without coarsening to seconds.
- Slot-index model: `SlotIndexModel`, `SlotAxis`, and associated record types
  are importable from `firecube.core.api`. `SlotIndexModel.identity_hash` is a
  64-character lowercase hex digest; construction rejects invalid shapes.
  `ensure_slot_index_model` enforces a four-level precedence matrix
  (explicit CLI → persisted → plugin default → absent).
- `DirectZarrIngestor.slot_index_model` hook with abstract-subclass guard;
  concrete plugins may declare a `SlotIndexModel` at class level.
- `firecube zarr preallocate` now accepts `--option` and `--input-data` flags,
  matching the `ingest` command surface.
- `firecube chunks runs` now accepts `--target` to resolve the backend store
  for remote slot-index I/O via the driver-aware Zarr store.

### Changed

- CLI now enforces strict URI form everywhere: only `file:///abs/path` and
  `s3://bucket/key` accepted; bare paths rejected with `"URI scheme required
  (file:// or s3://). Did you mean <suggestion>?"`. Inspect-tier commands
  (`zarr validate`, `parquet validate`, `advise batch-size`, `advise compliance`,
  `catalog intake`) accept product URIs without explicit storage flags: the
  smart-default policy infers `--storage-type` from the URI scheme
  (`file://`→local, `s3://`→s3); explicit values override the smart default
  and are rejected on URI/storage-type coherence mismatch. `--storage-driver`
  defaults to `fsspec`, overridable via `FIRECUBE_STORAGE_DRIVER` or
  `[storage].driver` in config. `--write-mode` remains required for write-tier
  commands.
- `archive create --target` (artifact `.tgm` path) renamed to `-a, --archive`.
- `archive restore --source` (artifact `.tgm` path) renamed to `-a, --archive`.
- `archive info`, `validate`, `list`: positional path argument migrated to
  `-a, --archive` URI flag.
- `zarr multires`: positional target URI migrated to `-t, --target` flag.
- `ingest --source` (raw plugin input) renamed to `-i, --input-data`.
  `IngestCommandConfig.source` field renamed to `input_data`.
- `chunks --product` (NAME) renamed to `-n, --product-name` to match ingest/zarr.
- `parquet consolidate --output` and catalog intake `--output` now require
  strict URI form.
- Remote `.tgm` artifact runtime error message updated to `"not yet supported"`.
- Canonical short-flag registry locked: `-p --product`, `-t --target`,
  `-s --source`, `-a --archive`, `-o --output`, `-i --input-data`,
  `-n --product-name`, `-g --group`, `-w --write-mode`, `-f --format`,
  `-r --resolutions`.
- `duration_cpu_s` now uses `time.process_time()` (process-wide, all threads)
  instead of per-batch `time.thread_time()`, giving accurate CPU accounting for
  dask/HDF5/netCDF worker threads.

### Fixed

- `firecube ingest` now converts `ConfigurationError` to a clean `Error:` line
  when `--input-data` is omitted; no Python traceback is shown to the user.
- Omitting `--input-data` no longer fabricates `"None"` as the source path;
  `IngestContext.source` is set to `""` and the default `discover_source_files`
  raises `ConfigurationError` before any I/O.
- CF-time silent exception swallowing removed from `AppendCoverageBuilder`; the
  bare-except that was masking the 1970-epoch coverage bug is gone — decode
  failures propagate loudly.
- CF-time decode now correctly threads through the append cursor value coercion
  path, fixing silent epoch mismatches in incremental appends.
- Static arrays are properly excluded from time-axis preallocation in the
  sequential schema setup path.
- Raw tracebacks replaced with clean Click errors for missing zarr groups in
  `zarr validate`, `advise batch-size`, and `advise compliance`.
- Internal jargon (`WAL`, `pod`, `PRODUCT_NAME`, `default_product_name`)
  removed from user-facing CLI help.
- Built docs site no longer references the removed `advise cf` command.

## [0.1.1] - 2026-06-10

### Added

- Added a guarded Makefile release flow that tags `v<version>` only from a clean, up-to-date `main` checkout.
- Added package-version consistency checks for runtime exports, docs rendering, CI tag validation, and container metadata.
- Added MkDocs version macros so installation examples render the current Firecube package version.

### Changed

- Standardized Firecube package versioning around `pyproject.toml` using PEP 440-compatible SemVer and `v<version>` git tags. The package version is `0.1.1`. Runtime code, docs examples, CI checks, and container labels derive it from package metadata instead of hardcoded release strings.
- Updated CI to validate package/tag consistency, build docs, and pass the bare package version into container OCI labels.
- Normalized Zarr slot-plan output and Tensogram archive contracts to explicit `v1` schema namespaces.
- Updated release preparation guidance to draft reviewed changelog entries in the pull request before tagging from `main`.

### Removed

- Removed unused legacy unversioned Tensogram `.tgm` restore handling and the obsolete archive restore `--group` path. Tensogram archives now require the `v1` archive layout.

[Unreleased]: https://github.com/eumetsat/firecube/compare/v0.1.8...HEAD
[0.1.8]: https://github.com/eumetsat/firecube/compare/v0.1.7...v0.1.8
[0.1.7]: https://github.com/eumetsat/firecube/compare/v0.1.6...v0.1.7
[0.1.6]: https://github.com/eumetsat/firecube/compare/v0.1.5...v0.1.6
[0.1.5]: https://github.com/eumetsat/firecube/compare/v0.1.4.post1...v0.1.5
[0.1.4.post1]: https://github.com/eumetsat/firecube/compare/v0.1.4.post0...v0.1.4.post1
[0.1.4.post0]: https://github.com/eumetsat/firecube/compare/v0.1.4...v0.1.4.post0
[0.1.4]: https://github.com/eumetsat/firecube/releases/tag/v0.1.4
