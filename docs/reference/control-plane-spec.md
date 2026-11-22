# Control-Plane Specification

This page specifies the on-disk format of the `.firecube/` control plane that
Firecube maintains next to every product it writes. It is a format
specification, not a guide: a reader with no Firecube installation can parse
`.firecube/` from this page alone. The key words MUST, MUST NOT, and MAY are
normative.

Each document type has its own format version. Every JSON document carries its
own `schema_version` field, with two exceptions. The archive create journal
and the active-run marker carry no version field.

| Surface | Version |
|---|---|
| Control-plane envelope: `schema.json`, run records, compact cache, `LATEST.json` | `v2` |
| WAL events | `v3` written, `v2` and `v3` read |
| Store mark: `active/_mark.json` | `v2` |
| Index records: `index/current.json`, `slot_index/current.json` | `v1` |
| Metadata snapshots: manifests, records and `metadata/refs/latest.json` | `v1` |
| Release records and the release ref `releases/refs/current.json` | `v2` |
| Inventories: `releases/inventories/<hash>.json` | `v1` |
| Zarr metadata revision journal: `runs/<run_id>/plan.json` | `v1` |
| Rechunk completeness record: `runs/rechunked-<uuid>/plan.json` | `v1` |
| Snapshot restore journal: `runs/<run_id>/plan.json` | `v1` |
| Archive create journal: `runs/<run_id>/plan.json` | None |

## Layout

The control plane lives inside the product root, in a directory named
`.firecube`. All paths below are relative to that directory.

```text
.firecube/
    schema.json                  Control-plane format descriptor, written once
    runs/<run_id>/run.json       Run record, one directory per run
    runs/<run_id>/events-NNNNN.jsonl   WAL segments for that run, NNNNN from 00000
    runs/<run_id>/plan.json      Journal of a Zarr metadata revision run, an archive create run or a snapshot restore run
    runs/rechunked-<uuid>/plan.json    Completeness record of a rechunk run
    active/_mark.json            Store mark, created once
    active/<name>                Active-run marker, one file per run that is not terminal
    claims/<digest>.json         Write claims, one file per claimed write domain
    compact/compact-<generation>.jsonl       Projected chunk records
    compact/compact-<generation>.meta.json   Compact cache metadata
    compact/compact.lock         Lock file of a local rebuild
    compact/LATEST.json          Pointer to the newest compact cache generation
    index/current.json           Resolved-index record
    slot_index/current.json      Slot-index model record
    metadata/blobs/sha256/<aa>/<hex>   Bytes of one metadata document, <aa> the first two digits of <hex>
    metadata/manifests/<hash>.json     Path-sorted list of the documents of one snapshot
    metadata/records/<hash>.json       One snapshot event
    metadata/refs/latest.json          Pointer to the newest snapshot record
    releases/<key>.json          Release record, one file per release version
    releases/refs/current.json   Pointer to the current release
    releases/inventories/<hash>.json   Inventory of the objects of the product at one cut
```

Only the directories a product has used exist. The presence of the `active/`
directory does not tell whether the store is marked. The file
`active/_mark.json` does. A serial ingest without a
declared index has no `index/` directory. A product with no compact cache
rebuild has no `compact/` directory. A product with no snapshot has no
`metadata/` directory. A release run creates the `releases/` directory when it
first writes a release file. A release run, an archive create run and a
`snapshot take --inventory` run create the `releases/inventories/` directory
when they write an inventory. A run that fails or stops after that write can
leave an inventory that no record names. That file is harmless, and Firecube
does not remove it.

Earlier releases wrote `snapshots/snapshot-<generation>.jsonl`,
`snapshots/snapshot-<generation>.meta.json` and a `LATEST.json` at the root of
`.firecube/`. Firecube writes none of them now. Firecube ignores them on read.
A reader MUST NOT use them. An operator MAY delete them.

## Atomicity

Writers publish every control-plane JSON document atomically, except the compact
pointer. A reader that can see a file MUST be able to parse it as complete
JSON. Writers publish through
a temporary object followed by an atomic rename (local filesystems) or a
conditional put (object stores).

Some writes create a file and never replace it. `schema.json`, `active/_mark.json`,
claim files, `index/current.json`, `slot_index/current.json` and release records
fail when the file already exists. The journal `plan.json` fails too, unless the existing
file holds the same bytes.

The blobs, manifests and records under `metadata/` are content-addressed. A
writer that finds one present leaves it as it is and does not fail. Two
snapshots of unchanged metadata share one manifest. Inventories under
`releases/inventories/` follow the same rule.

`run.json` is replaced atomically in place because peer processes read it while
the run is live. The pointers `metadata/refs/latest.json` and
`releases/refs/current.json` are replaced atomically in place.

The compact pointer `compact/LATEST.json` is the exception. A rebuild writes it
in place with a plain write. A reader can see an incomplete pointer during that
write.

## `schema.json`

Written once, when the first run initializes the control plane. Never
rewritten.

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v2"` |
| `layout` | string | `"chunkmanager-v2"` |
| `created_at` | number | Unix timestamp (seconds) of first initialization |

## Run Records

Each run owns the directory `runs/<run_id>/`. Its `run.json` is the run's
liveness and resume record, heartbeat-refreshed while the run is active.

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v2"` |
| `product` | string | Logical product name |
| `run_id` | string | Run identifier, equals the directory name |
| `status` | string | Run status. A reader takes the terminal status from this key, see [Run states](#run-states). |
| `parts` | integer | Number of sealed WAL segments |
| `events` | integer | Total WAL events written so far |
| `started_at` | number | Unix timestamp (seconds) |
| `updated_at` | number | Unix timestamp of the last heartbeat |
| `run_uri` | string | Absolute URI of the run directory |
| `run_stale_threshold_s` | integer | Seconds after which a silent run counts as stale |
| `error` | string | Present only on failure |
| `completed_at` | number | Present only after completion |
| `slot_range` | array | Present only for slot-range parallel runs: `[start, end)` |
| `slot_group` | string | Present only for slot-range parallel runs |

A started run whose `updated_at` is older than `run_stale_threshold_s` MAY be
treated as abandoned by recovery tooling. See
[Recover a Product](../operations/chunk-manager/recover.md).

### Run states

A run directory under `runs/` is in exactly one state. A reader derives the
state from `run.json` and from the listing of the directory.

| State | Terminal | Meaning |
|---|---|---|
| `complete` | Yes | The run finished. |
| `failed` | Yes | The run ended with an error. |
| `abandoned` | Yes | An operator or a sweep ended the run. |
| `started` | No | The run began and has no terminal status. |
| `damaged` | No | `run.json` cannot be read as a valid record. |

In the normal lifecycle, a run never leaves a terminal state. A reader MUST read the terminal status from
the key `status` of `run.json`. A reader MUST NOT read it from the WAL segments.

A run is `damaged` in these cases:

- `run.json` is missing and the directory holds event segments.
- `run.json` is not UTF-8 text or not JSON, or it is empty and the directory holds event segments.
- `run.json` holds a JSON value that is not an object.
- The key `status` is missing, or its value is not one of the five states.
- The key `run_id` of `run.json` is absent, is null, or differs from the name of the run directory.
- One of the checked fields of `run.json` has the wrong type. The checked fields are the numeric fields, `slot_range` and `slot_group`.
- The key `run_stale_threshold_s` or `updated_at` has a value that is not usable. An absent key or a null value reads as before. The reader converts any other value, with `int` for the threshold and `float` for `updated_at`. The key is damaged if the value is a boolean, an empty string or a container. It is damaged if the conversion fails, or if the converted number is not finite or is zero or less. An integer string such as `"120"` converts for either key. A decimal string converts only for `updated_at`. A threshold of `0.5` converts to `0`, so it is damaged.
- `run.json` is empty, the directory holds no segments, and the file is at least 120 seconds old.
- The entry of the run under `runs/` is a file.

A `run.json` that is a directory reads as an empty `run.json`. A `run.json` is empty when it is zero bytes or holds only whitespace. An empty
`run.json` with no segments and an age under 120 seconds is not yet a run. A
reader lists no run for it.

The age is the wall clock of the reader minus the storage time of `run.json`.
The reader takes the storage time from the first of these that the backend
supplies: `mtime`, `LastModified`, `updated`, `created`. If the backend supplies
none, the reader treats the file as old. The run is then damaged at once.

A `damaged` run has these effects:

- It blocks writers, as a `started` run does.
- `firecube chunks runs list` lists it with the state `damaged` and a reason.
- The sweep `firecube chunks runs abandon --all-stale` never abandons it on age alone. The sweep lists it as skipped.
- `firecube chunks runs abandon --run-id` abandons it. If the run entry is a file or `run.json` is a directory, the command removes that file or directory first.
- A reader of the spans refuses a `damaged` run that has event segments. The refusal names the run and prints the `chunks runs abandon` command. The command exits 1.
- A reader of the spans leaves out a `damaged` run that has no event segments.

If a `damaged` run has event segments, it can have completed. The abandon needs
`--yes-i-really-mean-it`. The data stays in the store.

An abandoned run no longer counts as complete. A full replay of the WAL
therefore leaves out its spans. A compact cache that already holds the spans of
the run keeps them. They stay until a rebuild of the cache or removal of the
`compact/` directory. `firecube chunks compact rebuild` projects the completed
runs from the WAL into a new cache generation.

### Segment damage

Firecube judges segment damage only where it reads segments: replay, abandon and
compaction. `firecube chunks runs list` and the admission of a writer judge
`run.json` only. Segment damage has these causes:

- Its bytes are not UTF-8.
- A line does not parse as JSON.
- A line is JSON but not an object.
- An event does not carry the `schema_version` of the format, `"v2"` or `"v3"`.

A torn tail is a last line of a segment that has no trailing newline and does
not parse. A torn tail is not damage in two positions:

- The last segment of a run that is not terminal.
- An earlier segment, when every event in the later segments is a terminal event.

A torn tail in any other position is damage. A second torn tail in one run is
damage.

A reader that meets segment damage in a run refuses. The refusal names the run
and prints the `chunks runs abandon` command. The command exits 1.

### Producer record: `meta.producer`

A run records which software produced it. The record is the object
`meta.producer` in the `meta` of the WAL events listed below. It is not a key
of `run.json`. Firecube captures it once, when the run starts.

| Run kind | Events that carry `meta.producer` |
|---|---|
| Ingest | `run_started` and `run_failed` |
| Preallocate | `run_started`, `run_completed` and `run_failed` |

An ingest `run_completed` event does not carry it. No span event carries it.
No other run kind records it. A reader MUST treat an absent `meta.producer` as
unknown.

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | integer | `1` |
| `captured_at` | string | ISO 8601 UTC timestamp of the capture |
| `plugin` | object | The plugin that ran, see below |
| `source` | object | Where the plugin code came from, see below |
| `firecube` | object | `version`: the Firecube version string |
| `config` | object | The digest of the run configuration, see below |

The `plugin` object has these keys:

| Key | Type | Meaning |
|---|---|---|
| `name` | string | Registered plugin name |
| `distribution` | string or null | Name of the installed distribution that provides the plugin |
| `version` | string or null | Version of that distribution |
| `entry_point` | string or null | Value of the `firecube.plugins` entry point that loads the plugin |

The `source` object has these keys:

| Key | Type | Meaning |
|---|---|---|
| `kind` | string | `vcs`, `editable`, `wheel` or `unknown` |
| `commit` | string or null | Commit identifier |
| `requested_ref` | string or null | Branch, tag or commit that the installer requested |
| `dirty` | boolean or null | Whether the working tree has uncommitted changes |
| `evidence` | array of strings | The facts that Firecube read to decide the other keys |

The four values of `source.kind` mean:

- `vcs`: the distribution was installed from a version-control URL. `commit` is the installed commit. `dirty` is `false` when `commit` is set, else `null`.
- `editable`: the distribution is an editable install. `commit` and `dirty` come from Git in the source directory. Each is `null` if Git cannot answer.
- `wheel`: the distribution was installed from an archive or a built directory, or it has no `direct_url.json`. `commit` and `dirty` are `null`.
- `unknown`: Firecube found no distribution for the plugin. It is also the kind when the `direct_url.json` is unreadable, is not JSON, is not an object, or has no recognised source metadata. `commit` and `dirty` are `null`.

The `config` object has these keys:

| Key | Type | Meaning |
|---|---|---|
| `algorithm` | string | `"sha256"` |
| `digest` | string | Hash of the canonical JSON of the engine, template and plugin configuration |
| `canonicalization` | string | `"firecube-config-json-v1"` |
| `excluded` | array of strings | Dotted paths of the values left out of the digest |

The digest leaves out each configuration field that has `repr=False`, each
free-form `x_*` key, and each value with no JSON form. Storage credentials are
not in the digest input.

A `null` value means unknown. It never means false or absent. A `dirty` of
`null` means that Firecube could not check the working tree. Firecube sets
`dirty` to `false` only when it has evidence.

### WAL events

The write-ahead log is the authoritative, append-only record of what happened
to the product. Events are JSON objects, one per line, in segment files
`events-00000.jsonl`, `events-00001.jsonl`, and so on under the run directory.
Segments are immutable once sealed. Every event carries this envelope:

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v3"` when written. A reader accepts `"v2"` and `"v3"`. |
| `event_id` | string | Unique event identifier |
| `event_type` | string | One of the event types below |
| `product` | string | Logical product name |
| `run_id` | string | Emitting run |
| `timestamp` | number | Unix timestamp (seconds) |
| `record` | object | Event-type-specific payload |
| `meta` | object | Optional; omitted when empty |

Only the version of the event envelope is `v3`. The `schema_version` of
`run.json` stays `"v2"`. The `schema_version` of a chunk record inside
`record` stays `"v2"`.

Event types:

| `event_type` | Emitted when |
|---|---|
| `run_started` | A run begins |
| `run_started_with_replacement` | A run begins and will replace existing chunks |
| `run_completed` | A run ends successfully |
| `run_failed` | A run ends with an error |
| `run_abandoned` | A stale run is marked abandoned |
| `span_committed` | A write span commits |
| `span_failed` | A write span fails |
| `span_noop` | A write span is skipped as already satisfied |
| `record_replaced` | A chunk record is replaced |
| `record_upsert` | A chunk record is inserted or updated |
| `replacement_committed` | A replacement transaction commits |
| `maintenance_started` | A maintenance operation begins |
| `maintenance_completed` | A maintenance operation ends successfully |
| `maintenance_failed` | A maintenance operation fails |
| `schema_verification` | A store schema check is recorded |
| `index_ensured` | A resolved index is written, matched, rebuilt, or refused |
| `slot_index_model_recorded` | A slot-index model record is first written |
| `slot_index_model_verified` | An existing slot-index model record is verified |
| `consolidated_time_coord` | A time-coordinate consolidation rewrites an array |

The `index_ensured` payload records `run_id`, `product`, `identity_hash`, the
sorted `axis_kinds` and `groups` of the declaration, an ISO 8601 `timestamp`,
and an `outcome` that is one of `created`, `matched_existing`,
`conflict_refused`, or `rebuilt`.

## Active-run markers

The marker files let a reader ask whether any run is unfinished without reading
every run record. The question is "is any run started or damaged?".

### Marker: `active/<name>`

A marker names a run that can be unfinished. `<name>` is the run id after three
changes, in this order:

1. `%` is written `%25`.
2. `/` is written `%2F`.
3. A leading `_` is written `%5F`.

No marker name therefore starts with `_`, and no marker name equals the store
mark. A reader MUST take the run id from the name by reversing the changes. The
marker is the JSON object `{"run_id": "<run id>"}`. It has no `schema_version`.
A writer replaces it atomically.

The writer that records the terminal state of a run removes the marker after
that record. The owner of the run does so when the run ends. The stale sweep and
`firecube chunks runs abandon --run-id` record the terminal state, so they
remove the marker the same way. A reader that only asks MUST NOT remove a
marker, because a run id can start again.

### Store mark: `active/_mark.json`

The file holds `{"schema_version": "v2"}`. It states that every run directory
that is not terminal has a marker. A directory that holds no run yet counts.
The file lives in the marker prefix `active/`, apart from `product.json`. A
writer creates it only if it is absent. It never replaces it.

An older layout stored the mark in `.firecube/active.json`. Firecube neither
reads nor writes that file. A store that the older layout wrote has no
`active/_mark.json`, so it reads as unmarked once. The first writer of this
version upgrades it.

### Listing of `active/`

One listing of `.firecube/active/` answers two questions. The questions are
whether the store is marked and which runs are marked. A listing that holds the
mark is a marked store. A listing without the mark is an unmarked store. An
absent or emptied prefix reads as unmarked on every driver. The drivers differ
in how they report it:

- Local `fsspec` raises `FileNotFoundError` for a prefix that was never written. It lists an emptied prefix as empty.
- S3 through `fsspec` raises an error for both.
- `obstore` lists both as empty.

### Write order

A writer that starts a run takes these steps in this order:

1. Stamp the product label in `product.json`. A store that records another label refuses the writer.
2. If the listing of `active/` holds no mark, scan `runs/` once. Write a marker for each run that is started or damaged. Write one for each directory that holds no run yet. Then create `active/_mark.json`, last.
3. Write the marker of the run.
4. Create `schema.json` if it is absent.
5. Write `run.json` with the status `started`.
6. Write the events in segments.

If a run cannot be read in step 2, the writer creates no mark. A crash before
the mark leaves markers without the mark. That is an unmarked store, and the
next writer scans and upgrades it again. A writer that resumes a run that is not terminal skips steps
2 and 5.

A writer that ends a run takes these steps:

1. Write the last segment.
2. Replace `run.json` with the terminal status.
3. Remove the marker.

If the removal fails, the writer logs a warning and leaves the marker.

### Crash windows

A run of this version has its marker from before its first record until after
its terminal record. A crash therefore leaves one of these states:

| The crash falls | The store holds | The question |
|---|---|---|
| Between steps 3 and 5 | A marker and no run record | Reports no unfinished run for that marker |
| After step 5, before the terminal `run.json` | A marker and a `started` run | Reports the run as unfinished |
| After the terminal `run.json`, before the removal | A marker and a terminal run | Reads the run and skips it |

A crash never leaves a run that is not terminal without a marker. A writer
that is older than this version leaves no marker. See
[Stop the older writers](#stop-the-older-writers).

### The question

On a marked store, the question lists `active/` once and reads the `run.json`
of each listed marker. It answers from the marked runs that are not terminal.
It reads the directory of a run only when `run.json` is absent, empty or
damaged.

The question runs the full scan of `runs/` instead in these cases:

- The listing of `active/` does not hold the mark, so the store is unmarked.
- The listing of `active/` fails with an error other than an absent prefix.
- A marker name is no run id, or a marked run cannot be read.

The control directory `.firecube/` can be absent. The question then answers
that no run is unfinished. It writes nothing and never creates `.firecube/`.
The first write of a run marks the store.

These are design facts of the code, not measured numbers. On a marked store,
one request of the question costs one LIST of `.firecube/active/` and one GET of
`run.json` for each listed marker. When no marker is listed, the question reads
nothing under `runs/`. A reader reads an intact run record with one GET and no
HEAD. A record that is not intact can add requests. A listing of the run
directory follows a missing, empty or damaged `run.json`. A request for the
modification time of `run.json`, a HEAD on `obstore`, follows an empty one. A
damaged record can add requests for the modification times of its segments and
of the run directory. A `run.json` that the listing names but the first GET did
not find costs a second GET.

A writer that asks also repairs the store. After a full scan of an unmarked
store, it writes the missing markers and creates `active/_mark.json`. After a
fallback on a marked store, it writes the markers it found missing. A dry run
and a read-only command write nothing.

### Limits

The design has two limits:

- A marker stays when its writer dies after the terminal record and before the delete. Nothing removes it. Every later question then pays one read of the `run.json` of that run.
- A marker that someone deletes by hand from a marked store is not detected. The run is missing from the answer until a full scan runs.

### Stop the older writers

A writer from before this version writes no marker and no `v3` event. Two
writers that upgrade one store at the same time lose no run. Each upgrader
writes its markers before it tries to create `active/_mark.json`. Stop every
older writer before the first writer of this version starts.

### Restore

A restore of a ZIP archive or of an incremental ZIP chain copies neither the
store mark nor a marker. The runs that it copies carry no markers. The restore
removes `active/_mark.json` from its target, and keeps the marker of its own
run. The next writer of the restored store scans every run and marks the store.

A Tensogram restore removes `active/_mark.json`. It replays each run with archived
spans through the event writer, and a replayed run that is not terminal gets a marker. The next writer
scans every run and marks the store.

## Claims

A claim grants one owner exclusive write access to a write domain, identified
by the string `product:category:name`. The claim file name is the SHA-256 hex
digest of that identifier, so claim lookup never requires listing:
`claims/<sha256(product:category:name)>.json`.

| Key | Type | Meaning |
|---|---|---|
| `product` | string | Logical product name |
| `domain` | string | The `product:category:name` identifier |
| `owner_id` | string | Claim owner |
| `claim_path` | string | Absolute path of this claim file |
| `acquired_at` | number | Unix timestamp (seconds) |
| `last_heartbeat_at` | number | Refreshed by the owner while held |
| `heartbeat_interval_s` | number | Owner's refresh cadence |
| `stale_threshold_s` | number | Staleness cutoff, default 120 |
| `state` | string | `held` or `released` |
| `incarnation` | string | One id per acquisition |
| `revision` | string | One id per write of the record. It is not a Zarr metadata revision. |

A record without `state` reads as `held`.

Semantics:

- Every transition is a compare-and-swap. A changed or missing record makes it
  fail.
- Acquisition creates the claim file, or replaces a `released` record. If a
  `held` record exists, acquisition MUST fail with a claim conflict. It MUST
  NOT take over the claim, even a stale one.
- A heartbeat replaces its own `revision` id and never creates a record. Release
  deletes the file, or replaces it with a `released` record on S3. Listings
  treat a `released` record as absent.
- A claim is stale when `now - last_heartbeat_at > stale_threshold_s`. A
  crashed owner leaves a stale claim behind. Operators clear stale claims with
  `firecube chunks claims clear`, which refuses to clear fresh claims unless
  forced.
- Abandoning a run releases every claim whose owner id resolves to that run
  alone. The release applies to fresh and stale claims. The claim stays in
  place if its record changed after the claims were listed.
- An owner id resolves through its candidates: the id itself and each prefix
  that ends just before a `:`. The claim is released only if exactly one
  candidate is a recorded run, and that run is the abandoned one.
- A sweep of stale runs also releases the claims of a run that an earlier
  abandon already ended. A sweep that a crash interrupted therefore finishes
  its release when it runs again.
- The `firecube chunks runs abandon --all-stale` sweep releases a claim of a
  terminal run only if the claim is stale when re-read before the release.
  Its dry run reports the claims it would release and the claims it would leave.
- If the claims of the product cannot be listed, the abandon reports an error
  and does not report success. Run the abandon again to release the claims.
- A `held` record that the release left in place still blocks acquisition of
  its domain.
- `firecube chunks claims clear` keeps a record that changed after it read it,
  and exits 1.

### Exclusive maintenance claim

The domain `<product>:maintenance:exclusive` is the exclusive maintenance claim
of a product. It is a claim like any other, and the rules above apply to its
file. Its `owner_id` is the id of the maintenance run.

- A conforming writer MUST NOT write to the product while another owner holds
  this claim. A stale claim counts as held.
- A writer MUST refuse if it cannot read the claim file.
- The check reads the one claim file by name,
  `claims/<sha256(<product>:maintenance:exclusive)>.json`. It passes when the
  file is absent or when its `owner_id` is the id of the writer.
- A writer makes the check when it starts, when it takes its admission claim,
  and when it ensures the resolved index.
- The writer records a run start that the check refuses. The run has a
  `run_started` event and one `run_failed` event with the refusal text, and no
  other terminal event. If the failure record cannot be written, the run has no `run_failed`
  event.
- A Zarr metadata revision, a snapshot restore or a release repeats a stricter check before every
  document write. The check passes only while the claim file exists and its `owner_id` is
  the id of the writer. An absent claim fails the check, and the run stops.
- The commands `zarr multires` and `zarr consolidate-time-coord` make the check
  once, when they start. They take no claim and use the owner ids
  `multires-<uuid4 hex>` and `consolidate-<uuid4 hex>`.
- A maintenance operation that runs under its own exclusive claim records the id
  of the holder in the key `holder_run_id`. The key is in the `meta` object of
  the maintenance event record and in `maintenance.scope`.

See [Write Safety](../concepts/orchestration/write-safety.md) for how claims
coordinate concurrent writers.

## Compact cache

The compact cache is a projection of the WAL into one chunk record per line.
Readers use it to avoid a replay of every run's events. A rebuild writes
`compact/compact-<generation>.jsonl` with the records sorted by key. It then
writes the sibling `compact/compact-<generation>.meta.json`. Last, it updates
`compact/LATEST.json` to point at the new generation. `<generation>` is a
nanosecond timestamp, so generations sort chronologically.

`compact-<generation>.meta.json` and `compact/LATEST.json` both carry
`schema_version` (`"v2"`), `generation`, `completed_before` and `product`.
`completed_before` is a Unix timestamp. The cache folds in the runs that
completed before this instant. The pointer adds `snapshot_path` and
`snapshot_meta_path`. The meta file adds `created_at` and `records`, the line
count. The keys keep their `snapshot_` names. Their values name files under
`compact/`.

A local rebuild holds `compact/compact.lock` while it writes. A rebuild on an
object store takes no lock.

If the pointer is absent, a reader replays the WAL. A store that has only the
earlier layout therefore reads from the WAL. The compact cache is derived data.
An operator MAY delete the `compact/` directory at any time. A rebuild
creates the cache again from the WAL.

## Resolved Index: `index/current.json`

The resolved-index record is the durable form of an engine-resolved
[`IndexSpec`](parallelism.md#firecube.sdk.IndexSpec). It is written
once, after the first successful resolution, and verified against the plugin
declaration on every later run. Inspect it with `firecube zarr index show`;
regenerate it with `firecube zarr index rebuild`. The rendered API reference
for the record type is
[`ResolvedIndexRecord`](parallelism.md#firecube.sdk.ResolvedIndexRecord).

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v1"` |
| `recorded_at` | string | ISO 8601 UTC timestamp |
| `recorded_by_run_id` | string | Run that wrote the record |
| `identity_hash` | string | 64-character lowercase hex SHA-256, see below |
| `index` | object | The resolved-index payload |
| `items` | array | Present only for discovered axes: content-addressed item manifest, sorted by coordinate value |

### Identity hash

The identity hash content-addresses the resolved index. Canonical bytes are
the UTF-8 encoding of the payload serialized as JSON with sorted keys,
separators `(",", ":")`, and `ensure_ascii=false`.

- Without items: `identity_hash = sha256(canonical_bytes(index))`.
- With items: the hash covers `{"index": index, "items": items}` with items
  sorted by their per-item `identity_hash`, so the value is invariant under
  input order and changes whenever an item is added or removed.

The same hash is mirrored into the Zarr root attributes
`firecube_resolved_index` (the payload) and
`firecube_resolved_index_identity_hash`, so a store detached from its
control plane still carries its identity.

### Precedence rules

On every run, the engine compares three things: the control-plane record
(`index/current.json`), the mirrored attrs hash on the store, and the index
resolved from the current plugin declaration. The rules are exhaustive and
evaluated in this order:

| Row | Record | Attrs hash | Relation | Outcome |
|---|---|---|---|---|
| 1 | absent | absent | fresh store | write record and attrs, outcome `created` |
| 6 | present | any | record `schema_version` is not `v1` | refuse: manifest error |
| 2 | present | present | both match the declaration | outcome `matched_existing` |
| 3 | present | absent | record matches the declaration | re-mirror attrs, outcome `created` |
| 4 | absent | present | attrs without a record | refuse: manifest error |
| 5 | present | any | record disagrees with the declaration | refuse: resolved-index conflict |
| 7 | present | present | record matches, attrs disagree | refuse: manifest error |

Refusals surface as documented control-plane errors, never as silent
overwrites. Row 5 is the guard against pointing a changed declaration at an
existing store. Use the plugin that wrote the product, or a new target.
`firecube zarr index rebuild` does not change this row.

For row 4, restore `index/current.json`. Or remove the root attrs
`firecube_resolved_index_identity_hash` and `firecube_resolved_index`, then
run `firecube zarr index rebuild` with the plugin that wrote the data. For
row 7, remove the root attr `firecube_resolved_index_identity_hash`, then run
`firecube zarr index rebuild`. The command writes the attr again from the
record. `rebuild` refuses both states while the attrs remain.

## Slot Index: `slot_index/current.json`

Products using slot-index models carry a parallel record with the same
envelope discipline: `schema_version` (`"v1"`), `recorded_at`,
`recorded_by_run_id`, `identity_hash`, and `model`. The model's canonical
bytes cover `name`, `epoch`, `time_unit`, and the per-group axes (cadence and
mode) with sorted keys; the identity hash is the SHA-256 of those bytes and is
mirrored to store attributes the same way as the resolved index.

## Maintenance operations

A maintenance event carries the operation as a string in `record.maintenance.op`
and in `record.meta.op`. The accepted strings are `scrub`, `delete`,
`archive_create`, `archive_restore`, `zarr_metadata_revision`, `zarr_upgrade`,
`zarr_rechunk`, `adopt`, `release_create`, `zarr_metadata_consolidate` and
`snapshot_restore`. These operations have the run id prefixes below:

| `op` | Run id prefix |
|---|---|
| `archive_create` | `archive-create-` |
| `zarr_metadata_revision` | `zarr-metadata-revision-` |
| `zarr_upgrade` | `upgrade-` |
| `zarr_rechunk` | `rechunk-` |
| `adopt` | `adopt-` |
| `release_create` | `release-` |
| `zarr_metadata_consolidate` | `zarr-metadata-consolidate-` |
| `snapshot_restore` | `snapshot-restore-` |

The `maintenance_started` event of a run of these kinds holds the run keys in
the object `record.maintenance.scope`. The object `record.meta` repeats them.
The key `run_kind` is in both, and its value equals the `op`. The other keys
depend on the kind. A run adds keys to its later events as it learns them.

The key `kind` has two meanings. In `record.meta` and in `record.maintenance`
the value is always `maintenance`. A `kind` key inside `record.maintenance.scope`
is a key of the run kind. A reader MUST read the kind of a release at
`record.maintenance.scope.kind`. This table lists the keys of each run kind:

| `run_kind` | Other keys |
|---|---|
| `zarr_metadata_revision` | `step_id`, `distribution`, `version`, `ad_hoc`, `note`, `changed_keys`, `options_digest`, `journal`, `allow`, `outcome`, `before_snapshot`, `overrides`, `resumed_from` and, after the write, `documents_written` |
| `zarr_upgrade` | `journal`, `before_snapshot` and `resumed_from` |
| `zarr_rechunk` | `journal`, `source_uri`, `source_label`, `source_release`, `source_snapshot`, `guarantee`, `layout_digest` and `resumed_from` |
| `archive_create` | `source_product`, `target_archive`, `archive_format`, `group`, `start_date`, `end_date`, `variables`, `since`, `archive_started_at`, and, for a product, `snapshot`, `inventory`, `mode`, `chain_length`, `predecessor`, `archive_digest` and `file_size_bytes` |
| `release_create` | `version`, `note`, `kind`, `artifact`, `snapshot`, `inventory` and `outcome` |
| `snapshot_restore` | `snapshot`, `before_snapshot`, `documents`, `removed` and `documents_written` |
| `zarr_metadata_consolidate` | `documents` and, after the write, `documents_written` |

`journal` is the store-relative path of `plan.json`. `options_digest` is the
digest of the options of the Zarr metadata revision, as defined for the
[Zarr metadata revision journal](#zarr-metadata-revision-journal-runsrun_idplanjson). The value is `null`
for a run that an earlier Firecube release recorded.

The keys of a `zarr_metadata_revision` run mean:

- `ad_hoc` is `true` for a change made with `zarr metadata set`.
- `note` is the free text of `--note`, else `null`.
- `changed_keys` lists one `{"node_path", "key", "digest"}` object for each attribute that the run sets or removes. The `digest` is the digest of the written value, or `removed`. See [Value digest](#value-digest).
- `outcome` is `executed`, or `adopted` when the store already held the planned values.

The keys of an `archive_create` run mean:

- `snapshot` and `inventory` are the ids of the snapshot and the digest inventory that the run took.
- `mode` is `full` or `incremental`, else `null` for a Tensogram archive.
- `chain_length` counts the archives in the backup chain, this one included.
- `predecessor` is the URI of the archive that this archive extends, else `null`.
- `archive_digest` is `sha256:` followed by the hex digest of the archive file.

The keys of a `release_create` run mean:

- `kind`, read at `record.maintenance.scope.kind`, is `copied` or `pinned`.
- `artifact` is the URI of the artifact of a copied release, else `null`. The `maintenance_started` event holds it. It names the `--output` of the command.
- `outcome` is `created` or `resumed`. A release that is current already records no run.

A `release_create` run is recorded as started before its first write. A kill
therefore leaves a started record that names the artifact. A reader finds the
partial artifact through that record. The inventory of a release leaves out the
records of the release run itself. It also leaves out the marker of that run,
because the terminal record removes the marker.

A rerun of a `pinned` release checks its version pins before it makes the
release current. It refuses when a pinned version is lost. It refuses when the
versioning or the lifecycle of the bucket differs from the value that the
inventory records.

The keys of a `snapshot_restore` run mean:

- `snapshot` is the id of the snapshot that the run restores.
- `before_snapshot` is the id of the coherent snapshot that the run takes before it writes.
- `documents` and `removed` list the paths that the run plans to write and to remove.
- `documents_written` counts the documents that the run wrote or removed.

The keys that the run rewrote are not in the scope. They are in the
[snapshot restore journal](#snapshot-restore-journal-runsrun_idplanjson), which the
writer creates just before it records the run as completed.

## Metadata snapshots: `metadata/`

The directory `metadata/` holds four kinds of file. Every id is 64 lowercase hex
digits. A blob holds the exact bytes of one metadata document, with no envelope
and no `schema_version`. Manifests, records and `refs/latest.json` are canonical
JSON: sorted keys, no spaces, UTF-8. Each carries `schema_version` `"v1"`.

| Path | Content | Id |
|---|---|---|
| `blobs/sha256/<aa>/<hex>` | The bytes of one document, as read | `<hex>` is the SHA-256 of the bytes. `<aa>` is its first two digits. |
| `manifests/<hash>.json` | The list of the documents of one snapshot | `<hash>` is the SHA-256 of the file. |
| `records/<hash>.json` | One snapshot event | `<hash>` is the SHA-256 of the file. It is the snapshot id. |
| `refs/latest.json` | The newest snapshot | Not content-addressed. A writer replaces it in place. |

A reader MUST check that the bytes of a file hash to its id.

A writer MUST NOT rewrite a blob, a manifest or a record. A writer MUST NOT
delete one, because snapshots share these objects. A writer publishes a snapshot
in this order: the blobs, the manifest, the inventory if there is one, the
record, and last `refs/latest.json`.
A writer that stops before the last step leaves a valid record that
`refs/latest.json` does not name.

A manifest lists the Zarr node documents (`zarr.json`, `.zgroup`, `.zarray`,
`.zattrs`, `.zmetadata`) of every group and array. It also lists
`.firecube/schema.json`, `.firecube/index/current.json` and
`.firecube/slot_index/current.json`. A manifest lists no other path of
`.firecube/`.

A manifest has the key `documents`, an array sorted by `path`. Each entry has
these keys:

| Key | Type | Meaning |
|---|---|---|
| `path` | string | Store-relative path with `/` separators and no leading slash |
| `digest` | string | `sha256:` followed by the hex digest of the bytes. The hex digest names the blob. |
| `size` | integer | Length of the document in bytes |
| `kind` | string | `v3_group`, `v3_array`, `v3_unparsed`, `v2_group`, `v2_array`, `v2_attrs`, `v2_consolidated`, `firecube_schema`, `firecube_index` or `firecube_slot_index` |

A record has these keys:

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v1"` |
| `parent` | string or null | Id of the record that `refs/latest.json` named when the snapshot was taken |
| `manifest` | string | Id of the manifest |
| `run_id` | string or null | The owner of the exclusive maintenance claim for a `coherent` snapshot, else `null` |
| `trigger` | string | Why the snapshot was taken, for example `zarr-metadata-revision-before` |
| `taken_at` | number | Unix timestamp (seconds) at which the capture started |
| `consistency` | string | `coherent` or `observation` |
| `scope` | object | `included_kinds`: the sorted list of document kinds that the capture reads |
| `inventory` | string | Optional. Id of the digest inventory that the writer took with the snapshot. |

The key `inventory` is additive on `v1`. A record without it names no inventory.
A reader MUST treat a present value that is not a 64-digit lowercase hex id as a
corrupt record. The inventory file is in `releases/inventories/`, as described
under [Inventories](#inventories-releasesinventories).
A writer that takes an inventory with a snapshot captures the metadata documents,
takes the inventory and captures the documents again. It writes the inventory
and the record only if all three agree on the digests of the metadata documents.

A writer makes a `coherent` snapshot only while it holds the exclusive
maintenance claim. It reads the claim before and after the capture. If the owner
changed or the claim is gone, the writer refuses and writes nothing.

`refs/latest.json` has the keys `schema_version` and `snapshot`. The value of
`snapshot` is the id of the newest record.

## Releases: `releases/`

`releases/` holds one record per release version and one pointer.

The file name of a record is `<key>.json`. `<key>` is the version with these
changes, applied in this order:

1. `%` is written `%25`.
2. `/` is written `%2F`.
3. A leading `.` is written `%2E`.

The empty version has the key `%`. The record keeps the version verbatim in its
key `version`. A reader MUST take the version from the record, not from the file
name. A reader MUST refuse a record whose `version` encodes to another key.

A release record has these keys:

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v2"` |
| `version` | string | The release name, verbatim |
| `created_at` | number | Unix timestamp (seconds) |
| `kind` | string | `copied` or `pinned` |
| `snapshot` | string | Id of the coherent snapshot that the release names |
| `inventory` | string | Id of the inventory of the release |
| `artifact` | string or null | URI of the artifact of a `copied` release, `null` for a `pinned` release |
| `metadata_revisions` | array of objects | The Zarr metadata revisions that completed runs applied to the product, oldest first, see below |
| `note` | string or null | Free text given when the release was created |
| `created_by_run` | string | Id of the `release_create` run |

A reader MUST refuse a record with a missing key. A reader MUST refuse a record
whose `kind` is another value, a `copied` record with no artifact, and a `pinned`
record with an artifact. A reader MUST refuse a record with another
`schema_version`. A writer never changes the record of a release.

Each entry of `metadata_revisions` has exactly these string keys: `id`,
`distribution`, `version` and `run`. They name the Zarr metadata revision, the
distribution that shipped it, the version of that distribution and the id of the
run that applied it. An ad-hoc Zarr metadata revision has the distribution
`firecube` and the version `ad-hoc`.

A release writes no Zarr document of the product. It writes no root attribute,
and it writes no consolidated image. The root attributes `firecube_release` and
the release use of `firecube_last_modifier` do not exist.

A `copied` release keeps its objects in an artifact. The artifact is a ZIP
archive on a local file system or a plain Zarr store on a local file system or
an object store. The artifact URI is in the key `artifact`. The inventory of a
copied release has the kind `digest`. The artifact holds these entries and no
other:

- Every object of the inventory.
- The release record `.firecube/releases/<key>.json`.
- The inventory file `.firecube/releases/inventories/<hash>.json`.
- A `.firecube/releases/refs/current.json` that names the release.
- For a ZIP archive only, the marker `firecube-archive.json`.

A document in the list replaces the object of the inventory with the same key.
Opening or restoring the artifact therefore shows its own release as current.

The check of a release (`release verify`) reports the key `objects`. The key
holds `kind` and `holds` for every release. A field with no value is left out.
When Firecube can read the ZIP artifact of a copied release, the key holds
`archive`, `lost`, `checked` and `checked_count` too. It adds the key lists
`lost_keys`, `changed_keys` and `added_keys` when they are not empty.

If the ZIP file is missing, the key holds only `kind`, `holds` (`false`) and
`archive` (`missing`). If the ZIP file is malformed, the key holds only
`kind`, `holds` (`false`) and `archive` (`changed`). The check of a copied ZIP
release has no field for a backup chain. For a `pinned` release the key
also holds `versioning`, `lifecycle` and `inventory`.

A `pinned` release keeps no bytes. Its inventory has the kind `s3-versions`. The
inventory records the version of each object, which the bucket must keep.

The marker `firecube-archive.json` of a ZIP archive is a JSON object with exactly
these eight keys. A reader MUST refuse a marker with a missing key or an extra key:

| Key | Type | Null for a full backup | Meaning |
|---|---|---|---|
| `version` | string | No | Version of the release that the archive retains, or the id of the `archive_create` run that wrote it. It is not empty. |
| `mode` | string | No | `full` or `incremental`. A release archive is `full`. |
| `previous_release` | string or null | Yes, required | Version of the release whose archive this archive extends. An incremental backup needs a non-empty string. |
| `previous_backup_uri` | string or null | Yes, required | The URI of the archive that this archive extends. An incremental backup needs a non-empty string. |
| `previous_backup_digest` | string or null | Yes, required | The `sha256:` digest of the archive that this archive extends, in the form `sha256:` and 64 lowercase hex digits. An incremental backup needs this form. |
| `inventory` | string | No | Id of the inventory that lists the objects of the archive. It has 64 lowercase hex digits. |
| `metadata_manifest` | string | No | Id of the manifest of the snapshot that the archive names. It has 64 lowercase hex digits. |
| `deleted_keys` | array of strings | No, the array is empty | Keys of the previous inventory that the current inventory no longer lists. The keys are unique. |

A full backup has `null` in the three `previous_*` keys and an empty `deleted_keys`
array. A key in `deleted_keys` must not be empty or absolute. It must not hold a
backslash or a character from U+0000 to U+001F or U+007F. It must not have an empty, `.` or `..` segment.
It must not name a file below `.firecube/claims/` or the entry `firecube-archive.json`.

A full archive holds every object of its inventory. An incremental archive holds
each object that is new or whose digest differs from the inventory of its
predecessor. It also holds every Zarr metadata document (`zarr.json`, `.zgroup`,
`.zarray`, `.zattrs`, `.zmetadata`), whatever its digest. The deleted keys are in
the marker, not in a record of the control plane.

The pointer `refs/current.json` has the keys `schema_version` and `version`.
The value of `schema_version` is `"v2"`. The value of `version` is the version of
the current release.

A writer MUST NOT rewrite or delete a release record. A writer publishes a
release in this order:

1. The coherent snapshot.
2. The inventory.
3. The artifact, only for a `copied` release. The writer checks it against the inventory.
4. The record.
5. The pointer `refs/current.json`.

A record that `refs/current.json` does not name is an earlier release or a
release whose publication did not finish. An inventory or an artifact that no
record names is the leftover of a release whose publication did not finish. A
leftover inventory is harmless. A hard exit between steps 3 and 4 can leave an
artifact that no record names. A release run refuses an output location that
holds an object already.

### Inventories: `releases/inventories/`

An inventory lists the objects of the product at one cut. A release, an archive
create run and a `snapshot take --inventory` run each write one. The file name
is `<hash>.json`. `<hash>` is the SHA-256 hex digest of the file. A release
record, a snapshot record and the marker of an archive name it. The file is
canonical JSON: sorted keys, no spaces, UTF-8. A writer MUST NOT rewrite or
delete an inventory. A reader MUST check that the bytes of the file hash to its
name.

An inventory has these keys:

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v1"` |
| `kind` | string | `digest` for a copied release, an archive and a snapshot. `s3-versions` for a pinned release. |
| `objects` | array | One entry for each object, sorted by `key`, without a repeated key |
| `bucket_versioning` | string | Only for `s3-versions`: the versioning state of the bucket, always `enabled` |
| `lifecycle` | object or string | Only for `s3-versions`: the lifecycle rules of the bucket, `{}` when it has none. A reader accepts `"unavailable"`, but Firecube writes no pinned inventory with it, because a lifecycle that cannot be read refuses the release |

Each entry of `objects` has these keys:

| Key | Type | Meaning |
|---|---|---|
| `key` | string | Path of the object relative to the product root, with `/` separators. It has no empty, `.` or `..` segment. |
| `size` | integer | Length of the object in bytes. A delete marker has the size 0. |
| `digest` | string | Only for `digest`: `sha256:` followed by the hex digest of the bytes |
| `version_id` | string | Only for `s3-versions`: the current version of the object |
| `etag` | string | Only for `s3-versions`: the ETag of that version, when the bucket reports one |
| `delete_marker` | boolean | Only for `s3-versions`, and only `true`: the current version of the key is a delete marker |

A `digest` inventory lists every object below the product root, including the
files below `.firecube/`. It leaves out `.firecube/claims/` and the temporary
objects of the writers of Firecube. An `s3-versions` inventory lists the current
version of each key under the same exclusions. A key whose current version is a
delete marker has an entry with `delete_marker` set.

The inventory records the product at the cut, before the run completes. The
writer publishes records after the cut. These include the release record, the new
current pointer and the completed state of the run. The artifact of a release
holds its own record, inventory file and current pointer, as described under
[Releases](#releases-releases). A restored backup chain reproduces the inventory.
It does not reproduce the completed live product. The inventory of the next
release includes the release record of the previous release.

A writer refuses a key that it cannot record literally and writes no inventory.
On a local product, the writer also refuses a regular file that the storage
driver does not list.
On `s3-versions` an object with no usable version id also stops the release.
Such an object was written before the bucket enabled versioning.

A writer of an `s3-versions` inventory also reads the lifecycle of the bucket,
and it refuses in two cases. It writes no inventory then.

- The lifecycle cannot be read. The refusal names the permission `s3:GetLifecycleConfiguration`.
- An enabled rule has `NoncurrentVersionExpiration`, and its prefix overlaps the prefix of the product. The refusal names the id of the rule.

A rule with a tag or size filter and no prefix overlaps every prefix.

No storage backend lists a prefix atomically. A write that lands between the
first and the last listed object makes the inventory incoherent. An inventory is
coherent only while the operator keeps every other writer of the product stopped.
The exclusive maintenance claim excludes the writers of Firecube and no other
process. Firecube does not enforce the stop.

## Archive create journal: `runs/<run_id>/plan.json`

A completed `archive_create` run of a product with a ZIP archive journals the
archive that it wrote. A later `archive create --since` reads the journal to
find the archive that its predecessor inventory belongs to. A writer creates the
file once, before it records the run as completed. The file is canonical JSON
with exactly these keys. It has no `schema_version`:

| Key | Type | Meaning |
|---|---|---|
| `kind` | string | `"archive-create"` |
| `snapshot` | string | Id of the snapshot that the run took |
| `inventory` | string | Id of the digest inventory that the run took |
| `archive` | string | The archive location, as the command received it |
| `digest` | string | `sha256:` followed by the hex digest of the archive file |
| `version` | string | The `version` of the archive marker, which is the id of the run |
| `mode` | string | `full` or `incremental` |
| `chain_length` | integer | Number of archives in the backup chain, this one included. A full archive has the length 1. |
| `predecessor` | string or null | URI of the archive that this archive extends, `null` for a full archive |

The snapshot of an archive create run is `coherent` when a library caller names
the holder of the exclusive maintenance claim. Else it is an `observation`. The
trigger is `archive-create`. A Tensogram archive and an archive of a plain Zarr
store have no journal.

## Zarr metadata revision journal: `runs/<run_id>/plan.json`

A writer creates the journal once, before the run writes to the store. A writer
MUST NOT change it afterwards. The file is canonical JSON with these keys:

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v1"` |
| `plan_kind` | string | `"metadata"` |
| `run_id` | string | Id of the run, equal to the directory name |
| `step` | object | `id`, `distribution`, `version` and `options_digest` of the Zarr metadata revision |
| `outcome` | string | `executed`, or `adopted` when the store already holds the planned values |
| `before_snapshot` | string | Id of the coherent snapshot that the plan was made against |
| `ad_hoc` | boolean | `true` for a change made with `zarr metadata set` |
| `note` | string or null | The free text of `--note` |
| `changed_keys` | array of objects | One `{"node_path", "key", "digest"}` object for each attribute that the run sets or removes. The `digest` is defined under [Value digest](#value-digest). |
| `resumed_from` | string or null | Id of the failed run whose plan this run carries on |
| `overrides` | array of objects | One `{"node_path", "key", "class"}` object for each attribute of class `interpretation` or `unknown` that the run was allowed to change |
| `documents` | array of objects | The planned documents in write order, the root consolidated image last |

The key `step.options_digest` is `sha256:` followed by the hex SHA-256 of the
canonical JSON of the options object that the Zarr metadata revision receives.
A run from an earlier Firecube release has `null` or no such key, and its
digest is unknown. A reader MUST treat an unknown digest as equal to any digest.
Firecube identifies an applied Zarr metadata revision by these rules:

- The metadata revision counts as applied when the latest completed run has the same id,
  distribution version and `options_digest`. The planned documents of that run
  must still be in the store. A new request then writes nothing.
- A request with another `options_digest` is a new run. The latest completed
  run decides.
- An unfinished or failed run of the metadata revision resumes under its own run id when the
  request has the same `options_digest`. Firecube refuses a request with another
  digest.

Each entry of `documents` has these keys:

| Key | Type | Meaning |
|---|---|---|
| `path` | string | Store-relative path of the document |
| `before` | string or null | `sha256:` digest of the document before the run, `null` when it did not exist |
| `after` | string | `sha256:` digest of the planned bytes |
| `image` | boolean | `true` for the root consolidated image |

The planned bytes are not in the file. A writer stores each planned document as
a blob under `metadata/blobs/`, named by its `after` digest, before it creates
`plan.json`. An entry whose `before` equals its `after` adds no blob, because
the before-snapshot already holds the bytes.

### Undone Zarr metadata revisions

A completed `snapshot_restore` run can put back a value that a completed Zarr
metadata revision wrote. Firecube then counts the metadata revision as undone.
A reader decides this from the keys of the runs, by these rules:

1. Each key is a pair of `node_path` and `key`. Its writes are the completed `zarr_metadata_revision` runs that list it in `changed_keys`. They are also the completed `snapshot_restore` runs that list it in `rewritten_keys`.
2. The latest write of a key decides. The order is the start time of the run, by the wall clock.
3. A completed metadata revision is undone when, for any of its keys, the latest write is a restore. The `digest` of that restore must differ from the `digest` of the metadata revision.
4. A restore that writes back the `digest` of the metadata revision leaves it applied.
5. A run that is not completed is not a write.

Only `zarr metadata apply` and `zarr metadata list` read the undone state.
`zarr metadata apply` counts an undone metadata revision as not applied, so it
applies the metadata revision again. `zarr metadata list` marks it as undone.
The `depends_on` check, the release records and ingest do not read it.

A `changed_keys` entry without a `digest` makes the journal unreadable.
Firecube refuses it. A restore journal without a `digest` is refused the same
way. Firecube reads no earlier form of these journals.

## Snapshot restore journal: `runs/<run_id>/plan.json`

A completed `snapshot_restore` run journals the attribute keys that it rewrote.
The run id starts with `snapshot-restore-`. The writer creates the file once,
just before it records the run as completed. A restore that does not complete
leaves no journal that counts, because a reader skips the journal of a run that
is not completed. The file is canonical JSON with these keys:

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v1"` |
| `rewritten_keys` | array of objects | One `{"node_path", "key", "digest"}` object for each attribute whose value the snapshot holds differently from the live store |

The `digest` is the digest of the value that the restore writes, as defined
under [Value digest](#value-digest). A key that the snapshot lacks has the
digest `removed`. The array is sorted. It is empty when the restore changes no
attribute. The restore compares the attributes in the `zarr.json` and `.zattrs`
documents.

### Value digest

A `digest` in `changed_keys` and in `rewritten_keys` is `sha256:` followed by the
hex SHA-256 of the canonical JSON of the value. The canonical JSON has sorted
keys and the separators `,` and `:`. Two objects with the same members in another
order have the same digest. A `NaN` equals a `NaN`. A boolean differs from an
integer. A key that a write removes has the digest `removed`, which no value
shares.

## Rechunk completeness record: `runs/rechunked-<uuid>/plan.json`

A `zarr rechunk` run `rechunk-<uuid>` journals its plan at
`runs/rechunk-<uuid>/plan.json`. The journals of `rechunk-` and `upgrade-` runs
have keys of their own, which this page does not specify. After the copy equals
its source, the run writes the completeness record to the slot
`runs/rechunked-<uuid>/plan.json`, last of all its writes. The file is canonical
JSON with these keys:

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v1"` |
| `kind` | string | `"zarr-rechunk-complete"` |
| `record_id` | string | `rechunked-<uuid>`, equal to the directory name |
| `run_id` | string | Id of the run, `rechunk-<uuid>` |
| `layout_digest` | string | The `sha256:` digest of the resolved layout of the run |
| `source` | object | `uri`, `label`, `release`, `snapshot` and `guarantee` of the source. `release` is the pinned release, or an empty string when a snapshot with an inventory pins the source. `guarantee` is `inventory` or `versions`. |
| `after_snapshot` | string | Id of the coherent snapshot taken after the copy, with the trigger `rechunk-after` |
| `documents` | object | The `sha256:` digest of each verified Zarr document of the target, by store-relative path |
| `zarr_format` | integer | Present only for a v2 export, with the value `2` |

A record without `zarr_format` describes a v3 copy and reads as format 3. A
rechunk target is a valid source of a new rechunk only while all of these hold:

- The record is whole and every key equals what the journal of its run holds.
  The `zarr_format` of the record, `3` when absent, MUST equal the format that
  the journal of the run plans.
- The after snapshot exists and names the run and the trigger `rechunk-after`.
- The digests in `documents` equal the digests of the Zarr documents that the
  target holds now.

A target that fails one of these conditions is not a finished copy, and Firecube
refuses it as a source.

## Reserved root attributes

Firecube reserves six attribute names on the root group of a product. A plugin
MUST NOT declare them as root-group attributes.

| Attribute | Written by |
|---|---|
| `firecube_resolved_index` | Index resolution |
| `firecube_resolved_index_identity_hash` | Index resolution |
| `firecube_slot_index_model` | Slot-index recording |
| `firecube_slot_index_model_identity_hash` | Slot-index recording |
| `firecube_last_modifier` | Zarr metadata revision runs |
| `firecube_release` | Nothing |

`firecube_last_modifier` is an object. The key `operation` is
`zarr_metadata_revision`. The key `at` is an ISO 8601 timestamp. The other keys
are `run_id`, `step_id`, `distribution` and `version`. The attribute is a stamp
of the last Zarr metadata revision run.

No Firecube command writes `firecube_release`. A release writes no root
attribute. A snapshot restore writes no `firecube_last_modifier`. The restore
rebuilds a consolidated image of the root `zarr.json` if the image of the
snapshot is stale. In that case the root document differs from the snapshot in
the image. The name stays reserved, and a plugin MUST NOT declare it.

## Reserved Zarr array attributes

Firecube stamps a small set of reserved attribute names on the arrays it
manages, including the write-once static-array marker
`firecube_static_written`. The authoritative list and the guard helper are in
[Core Utilities](core-utilities.md#reserved-array-attributes). Plugins MUST
NOT write these names.

## Co-location

`.firecube/` and the readable data store are one product. When copying or
moving a product manually, the control plane MUST move with the data for
inspection, resume, recovery, and cleanup to keep working. Firecube's archive
and restore commands preserve it automatically.

## Versioning

This specification is versioned by the `schema_version` fields above, and
each documented file names its version explicitly. The compatibility rule:

- Within a version, readers MUST ignore keys they do not recognize; keys MAY
  be added without a version change, and documented keys keep their meaning.
- A change that would break a conforming reader (removing a key, changing a
  type or the canonical-bytes rule) increments the `schema_version` of the
  affected document.
- The move of the cache to `compact/`, the key `meta.producer` and the
  exclusive maintenance claim change no `schema_version`. The new keys are
  additive. The compact cache is derived data, and a reader that finds no
  pointer replays the WAL.
- The directories `metadata/` and `releases/` and the file `plan.json` change
  no `schema_version` of an earlier document. The maintenance operations
  `zarr_metadata_revision`, `zarr_upgrade`, `zarr_rechunk`, `adopt`,
  `release_create`, `zarr_metadata_consolidate` and `snapshot_restore` change
  none either. Each new document starts at `v1`.
- The directory `releases/inventories/` changes no `schema_version`. An
  inventory starts at `v1`. The key `inventory` of a snapshot record is
  additive, and a record without it stays valid.
- The release record and the release ref are `v2`. A reader that supports `v2`
  refuses a `v1` release record.
- The key `zarr_format` of the completeness record and the key
  `step.options_digest` of the Zarr metadata revision journal are additive.
- The key `digest` of each `changed_keys` entry and the snapshot restore
  journal are not additive. Firecube refuses a Zarr metadata revision journal
  whose `changed_keys` entry has no `digest`. It refuses a snapshot restore
  journal whose `rewritten_keys` entry has none, and one whose `schema_version`
  is not `"v1"`. No reader accepts the earlier form.
- A reader MUST refuse a snapshot, release, inventory or journal document whose
  `schema_version` it does not support.
- Firecube refuses to act on an `index/current.json` whose `schema_version`
  it does not support (precedence row 6) rather than guessing.

## See Also

- [Inspect a Product](../operations/chunk-manager/inspect.md): read these
  records with the CLI instead of by hand
- [Recover a Product](../operations/chunk-manager/recover.md): stale runs and
  claims
- [Resolved Index Operations](../operations/firecube-index.md): `show`,
  `verify`, and `rebuild`
- [Storage Concepts](../concepts/storage.md): staged and direct writes, and
  where the product root lives
