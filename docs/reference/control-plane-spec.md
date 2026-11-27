# Control-Plane Specification

This page specifies the on-disk format of the `.firecube/` control plane that
Firecube maintains next to every product it writes. It is a format
specification, not a guide: a reader with no Firecube installation can parse
`.firecube/` from this page alone. The key words MUST, MUST NOT, and MAY are
normative.

Each document type has its own format version. Every JSON document carries its
own `schema_version` field, with these exceptions. The archive create journal
carries no version field. The attempt marker, the ledger entry, the checkpoint
hint, the checkpoint manifest and the checkpoint block carry none either. The
layout version in `schema.json` covers these five.

| Surface | Version |
|---|---|
| Layout descriptor: `schema.json` | `"v3"`, with the layout `"ledger-v1"` |
| Run records | `"v2"` |
| WAL events | `v3` written, `v2` and `v3` read |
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
    schema.json                  Layout descriptor
    ledger/<shard>/<number>.json Ledger entry, one file per number
    checkpoint/_hint.json        Pointer to the newest checkpoint
    checkpoint/manifests/<shard>/<number>.json   Manifest of one checkpoint
    checkpoint/blocks/<family>/<block>/<version>-<digest>.json.gz   One version of one block
    attempts/<run>~<attempt>.json   Attempt marker, one file per attempt that has not ended
    runs/<run_id>/run.json       Run record, one directory per run
    runs/<run_id>/events-<attempt>-NNNNN.jsonl   WAL segments of one attempt, NNNNN from 00000
    runs/<run_id>/plan.json      Journal of a Zarr metadata revision run, an archive create run or a snapshot restore run
    runs/rechunked-<uuid>/plan.json    Completeness record of a rechunk run
    claims/<digest>.json         Write claims, one file per claimed write domain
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

Only the directories a product has used exist. A serial ingest without a
declared index has no `index/` directory. A product with no checkpoint has no
`checkpoint/` directory. A product with no snapshot has no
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

A store of the layout before the ledger also holds `active/` and `compact/`.
The first writer of this version removes both. See [Upgrade](#upgrade).

A local conditional write leaves the guard file `.firecube-claims.lock` in the
directory of its key. Firecube never removes or replaces a guard file. A reader
MUST ignore it.

## Atomicity

Writers publish every control-plane JSON document atomically. A reader that can
see a file MUST be able to parse it as complete JSON. Writers publish through
a temporary object followed by an atomic rename (local filesystems) or a
conditional put (object stores).

Some writes create a file and never replace it. Ledger entries,
`index/current.json`, `slot_index/current.json` and release records
fail when the file already exists. The journal `plan.json` fails too, unless the existing
file holds the same bytes.

Other files start as a create-if-absent and change later by compare-and-swap.
`schema.json` is one: only the upgrade replaces it. Attempt markers and claim
files are others. A writer replaces a checkpoint manifest only when the stored
one is damaged or has an older summary version.

A conditional write that an object store refuses with HTTP 409 counts as
refused, the same as HTTP 412. The fsspec driver and the obstore driver both
apply this. An unconditional part of a multipart upload is not a conditional
write, so a 409 on it is an error.

The blobs, manifests and records under `metadata/` are content-addressed. A
writer that finds one present leaves it as it is and does not fail. Two
snapshots of unchanged metadata share one manifest. Inventories under
`releases/inventories/` follow the same rule.

The blocks and manifests under `checkpoint/` follow the same rule. A block
version is named by the digest of its stored bytes. A manifest is created if
absent.

`run.json` is replaced atomically in place because peer processes read it while
the run is live. A writer replaces it only by compare-and-swap, and only while
it names the attempt of that writer. The pointers `metadata/refs/latest.json`,
`releases/refs/current.json` and `checkpoint/_hint.json` are replaced atomically
in place. The hint moves forward only, by compare-and-swap.

## `schema.json`

A writer creates it if absent, before any marker or run directory, when the
store is fresh. The upgrade replaces `v2` with `v3` by compare-and-swap.
No other writer rewrites it.

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v3"` |
| `layout` | string | `"ledger-v1"` |
| `created_at` | number | Unix timestamp (seconds) of first initialization |

A store written before the ledger holds `"schema_version": "v2"` and the layout
`"chunkmanager-v2"`. A v0.1.8 store can also hold neither key.

### Layout check

Every writing entry point reads `schema.json` before its first change to the
store. This covers the run writer, the maintenance run, the claim writer and
the writers of snapshots, journals, inventories and releases. The check has
these outcomes:

| `schema.json` | Outcome |
|---|---|
| `"v3"` with `"ledger-v1"` | The writer proceeds. |
| `"v2"`, or neither key | The writer upgrades the store, then proceeds. See [Upgrade](#upgrade). |
| Absent, and `runs/` holds a run | The writer upgrades the store, then proceeds. |
| Absent, and `runs/` holds no run | The store is fresh. The writer creates `schema.json` v3, then proceeds. |
| Any other layout or version | The writer refuses, changes nothing and exits with code 1. The message names the layout. |

A writer MUST read `schema.json` before it creates a marker, a run directory
or a claim. A writer MUST NOT write to a store whose layout it does not know.
A driver without conditional writes keeps the layout before the ledger and does
not upgrade. A dry run writes nothing and refuses an unknown layout the same
way. A question method reads `schema.json` once for each manager. It answers by
a full scan of `runs/` on a store written before the ledger.

## Run Records

Each run owns the directory `runs/<run_id>/`. Its `run.json` is the run's
resume record. It follows the ledger entry of the run and holds information only.

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | `"v2"` |
| `product` | string | Logical product name |
| `run_id` | string | Run identifier, equals the directory name |
| `attempt` | string | Present in the ledger layout: the attempt that owns the record |
| `ledger_number` | integer | Present once the entry that ends the run is numbered. The reader reports the number of the entry that decides the run as `RunInfo.ledger_number`, and `None` when no entry decides it. |
| `status` | string | Run status. It follows the ledger entry that takes effect, see [Run states](#run-states). |
| `parts` | integer | Number of sealed WAL segments |
| `events` | integer | Total WAL events written so far |
| `started_at` | number | Unix timestamp (seconds) |
| `updated_at` | number | Unix timestamp of the last write of the record |
| `run_uri` | string | Absolute URI of the run directory |
| `run_stale_threshold_s` | integer | Seconds after which a silent run counts as stale. In the ledger layout this value is information only. |
| `error` | string | Present only on failure |
| `completed_at` | number | Present only after completion |
| `slot_range` | array | Present only for slot-range parallel runs: `[start, end)` |
| `slot_group` | string | Present only for slot-range parallel runs |

In the ledger layout, the heartbeat of the attempt marker decides whether a
run is stale. See [Attempt markers](#attempt-markers). A run record written
before the ledger is stale when `updated_at` is older than
`run_stale_threshold_s`. See
[Recover a Product](../operations/chunk-manager/recover.md).

### Run states

A run directory under `runs/` is in exactly one state. In the ledger layout, a
reader derives the state from the ledger entry that takes effect for the
attempt that `run.json` names. Without such an entry, the reader derives it
from `run.json` and from the listing of the directory.

| State | Terminal | Meaning |
|---|---|---|
| `complete` | Yes | The run finished. |
| `failed` | Yes | The run ended with an error. |
| `abandoned` | Yes | An operator or a sweep ended the run. |
| `started` | No | The run began and has no terminal status. |
| `damaged` | No | `run.json` cannot be read as a valid record. |

In the normal lifecycle, a run never leaves a terminal state. A reader MUST
take the terminal status from the ledger entry that takes effect. A `run.json`
that records a completion with no entry that takes effect does not make the run
complete. The reader then reads the run as `started`. A reader MUST NOT read the
terminal status from the WAL segments. A store written before the ledger has no
entry. A reader of such a store MUST read the terminal status from the key
`status` of `run.json`.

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

An abandon of a run that already completed changes nothing. It writes no ledger
entry, leaves the status `complete` and exits with code 0. This holds when the
`run.json` of the run is readable and one of its segments is not. Such a run has
no recovery path, and readers of its spans still refuse it. The maintainer has
not yet decided its recovery.

An abandoned run no longer counts as complete. The fold of the ledger
therefore leaves out its spans. A checkpoint applies the same fold, so it
holds none of them. See [Checkpoint](#checkpoint).

### Segment damage

Firecube judges segment damage only where it reads segments: replay, abandon and
the fold of a checkpoint. `firecube chunks runs list` and the admission of a writer judge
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
and prints the `chunks runs abandon` command. The command exits 1. For a run
that completed, the printed command does not repair the run. See the exception
under [Run states](#run-states).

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
`events-<attempt>-00000.jsonl`, `events-<attempt>-00001.jsonl`, and so on under
the run directory. Segments are immutable once sealed. A writer creates each
segment if absent, so no writer overwrites a segment of another attempt. A
reader MUST also accept the names `events-NNNNN.jsonl` of runs written before
the ledger. Every event carries this envelope:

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

## Attempt markers

An attempt is one execution of a run. A restart under the same run id is a new
attempt. Each attempt that has not ended owns one marker under `attempts/`. A
reader lists the markers to find the runs that are not finished. The listing
does not grow with the number of runs that ever started.

### Marker: `attempts/<run>~<attempt>.json`

The file name joins two parts with a `~`. `<run>` is the run id as one path
segment. Firecube percent-encodes the run id, and writes each `~` in it as
`%7E`. `<attempt>` is the attempt id of 32 hexadecimal digits. A reader MUST
take the run id from the part before the last `~`, decoded. All markers are
flat names in one directory. One listing of `attempts/` returns every marker.

The marker is a JSON object with no `schema_version`:

| Key | Type | Meaning |
|---|---|---|
| `run_id` | string | The run of the attempt |
| `attempt` | string | The attempt id |
| `hb` | number | Unix timestamp (seconds) of the last heartbeat |
| `seen` | integer or null | The ledger head that the attempt saw before it numbered its entry. It is `null` before that. |
| `op` | string or null | The token of the entry that the attempt numbers. It is `null` before that. |
| `tomb` | boolean | `true` when the attempt is abandoned |
| `done` | integer | Present only when the entry took effect and `run.json` still lags. The value is the number of that entry. |

A writer creates a marker if absent. A writer replaces it only by
compare-and-swap.

### Heartbeat

The attempt renews `hb` every 30 seconds. One thread of the attempt does this,
from the creation of the marker until the attempt exits. The thread does not
depend on claims. A marker is stale 120 seconds after its `hb`. The renewal
keeps `tomb`, `seen` and `op`. A refused renewal is read back and tried again.
Only a read-back that shows `tomb` set, or the marker gone, ends the heartbeat
thread. The attempt then stops writing. An attempt that finds a tombstone when
it completes exits with code 1.

### Crash windows

A run has its marker from before its first record until after its terminal
record. A crash therefore leaves one of these states:

| The crash falls | The store holds | The effect |
|---|---|---|
| After the marker, before `run.json` | A marker and no run record | The run is unfinished. The stale sweep abandons it. |
| After `run.json`, before the entry | A marker and a `started` run | The run is unfinished. The stale sweep abandons it. |
| After the entry, before the marker holds `done` | An entry that takes effect, a marker and a `started` run | The run is complete. Only the stale sweep writes `run.json` and removes the marker. |
| After the entry and `done`, before `run.json` | An entry that takes effect, a marker with `done` and a `started` run | The run is complete. The next writer writes `run.json`. The marker stays until the stale sweep removes it. |
| After `run.json`, before the marker removal | A marker and a terminal run | The run is complete. Only the stale sweep removes the marker. |
| After the marker removal, before the claim release | A claim and no marker | The claim goes stale. See [Claims](#claims). |

A crash MAY leave a false refusal. A crash never leaves a missed conflict.

### The question

A reader that asks whether any run is unfinished lists `attempts/` once and
reads each marker. A store with no marker has no unfinished run. A store that
holds no ledger entry and no marker has no run. A store written before the
ledger answers by a full scan of `runs/`. A reader that only asks MUST NOT remove a
marker, because a run id can start again.

### Stop the older writers

A writer from before this version writes no attempt marker and no ledger
entry. Mixed versions are not compatible. An operator MUST stop every older
writer of a product before the first writer of this version writes to it. An
older writer refuses the event version `v3` that the upgrade writes into the
history. See [Upgrade](#upgrade).

## Ledger

The ledger is the ordered record of how each run ended and of each change to
the spans of the product. The entry that takes effect is the terminal
authority for a run. Entry numbers start at 1.

### Entry: `ledger/<shard>/<number>.json`

`<number>` is the entry number in 20 digits. `<shard>` is the number divided by
1000, rounded down, in 8 digits. A shard holds at most 1000 entries. One listing
of a shard therefore returns at most 1000 names on every driver. A writer takes a
number by create-if-absent. Firecube never rewrites an entry. An entry holds no
span record. It points to the run directory and names the segments that it puts
in effect.

An entry is a JSON object with no `schema_version`:

| Key | Type | Meaning |
|---|---|---|
| `n` | integer | The number of the entry, equal to the file name |
| `kind` | string | `complete`, `failed`, `abandon`, `delete`, `replace` or `maintenance` |
| `op` | string | The token of the writer. A writer reads back an entry with its own token as its own. |
| `run_id` | string | The run of the entry |
| `attempt` | string or null | The attempt of the entry. It is `null` for an entry of the upgrade that numbers a run of the old layout. |
| `seen` | integer or null | The ledger head that the writer saw before it created the entry |
| `base` | integer or null | The ledger position on which the entry was planned |
| `footprint` | object or null | The merged inclusive slot ranges of every span that the entry adds, replaces or trims, by group. The whole extent of each span counts. The value `null` means unknown. |
| `run` | object | `dir`, the run directory relative to `.firecube/`, and `segments`, the names of the segments that the entry puts in effect |
| `producer` | object or null | The producer record of the run, for a completion |
| `replans` | integer | How often the writer planned the entry again. It is information only. |
| `other` | boolean or null | Whether the segments hold a keyed record that is neither a run record nor a span. The value `null` means unknown. |

The kinds mean:

- `complete`: the run ended and its spans take effect.
- `failed`: the run ended with an error. The entry is terminal and puts no span in effect. The spans that the run wrote stay visible to the questions about failed runs.
- `abandon`: the attempt was abandoned. The entry is terminal and has no effect on spans.
- `delete`: a delete removed spans. The run counts as complete.
- `replace`: a replacement changed spans. The run counts as complete.
- `maintenance`: a maintenance run ended. The run counts as complete.

A writer builds the token as `<kind>:<attempt>`. The entries of the upgrade
use `upgrade:<run id>`. The fence entry uses `upgrade-fence`. One exception
applies to the abandon of the legacy attempt of an upgraded run. Every upgraded
run shares the legacy attempt. That abandon therefore uses the token
`abandon:<attempt>:<run id>`. The abandons of two different upgraded runs have different tokens.
Every other kind keeps the token `<kind>:<attempt>`.

### Fold

A reader applies the entries in number order. The first terminal entry of an
attempt wins. A later terminal entry of the same attempt is void. A terminal
entry of any kind is void when its `seen` is not `null` and its number is more
than 1000 above `seen`. The winning
entry decides the state of the attempt. The head of the ledger is the highest
number before the first gap.

### Ledger rules

1. A writer MUST take a number by create-if-absent. A refusal with HTTP 412 or HTTP 409 means that another entry took the number.
2. A run is complete if and only if its completion entry exists and takes effect in the fold. `run.json` follows the entry and holds information only.
3. A run starts in this order: `schema.json`, marker, `run.json`, first segment. A run ends in this order: ledger entry, `run.json`, marker removal, claim release. A crash between two steps MAY leave a false refusal. It MUST NOT leave a missed conflict.
4. Each attempt MUST own one marker. A restart under a run id MUST first abandon the attempt that the marker of that run names. This includes the legacy attempt of a run that the upgrade carried over. A restart of such a run abandons that legacy attempt first.
5. An abandon of one attempt MUST tombstone the marker of that attempt by compare-and-swap. Then it MUST number an abandon entry. The first terminal entry of an attempt wins. An abandon has no effect on spans. Three API boundaries apply. The sweep step that settles one attempt numbers nothing when the marker is gone. The abandon of one run by `--run-id` numbers an abandon when the attempt has no winning entry, even if no marker exists. The abandon of a damaged run tombstones every marker that it lists for the run.
6. A completion MUST write `seen` and `op` into its marker by compare-and-swap. It MUST check that the marker is not a tombstone. Only then does it create its entry. A terminal entry of any kind is void when its `seen` is not `null` and its number is more than 1000 above `seen`.
7. After the create, the completer MUST read back whether its entry takes effect. If the entry is void, the completer MUST write `run.json` as `abandoned` and exit with code 1. The message names the abandon and the command to run again.
8. A marker stays until its own attempt exits or the stale sweep removes it. The sweep removes a marker only when its `hb` is stale and every claim of that attempt is retired. The maintenance admission refuses on every marker while it stays.
9. An entry that depends on earlier state MUST record `base` and its footprint. Before its create, and after every refused create, the writer reads every entry from `base + 1` to the candidate number. If one of them touches the read set, the writer plans the entry again. A writer plans an entry again at most 8 times. After that the low-level writer stops without its planned entry. The caller then records the failure. The removal API numbers a `failed` entry and passes the error on. A plain completion depends on no state and is never planned again.
10. A question MUST locate the blocks of every span that an entry touches from the footprint of that entry alone. A question reads no other block. An entry with the footprint `null` is read by every question.
11. Recovery MUST NOT complete a run for another process. Recovery of an attempt that has an `op` searches the entries `seen + 1` to `seen + 1000` for that token. If it finds the entry, the entry finishes the attempt. Otherwise recovery abandons the attempt.
12. Each create MUST carry a token. After an unknown outcome or a refusal, the writer reads the entry back. An entry with the own token is the own entry. After 5 failed reads, the writer stops with an error that says the outcome is unknown.
13. A reader MUST trust a block only if its digest matches the manifest. A reader MUST trust a manifest only if its digest matches the hint. If the hint or the manifest is damaged or missing, the reader uses the newest manifest that verifies. It searches only the manifest shard of the head and the shard before it. If neither holds a usable manifest, the reader replays the ledger. A reader MUST NOT rebuild a block. The next checkpoint writer rebuilds a damaged or missing block from its predecessor and the entries between. The rebuilt block MUST reproduce the recorded digest.
14. A block version is named by its digest. A manifest is created if absent. Two writers of one checkpoint therefore cannot damage it. A writer MAY repeat a block write or a hint swap after an unknown outcome.
15. The hint MUST move forward only. The writer that takes every 10th number attempts a checkpoint after its own commit. A writer that sees more than 20 entries after the hint reads the hint again. It attempts a checkpoint if the tail is still longer than 20. A failed attempt gives a warning, and the entry stands. No checkpoint is then guaranteed. No read path writes.
16. A question about a slice of one group MUST fold an entry whose footprint misses the slice without reading its run. An entry that can move a span that the question holds is the exception.
17. If a listing shows number N+1 and not N, the reader MUST list again. A gap that stays ends the tail there. The next writer creates at the number of that gap. Create-if-absent decides who takes it.
18. A reader MUST list the tail shard by shard, from the shard of the number after the checkpoint. No listing names an earlier shard.
19. The upgrade MUST number only runs of the old layout and its own fence run. It MUST read `schema.json` again before it numbers, and it MUST replace `schema.json` by compare-and-swap.
20. If the fast path cannot decide, the full replay MUST decide. A missing or damaged checkpoint MUST NOT mean that no conflict exists.
21. The heartbeat of an attempt is the `hb` of its marker. One thread of the attempt MUST renew it every 30 seconds from the creation of the marker to the exit. The marker is stale 120 seconds after `hb`. A refused renewal is read back. Only a tombstone or a missing marker ends the heartbeat.
22. A writer MUST write `run.json` only by compare-and-swap and only while it names the attempt of that writer. A restart takes `run.json` over after it abandoned the earlier attempt. The earlier attempt then stops. A process that learns that `run.json` names another attempt than its own MUST record nothing more for that run. Every later record for that run in that process is refused with `RunAlreadyTerminalError` and writes nothing. The refusal lasts until that process starts the run again.
23. An abandoner MUST read back whether its abandon took effect. A void abandon changes nothing more. It reports that the run completed first and exits with code 1.
24. Whoever removes a tombstoned marker MUST first make sure that its attempt has a terminal entry.
25. After the entry of a completion takes effect, an error in a later step MUST NOT record a failure. The command exits with code 0 and prints a warning that names the step. The next writer or the stale sweep finishes the step.
26. A run that is refused before its first payload write MUST take no ledger number. Its `run.json` records the failure and its marker is removed.
27. Markers MUST be flat names in one directory. The listing of `attempts/` therefore does not grow with the runs that ever started.

## Upgrade

A store written before the ledger holds `schema.json` `"v2"`, or no
`schema.json` beside a run. That layout keeps one marker file per unfinished run
in `active/<name>`, a store mark in `active/_mark.json` and a cache in
`compact/`. The first writer of this version upgrades the store. The upgrade
takes these steps in this order:

1. Scan `runs/` once. If a run cannot be read, write nothing and refuse.
2. Read `schema.json` again. If it names the ledger layout, another upgrader finished, and this one stops.
3. Number each ended run, in the order `(completed_at, run_id)`, with the token `upgrade:<run id>`. A complete run is numbered `complete`, a failed run `failed` and an abandoned run `abandon`. Skip a run whose `run.json` names an `attempt`. A refused create that carries the same token counts as done. A refused create that carries another token stops the upgrade.
4. Read `schema.json` again. Then create, if absent, a marker for each run that is started or damaged and has no terminal entry. The attempt id is 32 `f` digits. The `hb` is the `updated_at` of the run record.
5. Number the fence run with the token `upgrade-fence`, kind `maintenance`, once. The run id is `ledger-upgrade`. If a run of the old layout holds that name, the run id is `ledger-upgrade-<k>`. Here `<k>` is the lowest integer from 2 that no run holds. The fence run has a `v3` event and a `run.json` that names an attempt. It also records the slots that spans lost to overwrites in place. A create refused with the same token counts as done.
6. Write a checkpoint at the head. Remove every other manifest. Read back the manifest and the hint.
7. Read `schema.json` again. Then remove the markers and the mark under `active/`, then `compact/`. A directory that holds a guard file stays.
8. Replace `schema.json` by compare-and-swap. A refused swap means that another upgrader won, and counts as success.

Steps 5 and 6 run only if the store holds a run of the old layout. A failed
fold or block write in step 6 gives a warning. The upgrade then removes every
manifest, and readers replay the ledger. If the manifest at the head or the hint
names other bytes after the write, the upgrade fails and `schema.json` stays
`"v2"`.

A crash at any step leaves a store that the next writer upgrades again from
step 1. Each step is idempotent by its token or its key. Each upgrader that
starts before the swap pays one full scan of `runs/`. An older writer that reads
the history after step 5 refuses the event version `v3` of the fence run.

The first write after the upgrade costs at most 5R + 512 requests. R is the
number of runs of the old layout. The bound counts one scan, one directory
listing, the segment reads and one ledger entry create for each ended run. It
also counts up to 256 checkpoint bucket writes and a constant overhead. A moto
measurement at 1,000 old runs gave 5,430 requests on fsspec and 5,401 on
obstore. The store held 100 real ingests and 900 copies of the newest run
record. The second write cost 131 requests on fsspec and 113 on obstore.

A dry run and a read-only command do not upgrade the store. A maintenance run
upgrades the store only when it is no dry run.

## Restore and the layout

A restore makes the `schema.json` of its target match the archive. These rules
hold for a ZIP archive, an incremental ZIP chain and a Tensogram archive:

- The restore MUST hold the exclusive maintenance claim of the product while it writes.
- The restore MUST NOT copy an attempt marker, a key under `active/`, `schema.json`, a guard file or any key under `checkpoint/`.
- The restore keeps the attempt marker of its own run.
- A later writer folds a new checkpoint from the restored ledger when its commit meets the checkpoint rule.
- A ZIP restore copies the payload first, then the other control files, then the ledger entries. It copies the entries from the highest number down, and entry 1 last. An incremental chain restore does the same over the final map of its keys. A killed restore leaves data without coverage. It never leaves coverage without data.
- A ZIP restore refuses an archive whose ledger is damaged. It refuses a checkpoint key with no ledger entry, an entry outside its shard, and a manifest number above the first gap of the ledger. It refuses before it writes. A dry run refuses the same way.
- An ingest that starts during the restore is refused and takes no ledger number.

An archive that holds `ledger/` sets `schema.json` to `"v3"`. An archive taken
before the ledger holds no `ledger/`. The restore then writes `schema.json`
`"v2"`, runs the upgrade over the restored runs under its claim, and completes
its own run as a ledger writer. If the upgrade inside the restore fails, the
target keeps the layout before the ledger. The restore records its own failure
without a ledger number. One exception exists. If that record also fails, the
error is suppressed and the run context numbers the failure. The store then
holds a foreign `failed` entry, and the next upgrade stops at it. This fails
closed, and no automatic recovery exists. A Tensogram restore replays each run as a new attempt,
in the order of the ledger numbers of the archived runs. It numbers a run that
the archive records as not terminal as abandoned. A snapshot or an inventory
leaves out `schema.json`.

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
  event. The refused run takes no ledger number.
- A Zarr metadata revision, a snapshot restore or a release repeats a stricter check before every
  document write. The check passes only while the claim file exists and its `owner_id` is
  the id of the writer. An absent claim fails the check, and the run stops.
- The commands `zarr multires` and `zarr consolidate-time-coord` make the check
  once, when they start. They take no claim and use the owner ids
  `multires-<uuid4 hex>` and `consolidate-<uuid4 hex>`.
- A maintenance operation that runs under its own exclusive claim records the id
  of the holder in the key `holder_run_id`. The key is in the `meta` object of
  the maintenance event record and in `maintenance.scope`.

### Maintenance admission

A maintenance run checks the store before it takes its claims. The check reads
no listing of `claims/`. It takes these steps in this order:

1. List `attempts/` and read each marker. Every marker refuses the run, tombstoned or not, stale or not, whatever its `run.json` says. The markers of the admitting run and of its holder do not refuse.
2. List the top level of the product root, without `.firecube/`. Each name is a stored group. The root group is always read, under the spellings `""` and `"/"`.
3. Read by computed key the claims of the domains in the table below. The key is `claims/<sha256(domain id)>.json`.

The table holds these domains:

- `maintenance`: the exclusive claim, the claim of each maintenance operation, `delete_chunks` and `delete_spans`.
- `fresh_output:product`, `resolved_index:current` and `coord_materialization:all`.
- `zarr_schema_global:<group>:setup` and `zarr_append:<group>`, for each stored group.

The claim categories `zarr_region`, `parquet_path`, `zarr_append` and
`zarr_schema_global` are marker-covered. An attempt takes such a claim after its
run starts, so it holds a marker then. The manager creates the claim first. Then it
reads the marker. It does so only for a ledger writer that the same manager
caches and whose run id matches the owner of the claim. If that marker is a tombstone or gone,
the manager releases the claim and refuses. The claim exists from its creation to
that refusal. The accepted window never reaches the caller, so no payload write
follows it. The fence does not check a claim of another manager. It does not check
a claim made by hand. Inside this scope, the marker check in step 1 covers these
claims on a group that the store does not hold yet.

If the listing of `attempts/` fails, the admission fails. It does not fall back to
a scan of `runs/`. The check writes nothing. A refused run leaves the store as it
was.

The refusal begins with the text `Cannot run <operation> for product
<product>:`. It then names each blocking claim as `<domain> (owner=<owner>)`
and each run that holds a marker. For each claim it prints the command that
clears it, and the command that abandons the run that owns it. A run can have a
tombstoned, ended or stale marker. For that run it prints the stale
sweep `firecube chunks runs abandon --all-stale`. The sweep replaces the abandon
by run id.

### Stale sweep

The sweep `firecube chunks runs abandon --all-stale` works by marker in the
ledger layout. It follows these rules:

- A run whose markers are all fresh stays. If its `run.json` looks stale, the sweep reports it as skipped.
- The sweep never abandons a damaged run. It reports the run as skipped.
- The sweep tombstones a stale marker only while the `hb` of the marker still equals the stale `hb` that the sweep read. A marker that was renewed puts its run in the skipped list.
- The sweep skips a run whose exclusive maintenance claim is fresh.
- After the sweep tombstones every selected attempt, it lists the claims once more, with one fresh listing.
- The sweep removes a marker only when every claim of that attempt is retired. A claim that is fresh, changed or not retired keeps the marker. The sweep reports the claim as skipped.
- The sweep re-reads the marker before it removes it. A driver with compare-and-delete deletes against the version that it read. A driver without it removes the marker with a plain delete after the re-read. A change between that re-read and the delete is then not detected.
- Before it removes a tombstoned marker, the sweep makes sure that the attempt has a terminal entry.
- A dry run writes nothing and reports what the sweep would do.
- The sweep classifies each run from the marker listing that it captured at its start. The sweep lists a run as skipped fresh when that listing holds a live marker of a newer attempt of the run. The `abandoned` list holds the runs for which that listing holds no live attempt after the sweep settles the stale ones. A restart after the capture is not in that listing. Such a run can therefore appear in `abandoned` while its new attempt runs.

### Delete admission

The commands `chunks delete`, `chunks delete-span` and the scrub admit like a
maintenance run. Each marker refuses. The admission lists the root once and reads
the claims by computed key. It does not list `claims/`. The command then takes its
own claims. If a holder run is named, that run MUST own the exclusive
maintenance claim.

A delete whose payload removal fails records nothing. This holds for its
target and for its collateral spans. Only a delete whose payload change
succeeded is numbered. It numbers one entry for the removal run and one for its
maintenance run. A collateral span keeps the slots outside the removed chunks.
The delete replaces a collateral span whole only when all its slots were in
removed chunks.

See [Write Safety](../concepts/orchestration/write-safety.md) for how claims
coordinate concurrent writers.

## Checkpoint

The checkpoint is the fold of the ledger entries 1 to N, stored in blocks. A
reader starts from the checkpoint and reads only the entries after it. The
checkpoint is derived data. The ledger decides every answer. A reader that finds
no usable checkpoint replays the ledger.

### Hint: `checkpoint/_hint.json`

The hint names the newest checkpoint. It is a JSON object with these keys:

| Key | Type | Meaning |
|---|---|---|
| `N` | integer | The number of the checkpoint |
| `manifest` | string | The manifest of that checkpoint, relative to `.firecube/` |
| `sha256` | string | The SHA-256 hex digest of the stored bytes of the manifest |
| `written_at` | number | Unix timestamp (seconds) of the write |

A hint counts only while the ledger holds its entry N.

### Manifest: `checkpoint/manifests/<shard>/<N>.json`

`<N>` is the checkpoint number in 20 digits. `<shard>` is `N` divided by 10000,
rounded down, in 8 digits. A writer creates the manifest if absent. Its bytes
follow from the ledger alone. A listed span is a span whose status is neither
`replaced` nor `deleted`. The manifest has these keys:

| Key | Type | Meaning |
|---|---|---|
| `N` | integer | The checkpoint number |
| `groups` | object | For each span group: `cover`, the merged half-open slot ranges of its listed spans, and `blocks`. Each block has `key`, `sha256`, `slots`, `time` and `records`. `slots` are the half-open slots that its listed spans cover in the block. `time` is the earliest `time_min` and the latest `time_max`, or `null`. `records` is the count. |
| `plugins` | object | The count of listed spans for each plugin |
| `active_spans` | integer | The total of the counts in `plugins` |
| `records` | object | For the families `~runs` and `~other`, each bucket with `key`, `sha256` and `records` |
| `failed` | integer | The count of winning entries that can leave a failed run with spans |
| `summary` | integer | The version of the meaning of the counts, the cover and `failed`. The value is `3`. |
| `self` | string | The SHA-256 hex digest of the other keys |

A reader MUST NOT trust the counts of a manifest whose `summary` is lower than
`3`. It reads the blocks instead. The next writer folds from entry 1 once.

### Blocks: `checkpoint/blocks/<family>/<block>/<version>-<digest>.json.gz`

A block holds the records of one family in one range. `<version>` is the number
of the entry that last changed the block, in 20 digits. `<digest>` is the first
12 hex digits of the SHA-256 digest of the stored bytes. The manifest holds the
full digest. The stored bytes are gzip, compression level 6 and modification time
0, of canonical JSON. The canonical JSON has sorted keys and no spaces.

A block has these keys:

| Key | Type | Meaning |
|---|---|---|
| `family` | string | The family of the block |
| `block` | string | The block name |
| `records` | array | One `[entry number, event index, key, record]` array for each record. The first two values say where the key was first inserted. |
| `where` | object | Optional. In a `~runs` bucket: for each run id, the blocks that hold the group records of the run |
| `winners` | object | Optional. In a `~runs` bucket: for each run id, the number of the winning terminal entry of each attempt. The key `~` stands for an entry with no attempt. |

The families are:

- A span group, as one path segment. Firecube percent-encodes the group and writes `~` as `%7E`. The empty group is `~empty`.
- `~runs`: the run records.
- `~other`: every other record that has no group.

In a group family, `<block>` is the slot number divided by 256, rounded down, in
8 digits. A span record sits in every block that its slots or its overwritten
slots meet. A record of a group without slots sits in the block `unslotted`. In
`~runs` and `~other`, `<block>` is a bucket. The bucket is the first 8 hex digits
of the SHA-256 digest of the key, taken modulo 256, in 8 digits.

### Commands

`firecube chunks compact rebuild` writes a checkpoint at the head of the ledger.
It reads every block that the manifest names and rebuilds a damaged or missing
block. It upgrades a store written before the ledger first. It refuses while
claims or unfinished runs exist. With `--dry-run` it writes nothing. A store that
holds no ledger entry gets no checkpoint.

`firecube chunks compact status` reports the checkpoint that the hint names. The
report holds the checkpoint number, the head of the ledger and the tail. The tail
is the head minus the checkpoint. The report also holds the manifest, the block
count, the count of active spans and the age of the hint. A store without a hint
reports that no checkpoint exists. If the hint or its manifest is damaged, the
command fails and tells the operator to rebuild the checkpoint.

## Cost rule

The storage calls of a cost-tested command do not depend on the number of prior
runs. The commands `ingest`, `zarr slots`, `chunks list` and `chunks delete` are
cost-tested. A test counts the driver calls and the listed names of each command
at 1010 and at 2010 prior runs, on both storage drivers. The counts MUST be equal.
A listing of one ledger shard returns at most 1000 names.

The cost grows with the number of entries after the newest checkpoint. A writer
writes a checkpoint at every 10th number, so that tail stays short. The cost of
`chunks list` also grows with the number of stored slots divided by 256. The
cost of a question about the spans of one run grows with the tail.

The request count of a question depends on the number of stored slots. A
question reads one checkpoint block for each 256 stored slots. It does not
depend on the number of runs. A measurement on moto held the stored slots at
1,000 and grew the prior runs from 20 to 2,010. `chunks list` stayed flat at 19
requests on both drivers. On obstore, a slot range and a refused rerun stayed
flat at 125 and 42 requests. On fsspec, after the listing change, they stayed flat
at 152 and 44 requests.

The cost rows of the test suite count driver calls on local disk. A listing
never pages there. A cost that appears only on S3, where a listing pages above
1,000 names, is checked by the request-count campaign.

These exceptions hold:

- A refused plain rerun reads the run history when the checkpoint count `failed` is above 0. It also reads it when the tail adds a failed entry that may hold spans. The count never decreases. It counts each winning entry that may leave a failed run with spans. After a failed attempt wrote a span, the lookup therefore reads the history from then on, even when the same run id later completes.
- The first write after an upgrade costs at most 5R + 512 requests. See [Upgrade](#upgrade).
- Some commands read the whole history by their job. These are `chunks runs list`, `release list` and `snapshot list`, and `archive create` without `--since`.
- Some commands read the history through a full scan until a later release. These are:
    - `zarr upgrade`, `zarr rechunk`, `zarr metadata apply`, `zarr metadata set` and `zarr metadata list`.
    - `snapshot restore`, `snapshot take`, `release create` and `release diff`.
    - `chunks claims list`, `chunks claims clear` and `chunks runs abandon`.
    - `chunks compact rebuild`, `chunks compact status`, `chunks snapshots rebuild` and `chunks snapshots status`.
    - `chunks delete-span` and `adopt`.

## Resolved Index: `index/current.json`

The resolved-index record is the durable form of an engine-resolved
[`IndexSpec`](parallelism.md#firecube.plugin_sdk.IndexSpec). It is written
once, after the first successful resolution, and verified against the plugin
declaration on every later run. Inspect it with `firecube zarr index show`;
regenerate it with `firecube zarr index rebuild`. The rendered API reference
for the record type is
[`ResolvedIndexRecord`](parallelism.md#firecube.plugin_sdk.ResolvedIndexRecord).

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
`.firecube/index/current.json` and `.firecube/slot_index/current.json`. A
manifest lists no other path of `.firecube/`. A manifest written before the
ledger can also list `.firecube/schema.json`. The upgrade rewrites that file, so
a new manifest leaves it out.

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
files below `.firecube/`. It leaves out `.firecube/claims/`, `.firecube/schema.json`,
the guard files `.firecube-claims.lock` and the temporary
objects of the writers of Firecube. An `s3-versions` inventory lists the current
version of each key under the same exclusions, except that it lists
`.firecube/schema.json`. A key whose current version is a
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
- The key `meta.producer` and the exclusive maintenance claim change no
  `schema_version`. The new keys are additive.
- The ledger layout changes the layout descriptor. The `schema_version` of
  `schema.json` moves from `"v2"` to `"v3"`, and the layout is `"ledger-v1"`. A
  writer MUST refuse a layout that it does not know.
- The ledger entry, the attempt marker and the checkpoint documents carry no
  version field. The layout version covers them.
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
