# Control Plane

Audience: Firecube contributors and maintainers.

This file holds the rules of the `.firecube/` control plane and the standard that every change to it meets. The record formats are in [the control-plane specification](../docs/reference/control-plane-spec.md). This file does not restate them. A rule cites the specification by its heading. The other architecture rules are in [DESIGN.md](DESIGN.md). Dated decisions are in [DONE.md](DONE.md).

## Who A Rule Binds

Each rule starts with the party that it binds.

- **Writers** are the code that creates or changes a control-plane record. They are ingest, `zarr preallocate` and every maintenance run.
- **Readers** are the code that only reads the control plane. They are the `p.records` methods, the resume guard and the listing commands.
- **Maintenance commands** are the commands that run on the shared context `MaintenanceRun` and the commands that work on a finished cube.
- **The operator** is the person who runs the commands.

## The Door

- **Writers and readers.** Inside Firecube, every state query and mutation goes through `ChunkManager`. Do not bypass it. Do not remove objects from S3 ad hoc. Cleanup commands call the methods of `p.chunks` and the other families. Code below the families uses the queries and deletion helpers of `ChunkManager`.
- **Writers and readers.** `ChunkManager` is the one internal door to the control plane. Top-level `firecube` and `firecube.plugin_sdk` do not export it. No `cli/` module constructs it. No `cli/` module reads `manager` or `session`. A command that changes state calls a method of a family of the `Product`.
- **Readers.** The public surface of the control plane is `records` of a `firecube.Product`. `p.records` is the read view that `firecube.open_product` yields with the `Product`. It writes nothing. It returns tuples, oldest first.
- **Readers.** Prefer a narrow question over `list_spans()` or `list_runs()`. The narrow questions are `spans_overlapping()`, `spans_of_run()`, `slot_coverage()`, `has_active_spans()` and `has_runs()`. A narrow question reads only the blocks and entries that it needs. `list_spans()` filters by time through `time_min_after`, `time_max_before` and `time_overlaps`. Do not post-filter its list. `list_spans_with_duplicates()` returns a `SpanListing`. The `SpanListing` holds the same listing and each pair of duplicate active spans, from one read.
- **Readers.** Ignore `.firecube/snapshots/` and the root `.firecube/LATEST.json` of v0.1.8. The operator can remove them. See the specification, Layout.

## Ledger And Attempt Order

- **Writers.** The ledger under `.firecube/ledger/` holds one numbered entry for each effect on the run history. The kinds are `complete`, `failed`, `abandon`, `delete`, `replace` and `maintenance`. A writer takes a number by create-if-absent. A shard holds 1,000 entries, so one listing returns at most 1,000 names.
- **Writers and readers.** The ledger entry that takes effect is the terminal authority of a run. The first terminal entry of an attempt wins. A later terminal entry of the same attempt is void. `run.json` follows the entry as information and decides nothing.
- **Writers.** An attempt takes its steps in this order. A crash between two steps leaves a false refusal at worst. A crash never leaves a missed conflict.

    1. Write `schema.json`.
    2. Create the attempt marker under `.firecube/attempts/`.
    3. Write `run.json`.
    4. Write the first event segment.
    5. Create the ledger entry.
    6. Write `run.json` again.
    7. Remove the marker.
    8. Release the claims. The caller does this.
- **Writers.** An attempt marker is one flat file, `.firecube/attempts/<escaped run id>~<attempt>.json`. Its `hb` field is the heartbeat of the attempt. A thread of the attempt renews it every 30 s. A marker is stale 120 s after `hb`. Only the attempt itself or the stale sweep removes a marker.
- **Writers.** The event segments `.firecube/runs/<run_id>/events-<attempt>-<NNNNN>.jsonl` hold the records of a run. An entry names the segments that it freezes. A later segment therefore changes no effect that an entry committed.
- **Writers.** A ledger entry records the length and the sha256 digest of each segment that its attempt wrote. The field is `run.segment_digests`. A segment that a writer wrote before another writer joined the attempt has no item.
- **Readers.** A reader that works from a ledger entry verifies the digests of that entry. The question about the tail and the fold of the checkpoint are such readers. A reader that works from `run.json` verifies the segments of the attempt that the run record names. It leaves the segments of other committed attempts unchecked. An entry without digests reads as before. The checkpoint writer writes no checkpoint from a segment that fails the check.
- **Writers.** A writer must read back a segment create whose outcome is unknown before it repeats the create. If the segment holds the bytes of the create, the create took effect. A writer must also read back a marker update whose outcome is unknown before it repeats the update. If the marker holds every attempted value, the update took effect. Otherwise the error stands.
- **Writers.** A run that is refused before its first payload write takes no ledger number. See the specification, Ledger rule 26.

## Reading The History

- **Readers.** The ledger and the checkpoint are the read path. The checkpoint under `.firecube/checkpoint/` is the fold of entries 1 to N, stored in blocks. The writer of every 10th number writes it. A question reads the checkpoint and the entries after it.
- **Readers.** A damaged hint, manifest or block never reads as "no conflict". The reader answers by the full replay of the ledger. The next writer rebuilds a damaged block.
- **The operator.** `firecube chunks compact rebuild` writes a checkpoint at the head of the ledger. `firecube chunks compact status` reports it.
- **Readers.** The checkpoint keeps a summary of every finished run in its `~runs` blocks. The summary version is 5. A checkpoint with a lower summary version reads as stale, and the reader replays the ledger.
- **Readers and the operator.** `firecube chunks runs list` answers from the summaries, the ledger tail and the attempt markers. It reads `run.json` only for a run with a tail entry, a marker or no summary. The command is therefore not in the list of commands that read the whole history. See the specification, Cost rule.

    - `--status damaged` still reads every `run.json`.
    - Without a usable checkpoint, the listing reads every run record.
    - Each run has the outcome that the ledger holds. If a later attempt of a run id ended without a ledger number, the newest winning entry of the run decides. It gives the status and the ledger number.
    - A failed run with no ledger outcome and no attempt marker is not listed. A checkpoint does not change this. A refusal before the first write and a failed archive restore leave such a run. Its `run.json` keeps the record.
- **Readers and the operator.** A fold that rewrites a `~runs` block also writes missing summaries for the runs of that block. A run gets one when it has a winning entry and its `run.json` has caught up. `firecube chunks compact rebuild` retries every such run, even when the ledger head has not moved. It stores the summary that it can. Until then the listing reads the `run.json` of that run and one ledger entry for each winning attempt of the run. A run with a single winning attempt costs two reads. The upgrade from the layout before the ledger writes a checkpoint with summaries for the runs that it holds. The fence run, which the upgrade records itself, gets its summary from the first fold or rebuild that reaches it.
- **Readers.** A read of the current state refuses a layout that this version does not know. It exits with code 1, as a writer does, and changes nothing. The run listing, the questions about unfinished and stale runs and the questions about spans are such reads. `chunks compact status`, `chunks claims list` and the read of held claims are such reads too.
- **Readers.** A read of the history does not check the layout. These reads are exempt. See the specification, `schema.json`.

    - The span listing with `include_replaced`.
    - The read of the producer of the latest run.
    - The read of the index record.
    - The read of the applied metadata revisions.
- **Writers.** `schema.json` names the layout: `{"schema_version": "v3", "layout": "ledger-v1"}`. Every writer reads it before its first mutation. The first writer upgrades a store of an older layout. A layout that this version does not know is refused with exit 1. The steps of the upgrade are in the specification, Upgrade.
- **Readers.** A run record that cannot be read as a valid record is `damaged`. One classifier, `src/firecube/core/controlplane/_run_state.py`, judges every run. Its states are `complete`, `failed`, `abandoned`, `started` and `damaged`. A damaged run blocks writers as a started run does. The recovery is `chunks runs abandon --run-id`. See the specification, Run states.

## Resume And Admission

- **Writers.** Resume authority is control-plane-primary. `ResumeGuard` decides from the ledger, the checkpoint and the attempt markers whether a run proceeds. The data store is not consulted unless `validate_zarr=true`.
- **Writers and the operator.** Unfinished runs block resume. The operator must run `chunks runs abandon` to clear one. The abandon also releases the write claims whose owner resolves to that run alone.
- **Writers.** The scope of a run is the `slot_range` and the `slot_group` of its `run.json`. The `slot_range` is half-open. An absent range or group means everything. The scope of a damaged run is unreadable, so it owns everything.
- **Writers.** `scopes_meet` in `src/firecube/core/controlplane/types.py` compares two scopes. Two scopes do not meet when both groups are set and differ. Otherwise they meet when either range is absent or the half-open ranges intersect. The adjacent ranges (0, 3) and (3, 5) do not meet.
- **Writers.** The resume guard applies this comparison where both runs carry ranges. If one run has no range, the guard keeps the older rule and does not compare the groups. A run with a slot range is admitted beside a stale run that has no range. The guard logs the admission and does not abandon the stale run. Any other pair with a range-less run blocks.
- **Writers.** If both runs carry ranges, the guard admits the new run in these cases. This is an exception to the rule that unfinished runs block resume. Any other unfinished run whose scope meets the new scope blocks it. A stale run with an overlapping range blocks it too.

    - The scopes do not meet.
    - The ranges are equal, the new run sets `resume_existing` and the attempt marker of the other run is stale. The guard logs a warning.
- **Writers.** `force_reingest` overrides the history of a product, not a live run. The guard refuses a run with `force_reingest` while an unfinished run, whose scope meets its own, has a fresh attempt marker. A run whose marker is stale does not block it. A damaged run blocks it. The refusal names the run and the time that its marker turns stale. That time is 120 s after the last heartbeat. The refusal also gives the command `firecube chunks runs abandon --target "<uri>" --all-stale --reason "<reason>" --yes-i-really-mean-it`.
- **Writers.** An ingest run starts in this order. The second pass of the resume guard decides, so a run that starts or completes during the discovery of another is seen.

    1. Run the resume guard.
    2. Discover the source files.
    3. If the template needs a fresh target, take the fresh-output claim.
    4. Take the admission claim `<product>:run_admission:all`.
    5. Run the resume guard again on a fresh read. The pass is complete except for the `validate_zarr` storage inspection.
    6. Write the start record.
    7. Release the admission claim.
- **Writers.** A crash after a step of the start order leaves a false refusal at worst. A crash never leaves a missed conflict. Each case has its recovery.

    - After step 1 or step 2, the start has written nothing. No run and no claim of this start exist, so nothing needs recovery.
    - After step 3, the claim `<product>:fresh_output:product` stays held. No run and no admission claim exist. The claim refuses every other fresh-target start and every maintenance admission until it is stale. Then `firecube chunks claims clear --target "<uri>" --all-stale --yes-i-really-mean-it` clears it. An abandon cannot recover this case, because no run exists.
    - After step 4 or step 5, no run exists. The admission claim refuses every other start and every maintenance admission until it is stale. Then `firecube chunks claims clear --target "<uri>" --all-stale --yes-i-really-mean-it` clears it.
    - After step 6, while the admission claim is still held, the claim refuses every other start. The stale sweep then abandons the run and releases the claim.
    - After step 7, the run is `started` and keeps its attempt marker. A start whose scope meets the scope of the run is refused while the run's marker is fresh. A start whose slot range is disjoint from the run's slot range is admitted. Once the marker is stale, `firecube chunks runs abandon --target "<uri>" --all-stale --reason "<reason>" --yes-i-really-mean-it` abandons the run. The command `firecube chunks runs abandon --target "<uri>" --run-id "<run id>" --reason "<reason>" --yes-i-really-mean-it` also abandons it.
- **Writers.** If the release of the admission claim fails after the start record, the start fails as a refused start does. The run records `failed` with no ledger number, and the command exits non-zero. See Ledger And Attempt Order, the rule that a refused run takes no ledger number.
- **Writers.** If an interrupt arrives while the start holds the claim, the start releases the claim before the interrupt propagates. Ctrl-C and SIGTERM are such interrupts.
- **Writers.** A deadline watchdog bounds the hold. If one start keeps the claim longer than `RUN_ADMISSION_LEAK_DEADLINE_S` (120 s), the watchdog releases the claim. That start is refused. A start that is killed leaves a claim that turns stale 120 s after its last heartbeat.
- **Writers.** Every start of `zarr preallocate` holds the admission claim. It has two start branches. Both refuse with a `ConfigurationError`, which exits with code 2. The refusal names the run and the abandon command.
- **Writers.** The claimed branch runs when the command has coordinate chunk sizes or whole-extent groups. It records the hull of its windows as its range. It does not compare the recorded scopes. It refuses in these cases.

    - A peer has no range. A serial peer owns the full extent.
    - A peer has a range, and its window touches a coordinate chunk of a group that this run materializes. The comparison is per group, with the coordinate chunk size of that group. A peer of another group is skipped.
    - A peer has a range, and this run writes the engine-owned arrays of a group whole. The peer window does not matter.
- **Writers.** The unscoped branch runs when the coordinate chunk sizes are empty and no group has engine-owned arrays. A product whose only time axis is irregular takes this branch, also when it materializes an explicit irregular coordinate. The branch records no range and no group. Every unfinished run therefore refuses it, stale or not.
- **Writers.** If the ledger entry of a run took effect and its attempt marker remains, the refusal names the entry. It states the state of the run and the number of the entry. It says that the marker has not been removed. It gives the stale threshold, 120 s after the last heartbeat, and the time at which the marker turns stale. It renders the command `chunks runs abandon --all-stale --target <uri> --reason <reason> --yes-i-really-mean-it`. The stale sweep is the recovery. A damaged run gets another refusal.
- **Writers.** A DirectZarr ingest with `resume_existing` and without `force_reingest` asks the coverage only for the slots of each batch. It reads the checkpoint blocks that meet those slots and the ledger tail. It verifies each tail segment that the coverage question reads and refuses if that segment is damaged. A batch whose slots cannot be placed in a range reads the coverage of every group once. A store with no usable checkpoint answers by reading the whole history.

## Claims

- **Writers.** Claims under `.firecube/claims/` are write-domain coordination state, not data records.
- **Writers.** A claim is one record with a state machine. Every transition is a compare-and-swap against the `revision` id that the caller last read. The `ConditionalWrite` capability of the driver performs it. The record states are `held` and `released`.

    - Acquire creates the record, or replaces a `released` record with a new incarnation.
    - A heartbeat replaces its own `revision` id and never creates a record.
    - Release retires the record that holds the `revision` id that the handle wrote.
    - Clear and sweep retire the record that they read, so none of them can remove a successor.
- **Writers and the operator.** A claim has no lease clock that the store enforces. Staleness is a reading of `last_heartbeat_at` by the caller. Acquire refuses a stale `held` claim and does not take it over. The operator or the sweep clears a stale claim, never the next acquirer.
- **Writers.** The supported stores for claims are local POSIX file systems, AWS S3 and Ceph RGW. NFS is excluded for a local target, because the guard file depends on `flock`. A protocol without `ConditionalWrite`, such as `gs` or `memory`, is not supported. Acquire and the read of an existing claim record raise `ConfigurationError` on it.
- **Writers.** No claim transition reads and then writes without a condition. Firecube never replaces the permanent guard file `.firecube-claims.lock` of a local claims directory. Nothing removes a guard file that a claim write or a run start of this version created.
- **Writers.** A run id may not have a path segment named `run.json`. Every run start of the engine refuses such an id before it writes, and so does a resumed write for an id with no record. The replay of an archive does not check the id. A restore of an archive from an earlier version can hold a run below a `run.json` path. It writes the records and the guard file of that run.
- **The operator.** If `run.json` is a directory, `chunks runs abandon` removes every file below that directory. An earlier version accepted such run ids. A store or an archive from it can hold a run below a `run.json` path. The listing leaves out that run, and a read of that exact id refuses. The abandon of the damaged run above it removes the records and the guard file of that run, a restore's included.
- **Writers.** A local writer waits at most 30 s for the claims guard and for the attempts guard. If the guard stays held, the write fails and writes nothing. The error is a `TimeoutError` with the error number `ETIMEDOUT`. A command that ends with this error exits with code 4.
- **Writers.** With the guard held throughout, a ledger append can wait 150 s: five tries of at most 30 s, after creates of unknown outcome. When other writers take the candidate number first, the append moves to the next number without using a try, so contention lengthens the wait.
- **Writers.** RGW ignores `If-Match` on `DeleteObject`, so no S3 binding reports `CompareDelete`. Release an S3 claim by a conditional replace to a `released` record. The file stays until the next acquisition of that domain replaces it. RGW refuses a quoted `If-Match` value, so the drivers send the ETag without quotes.
- **The operator.** Mixed versions are not compatible. An older writer rewrites and removes claim records without a check, so it can overwrite or destroy a new claim. Stop every older writer of a product before a new writer writes to it. See `docs/operations/recover/`.
- **Writers.** The admission claim is the domain `<product>:run_admission:all`. Every run start of ingest and of `zarr preallocate` holds it. A start holds it from before the second resume-guard pass until right after the start record. No start holds it through source discovery, materialization or the run.
- **Writers.** A start that meets a held admission claim retries for as long as the claim changes hands. The start gives up when the claim it meets is stale. It also gives up when one holder has kept the claim longer than `RUN_ADMISSION_HOLDER_LIMIT_S` (120 s). The refusal names the holder and the clear command. The command exits with code 1.
- **The operator.** If a start is killed while it holds the admission claim, the claim refuses every other start and every maintenance admission. The refusal lasts until the claim is stale and `firecube chunks claims clear --target "<uri>" --all-stale --yes-i-really-mean-it` clears it.
- **Writers.** An older writer does not honour the start order of Resume And Admission. The rule to stop every older writer applies.
- **Writers.** A start adds three costs. They are the create and the release of the admission claim, the claim reads of its retries and the second resume-guard pass. A retry reads the claim once for each poll. A create that collides also reads the existing record once inside the claim service. Maintenance admission and deletion admission each read one more claim key. The run logs `admission_hold_s`. It is the time from the return of the claim create to the end of the release. It leaves out the wait for the claims guard during the create. The release, with its own wait for the guard, is part of the value.
- **Writers.** If the create of the admission claim ends without a handle, the start retires only a record that holds the incarnation of that create. A start of the same run id keeps its claim.
- **Writers.** Release stops the heartbeat and waits at most `stale_threshold_s` for the write in flight. If the write is still in flight, release leaves the record and raises `ClaimReleaseError`.
- **Writers.** After a refused renewal, the handle reads the record once. If the record holds its own incarnation with the attempted `revision` id, or an earlier unconfirmed one, the write committed and the handle adopts it. A missing record, another incarnation or another `revision` id means the claim is lost. After a renewal that fails without an answer, the handle also reads once. If that read fails, the handle warns and keeps the claim.
- **Writers.** Claim loss is sticky for a run. A `ClaimLossLatch` of the run records the first claim that a handle found replaced. After that, the write session admits no batch. The append loop skips the recovery of the failed group, because the store can hold the data of the writer that took the claim. The run records `failed` with `ClaimLostError`, and the `run_failed` event carries `meta.lost_claim`.
- **Writers.** `BaseIngestor.run` installs the latch before any claim, and every claim of an ingest run carries it. A thread that a plugin starts itself does not inherit it. Before the success record, the run makes one confirmation attempt per held claim. Standalone maintenance commands install no run latch.
- **Writers.** The claim protocol fences claim records, not data writes. A writer that loses its claim can finish the batch in progress. A live run that the operator abandons or force-clears goes on admitting batches until its heartbeat finds the loss. The heartbeat of a claim and the heartbeat of an attempt marker renew every 30 s. The loss is therefore found normally within one heartbeat interval. No upper bound is established. Closing the window needs an epoch check at the chunk write or commit boundary.
- **Writers.** The maintenance run of a deletion owns the claims of `chunks delete` and `chunks delete-span`. The owner id is `<run id>:<operation>`. The operation is `delete_chunks` or `delete_spans`. The abandon of the run and the stale sweep therefore release them. A deletion claim that an earlier version left has another owner id, and `chunks claims clear` still clears it.

## Maintenance

- **Maintenance commands.** The exclusive maintenance claim is the domain `<product>:maintenance:exclusive`, owned by the maintenance run id. `MaintenanceRun` in `src/firecube/maintenance/_run.py` is the one mechanism that takes it.
- **Maintenance commands.** `admit()` lists `.firecube/attempts/` and refuses while any marker of another attempt exists. Stale and tombstoned markers count. `admit()` then reads by computed key the claims of `ADMISSION_CLAIM_DOMAINS` and refuses while another owner holds one. It never lists `claims/`. A marker covers region and Parquet path claims. No marker covers the `run_admission` domain, because a start takes that claim before its marker exists. The sweep removes a marker only after it retires the claims of the attempt. See the specification, Maintenance admission.
- **Writers.** Every recorded writer checks the exclusive claim right after its `run_started` event is durable. `ensure_resolved_index` checks it at its entry. The owner passes. Another owner raises `ProductUnderMaintenanceError`. A run-start gate, ingest or preallocate, records its run failed first. Maintenance admission records no run.
- **Maintenance commands.** The executors of Zarr metadata revisions, `snapshot restore` and releases repeat the check before every document write through `require_exclusive_maintenance`. That check refuses an absent claim.
- **Maintenance commands.** `zarr multires` and `zarr consolidate-time-coord` make the check once at their start, with their own owner ids, and take no claim. Writers that make no check, such as plugin CLI commands, are outside the claim.
- **Writers.** The check runs only at a run start and at an index ensure. A run that the operator marks abandoned while its process writes is not excluded.
- **Maintenance commands.** Only the owner of the claim can write while a product is under maintenance. A library caller can name the run id of the holder as `holder_run_id`. Then the archive create and the chunk deletion of the holder pass. No CLI command passes it, and archive restore by the holder stays refused.
- **Writers.** `ingest` has its own lifecycle. On Ctrl-C (exit 130) and on SIGTERM (exit 143), it waits for its batches, its startup writes and its completion writes. Then it records its run failed, releases its claims and removes its marker. It does not wait for a write that `on_batch_success` makes or for a thread that a plugin starts. Such a write can land after the failure record. A hard kill still leaves a started run. If a scheduler sends a hard kill after its grace period, the wait for the batches in flight ends and the run stays started.
- **Maintenance commands.** Every command on the shared context follows one order: preflight, admission, claim, start record, work, guarded completion or failure, claim release. The docstring of `MaintenanceRun` lists its flags. Admission refuses when another claim, a non-terminal run or a damaged run exists. `ingest` keeps its own lifecycle, `SpanRecorder` and the resume guard, and is not on the context.

    - On any exception, `KeyboardInterrupt` included with exit 130, the run records the failure and releases the claim. A hard kill leaves a started run.
    - A failure of the failure record or of the release is a warning. The exception of the command stands. A run that is terminal already keeps its status.
    - A dry run makes the same preflight and admission as the real run. It takes no claim and writes nothing. A command reports "nothing to do" only after admission.
    - `snapshot restore`, `zarr metadata apply`, `zarr metadata set`, `zarr upgrade` and `zarr rechunk` write their journal after the start record and before the first Zarr document or payload write. `zarr metadata consolidate` changes documents and writes no journal.
    - `archive create` writes its start and terminal record together after the work. The archive holds a copy of the control plane, and a restore brings back the runs that it holds. A run recorded before the work would therefore block the restored product. A kill during the work leaves the claim `<product>:maintenance:archive_create` and no run, so the stale sweep cannot abandon one.

## Snapshots, Releases And Revisions

- **Maintenance commands.** Metadata snapshots live under `.firecube/metadata/`. They hold content-addressed blobs, manifests and records, and the ref `refs/latest.json`, which is published last. A snapshot captures the bytes of the Zarr metadata documents and of the control-plane records, never a chunk. It is `coherent` only when its holder takes it under the exclusive claim. Otherwise it is an `observation` and records no run id. Nothing removes a blob. The store is behind `ChunkManager` with `take_snapshot`, `read_snapshot` and `diff_snapshots`.
- **Writers.** `metadata/refs/latest.json` moves forward only. A snapshot writer swaps it by compare-and-swap to the snapshot that sorts last by `taken_at` and then by snapshot id. If the ref names a snapshot that sorts after the new record, the writer leaves the ref. A store without conditional writes replaces the ref in place. See the specification, Metadata snapshots.
- **Maintenance commands.** A snapshot taken with `snapshot take --inventory` also names a digest inventory in its record. The writer captures the metadata documents, takes the inventory, and captures them again. It refuses, and writes nothing, unless all three hold the same documents. A command takes an inventory implicitly only for a release and for `archive create`.
- **Maintenance commands.** `snapshot restore` puts the metadata documents of a snapshot back onto the cube as one recorded maintenance run, `snapshot_restore`, under the exclusive claim. It takes a coherent snapshot first, so restoring that snapshot undoes the restore. It refuses the alias `latest`. It refuses before a write if the data layout changed. It covers metadata only and never checks or restores chunk data.
- **Maintenance commands.** The source of `zarr rechunk` must be pinned. A snapshot with an inventory or a pinned release pins it. The pin whose snapshot was taken last wins. A copied release pins nothing. A source with no pin is refused with exit 2, and the refusal names `snapshot take --inventory`.
- **Maintenance commands.** Releases live under `.firecube/releases/`. They hold one create-only record for each version and the ref `refs/current.json`. A record binds one coherent snapshot and one inventory. The writer publishes the ref last. A release is `copied` or `pinned`, and the record keeps no other retention state.

    - The publication order is snapshot, inventory, artifact, record, pointer. The run checks the artifact against the inventory before it writes the record.
    - A release writes no Zarr document and no root attribute of the cube. The cube moves on after a release, and new data or metadata revisions are no drift. A release never applies a metadata revision and never upgrades. If the cube is not ready, `release create` refuses, writes nothing and names the command to run first.
    - A plugin names its version attribute in the ClassVar `VERSION_ATTRIBUTE`. The release finds the plugin from the run records of the cube. It refuses when the root attribute differs from the version. A plugin without the ClassVar gets no check. Firecube holds no knowledge of a dataset family.
    - `release verify` checks only the artifact or the version pins against the inventory. It never reads the live cube.
    - A listing of a live product is not atomic. The inventory is therefore exact only while the operator keeps every writer stopped.
- **Maintenance commands.** A Zarr metadata revision is one maintenance run under the exclusive claim. A plugin ships it, or the operator makes it ad hoc with `zarr metadata set`. The run takes a coherent snapshot and plans against it. It writes the after bytes as blobs and the plan as `.firecube/runs/<run id>/plan.json` before the first store write. It then writes the documents with the consolidated root image last. A rerun resumes from the journal and never plans again. An applied metadata revision has the identity of its id, distribution and version. The executor refuses the same id at another distribution version. A metadata revision never creates a release. The contract is `src/firecube/core/zarr/migration.py`, and `firecube.plugin_sdk` exports it. `zarr upgrade` follows the same rule.

## Ingest And Archive

- **Writers.** Ingest and `zarr preallocate` make no attribute-ownership check. A DirectZarr ingest with a slot range on an existing cube refuses a declared array attribute that differs from the stored one. A DirectZarr ingest without a slot range and `zarr preallocate` do not refuse it and keep the stored array attribute.
- **Writers.** A GenericZarr append still compares group attributes and warns. A GenericZarr first write to the root group of an existing store merges the attributes of the dataset with the stored ones. The value of the plugin wins for a key in both, and a stored key that the plugin does not set stays. An append restores the stored attributes as a whole and adds no key. The first write to a group below the root is unchanged.
- **Writers.** Run records of `ingest` and `zarr preallocate` carry `meta.producer`. A span record never carries it, because the replacement query compares span metadata.
- **Maintenance commands.** Archive is the one backup engine. Zip is the default format of `archive create`. `--archive-format tensogram` still works and prints a deprecation warning. v0.2.0 ends the creation of `.tgm` archives, and restore of existing `.tgm` files stays. A zip archive stores its entries uncompressed, because chunks are already compressed. Every `archive create` of a product takes a snapshot and a digest inventory.
- **Maintenance commands.** The archive operations `create_archive` and `restore_archive` in `src/firecube/maintenance/archive/` import no Click and no `firecube.cli`. They import no ingest runtime type, such as `SpanRecorder`, `IngestResult` or `OutputPaths`. `restore_archive` resolves the backup chain before it opens its claim and run, so a refused backup chain writes nothing.

## The Standard

The standard has six contracts. Each contract names the rules of this file and the sections of the specification that state it. A change to the control plane keeps all six.

1. **Boundary and identity.**

    - Rules: The Door, and Reading The History for the layout.
    - Specification: Layout, `schema.json`, Co-location, Reserved root attributes.
    - Product label: `plans/DESIGN.md`, Decided Questions, "Where does the product label live?".

2. **Authority, visibility and order.**

    - Rules: Ledger And Attempt Order.
    - Specification: Ledger, Run Records, Run states, Attempt markers.

3. **Publication and recovery.**

    - Rules: Ledger And Attempt Order, Snapshots, Releases And Revisions.
    - Specification: Atomicity, Segment damage, Stale sweep, Upgrade, Restore and the layout.

4. **Coordination.**

    - Rules: Claims, Resume And Admission, Maintenance.
    - Specification: Claims, Exclusive maintenance claim, Maintenance admission, Delete admission.

5. **Derived records, captures and retention.**

    - Rules: Reading The History, Snapshots, Releases And Revisions.
    - Specification: Checkpoint, Run summaries, Metadata snapshots, Releases, Inventories.

6. **Cost and evolution.**

    - Rules: Reading The History, Resume And Admission, and the cost rule of `plans/DESIGN.md`, Architectural Invariants.
    - Specification: Cost rule, Upgrade, Versioning.

## What An Extension Owes

An extension is a new record type, a new claim domain, a new writing command or a change to a rule above. An extension owes these nine requirements. A reviewer rejects an extension that lacks one.

- **One named authority for each fact.** The extension names the one record that decides the fact. Every other record that holds the fact follows it and decides nothing. If two records disagree, the authority settles it. A derived record that is lost or damaged does not delete a fact and does not widen it. The reader answers from the authority.
- **The reservation is authoritative before any protected write.** The writer holds the claim or the ledger number before it writes. A check after the write does not count.
- **A known scope is kept and honoured.** If the extension knows the slots, the group or the window that it touches, it records them. Admission then compares scopes and refuses only a real overlap. A declared scope does not change after publication. A reader can find it from the publication of the record to its retirement. If a scope is unknown or damaged, the extension treats it as everything, so admission refuses. Scope comparison uses `scopes_meet`.
- **Retirement and exposure are stated.** The extension states who removes each record that it adds and when. It also states which readers can see a record before it is complete. It states the delay before an owner finds that its claim is lost. It also states what a retired owner can still write. The claim protocol fences claim records, not data writes. The extension therefore names each write that a retired owner can finish.
- **A crash at any step leaves a false refusal at worst.** A crash never leaves a missed conflict. The extension lists its steps in order and says what a crash after each step leaves.
- **Admission cost does not grow with the history.** A new command adds its row to `tests/architecture/test_command_cost_rows.py`. A new record type states the request count of its question. A cost that grows with the number of prior runs is a defect. The extension also states the listing pages and the bytes of each question, and what it leaves behind in the store.
- **Incompatible running writers are stopped before the transition.** If an older running writer is not compatible with the extension, the extension states that the operator must stop that writer first. This holds for every incompatible writer, not only for a layout change. See the specification, Stop the older writers.
- **It is registered in the specification with its remover.** The specification names the writer and the remover of each record type. An extension adds its entry in the same change. The entry says `nothing removes it` when no command removes the record. The entry also states how `archive create`, `snapshot take`, `release create` and the restore commands handle the record.
- **It is shown by behaviour.** The tests show these cases. Each defect that the extension fixes has a test that failed before the fix.

    - A crash at each step.
    - The interleavings of two starters.
    - An owner that is paused, retired, succeeded and resumed.

The maintainer decided on 2026-12-21 that a scoped ingest may be admitted when its declared window is disjoint from the window of every unresolved run. This is a stated exception to the rule that unfinished runs block resume. Resume And Admission lists the cases that the guard admits. An unfinished run without a window still blocks. A scoped run is admitted beside such a run only when its attempt marker is stale. A plain run and a `resume_existing` run without a window still refuse beside a stale run. Only `force_reingest` skips it.
