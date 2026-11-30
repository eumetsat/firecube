# TODO

Accepted work only. Speculative ideas go to [IDEAS.md](IDEAS.md) until a design discussion promotes them.
New decisions are recorded in [DONE.md](DONE.md) with a date.

## Active Work

### Due in v0.2.0

- **Remove the `EngineConfig` moved-field forward in v0.2.0 (accepted, 2026-11-08).** Remove the forward in `_refuse_moved_fields` and the read of the attached `ExecutionParams`. Keep the `ConfigurationError` for construction. Remove the attach in `TierConfigurator.configure` (`src/firecube/ingestor/runtime/configure.py`). Decide whether `_MOVED_TO_EXECUTION_PARAMS` (`src/firecube/ingestor/config/engine.py`) stays for the construction refusal. Move the `CHANGELOG.md` entry to `Removed`. Reason: `plans/DONE.md`, 2026-11-08.
- **Remove the modules `firecube.ingestor.api` and `firecube.core.api` in v0.2.0 (accepted, 2026-11-08).** Remove `src/firecube/ingestor/api.py` and `src/firecube/core/api.py`. Remove the four stub files `src/firecube/ingestor/api.pyi`, `src/firecube/ingestor/_api_deprecated.pyi`, `src/firecube/core/api.pyi` and `src/firecube/core/_api_deprecated.pyi`. Move the `CHANGELOG.md` entry to `Removed`. Update `CONTRIBUTING.md` and `plans/RELEASE.md`, which still name the old modules. Reason: `plans/DONE.md`, 2026-11-08.

- **Remove the creation of `.tgm` archives in v0.2.0 (accepted, read, 2026-11-10).** Remove `--archive-format tensogram` from `archive create` and its deprecation warning. Keep the restore of existing `.tgm` files, and keep Tensogram as an ingest output format. Move the `CHANGELOG.md` entry to `Removed`. Reason: `plans/DONE.md`, 2026-11-11.
- **Move the `DEFERRED_V020` commands onto the ledger in v0.2.0 (accepted, 2026-11-23, read).** Each of these 18 commands reads the whole run history through a collection method or a full scan. Until then, its storage requests grow with the number of prior runs. The rows are `DEFERRED_V020` in `tests/architecture/test_command_cost_rows.py`. Answer each command from a question method of `ChunkManager`. Then move its row to `COST_TESTED` and add its cost test. Reason: `plans/DONE.md`, 2026-11-25. The commands are:
    - `adopt`, `chunks delete-span`, `snapshot take` and `release diff`.
    - `chunks compact rebuild`, `chunks compact status`, `chunks snapshots rebuild` and `chunks snapshots status`.
    - `chunks claims clear`, `chunks claims list` and `chunks runs abandon`.
    - `release create`, `snapshot restore`, `zarr rechunk` and `zarr upgrade`.
    - `zarr metadata apply`, `zarr metadata list` and `zarr metadata set`.
- **Prune terminal run directories, checkpoint manifests and block versions in v0.2.0 (accepted, 2026-11-23, read).** Version 0.1.9 prunes nothing. Every 10th ledger entry adds one manifest under `.firecube/checkpoint/`. Each changed block adds one block version. Reads go by key and do not slow down, but the bytes grow without a bound. A pruning job must cover `checkpoint/` and `runs/` together. A pruning job bumps the layout version, so every v0.1.9 writer then refuses the store. Version 0.1.9 records no pruning floor. The open design question is in `plans/IDEAS.md`, section 17.
- **Read only the tail of a GenericZarr store, and remove released claim records, in v0.2.0 (accepted, 2026-11-23, recorded).** A GenericZarr run reads the whole time coordinate once. The claim records that a run releases stay in `.firecube/claims/` on S3. The commands that list claims read every one of them. Neither item is re-checked in the code for this entry.

### Open after the export set (2026-11-30)

Internal contributor material. The work is in the plan `2026-11-30-export-set-v2`. Each item is recorded, not scheduled, and none is fixed. The label names the evidence.

- **Three entries of `OPERATION_FUNCTIONS` still name a `ChunkManager` method (found, not fixed, read).** The entries are `clear_claim`, `write_checkpoint` and `delete_span` in `src/firecube/core/errors.py`. The library text of a refusal therefore tells a user to call an internal method. The entry `abandon_run` names `p.chunks.runs.abandon` since this plan. Name the public method of `firecube.Product` for each of the three. The other entries name internal functions of `firecube.core`, `firecube.maintenance` and `firecube.ingestor`, not `ChunkManager` methods.
- **The docstrings of `OPERATION_FUNCTIONS` and `Operation` promise a dotted path (found, not fixed, read).** Both say that the value is the dotted path of a library function. The value of `abandon_run` is the public method plus the CLI command, as a sentence. Change both docstrings to say that the value is the text a library caller reads.
- **The library check of a damaged run in `p.chunks.runs.abandon` is broader than the check of the CLI (found, not fixed, read).** The method refuses without `yes_i_really_mean_it` when the run has event segments and `run.is_damaged` is true or `run.error` is one of the damage texts. The command in `src/firecube/cli/chunks/_runs.py` tests `run.is_damaged` only. A ledger store reads a run with a damaged `run.json` as terminal and keeps the reason. The CLI prompts generically and then passes `yes_i_really_mean_it=True`, so the method does not refuse its call. For such a run the CLI prompt does not warn that the spans leave the records. A direct library call with the default `False` refuses it. Decide whether the CLI takes the same test and shows that warning (inferred).
- **The `zarr multires` command branches on `getattr(result, "plan", None)` (found, not fixed, read).** The branch is in `src/firecube/cli/zarr/_multires.py`. The command can branch with `isinstance(result, MultiresPlan)` once the CLI may import the type. The `--dry-run` option alone does not narrow the union `MultiresResult | MultiresPlan`.
- **A copy or a pickle of `NodeDiff` or `ZarrValidation` raises `TypeError` (found, not fixed, ran).** Both hold a `MappingProxyType`, which `copy.deepcopy` and `pickle` refuse with `cannot pickle 'mappingproxy' object`. Both types were dataclasses with mutable mapping fields before this plan. Add `__reduce__` or `__deepcopy__` if a caller needs a copy.
- **The guard corpus has no `release diff` case (found, not fixed, read).** The harness an untracked record has six `snapshot diff` cases and no `release diff` case. A change to a type that `release diff` returns passes the comparison unseen. Add a case before the next such change.
- **`StorageConfig` stays internal (decided, read).** The page check `tests/sdk/test_reference_pages_stay_generated.py` exempts `StorageDriverConfig.from_storage_config` and `StorageDriverConfig.from_storage_config_or_default`, because both name it and only boundary code calls them. Revisit when a public signature takes a `StorageConfig` for a user.
- **`chunks delete-span` costs more storage calls than at the release baseline, and it stays in `DEFERRED_V020` (measured, 2026-11-30).** The seeded cube of `tests/unit/test_resume_guard_enforce_op_counts.py::test_cost_chunks_delete_span_pins_calls` costs 145 storage calls on `fsspec`. The same test at `c12827b6` counts 132. `delete_span_plan` lists every span through `list_spans`. The cost therefore grows with the history. It stops growing when the command moves to a question method. The entry "Move the `DEFERRED_V020` commands onto the ledger in v0.2.0" holds that work.

### Open after the public Product surface (2026-11-29)

Internal contributor material. The work is in `plans/DONE.md`, 2026-11-29. The label names the evidence. The plan is `2026-11-29-product-surface`.

- **Chunk deletion lets a successor publish after the last check (found, not fixed, read).** The claims `delete_chunks` and `delete_spans` do not exclude writers. A successor can cost payload. The deletion can then raise `StalePlanAfterDeletionError`. A late publication after the last record check, or a `storage_only` deletion, is outside detection. The race predates the plan. A fix changes the concurrency rules of every deleting caller (inferred). Evidence: `DeletionEngine._refuse_stale_plan` in `src/firecube/core/controlplane/deletion.py` and `ManifestWalWriter._refuse_changed_since` in `src/firecube/core/controlplane/_wal_writer.py`.
- **A deletion plan binds a write timestamp, not a write identity (found, not fixed, read).** A successor with the same timestamp, status and extent passes the check. The fix stores the writing event id for each key in the checkpoint and the projection, and bumps the layout (inferred). Evidence: `record_generation` in `src/firecube/core/controlplane/_wal_writer.py`.

### Open after the staged merge (2026-11-28)

Internal contributor material. The work is in `plans/DONE.md`, 2026-11-28.

- **The conditional put of a merged chunk-sized object was not run against a real Ceph store (recorded, not run).** The `s3` test lane runs on moto only. Moto honours `If-Match` and `If-None-Match` on both drivers. No Ceph row exists for the merge. To close this entry, run a staged resume over a partly written chunk on a Ceph store. Run it with the `fsspec` driver and with the `obstore` driver.
- **The growth diagnostic is shadowed for a clipped unit written only in part (found, not fixed, read).** A staged run that writes a clipped unit only in part gets `written only in part` when the target outgrew the workspace extent. The run never gets `staged promotion refused, target untouched`, which names both extents. `verify_promotion` in `src/firecube/ingestor/runtime/zarr/write_session.py` runs the coverage refusal first. `_promotion_keys` reaches `require_target_within_clipped_units` later. The refusal is effective and the target stays untouched. Only the diagnostic is poorer. The cost to fix is one extra target read before the coverage check (inferred). Probe: workspace shape (3, 4), target shape (4, 4), chunks (4, 4), and only workspace slot 0 written.

### Open after the Python surface (2026-11-27)

Internal contributor material. The work is in `plans/DONE.md`, 2026-11-27. Each item is recorded, not scheduled, and none is fixed. The label names the evidence.

- **Overlapping concurrent `resume_existing` runs over one window can overwrite each other (found, not fixed, read, accepted as a limit by the maintainer on 2026-11-27).** A DirectZarr resume reads which slots complete runs cover once, at the start of its session. Two resume runs over the same window both see the slot as free, and both write it. The guard has always admitted active resumes over the same window (the `if resume_existing:` branch of the active-run case in `src/firecube/ingestor/runtime/resume_guard.py`). Before the skip existed, both runs wrote every slot, so the exposure is not new. The cost to fix is high (inferred): it needs exclusion over overlapping runs. That is claim machinery, and it needs its own plan.
- **A direct `resume_existing` run is refused when a legacy 1d `WriteIntent` has a negative time index (found, not fixed, read).** `_drop_written_slots` in `src/firecube/ingestor/templates/direct_zarr.py` raises `ConfigurationError`. The refusal applies only while the resume skip is active: `resume_existing` without `force_reingest`, and the coverage of complete runs is not empty. A first resume with no completed coverage is not refused. The writer resolves a negative index only at write time, so the skip cannot judge it. A plugin must emit an absolute slot, or the run must use `force_reingest`. A staged run resolves the index to an absolute slot. It skips the slot only when the coverage includes it. The cost to fix is small (inferred): resolve the index before the skip in direct mode.
- **The footprint-filtered replay returns no overlapping span for a span-key collision (found, not fixed, ran by a probe of the maintainer's handoff).** `_replay_ledger_state` in `src/firecube/core/controlplane/_projection.py` and `_effective_run_entries` in `src/firecube/core/controlplane/repo.py` filter by footprint. For two spans with one key, the overlap question then answers an empty list, with no checkpoint at all. The checkpoint reader answers like the unfiltered fold. The checkpoint side is fixed (decision of 2026-11-27): the checkpoint finds an earlier copy of a key whoever owns it. A checkpoint written before that fix has summary version 3. The reader replays it and rebuilds it from entry 1 under summary version 4 (`SUMMARY_VERSION` in `src/firecube/core/controlplane/_checkpoint.py`). Stores of v0.1.8 have no checkpoint, so only development stores are affected. The entry "Two public span calls can produce one span key" in the section "Open after the ledger layout (2026-11-25)" holds the key format. The cost to fix is a change in the filter (inferred): keep a span that shares a key with a span in the footprint.
- **`force_reingest` leaves the spans of the first run `active` in the output with `include_replaced=True` (found, not fixed, recorded in the handoff verification, not rerun).** The spans of the replaced run read `active` and carry no `replaces` field. The replacement is recorded. The listing does not show it. The case was out of scope for the plan.
- **`workspace=` with `cleanup_workspace=True` removes the whole directory that the caller names (found, not fixed, read).** The engine removes the workspace directory when the run ends. This behaviour is older than `p.ingest`. The method makes it reachable from Python, and its docstring does not warn (`src/firecube/_api/ingest.py`). The cost to fix is small (inferred): warn in the docstring, or refuse a workspace that is not empty.
- **A `Product.ingest` handle on an unlabelled store keeps its URI label when another handle stamps the store first (found, not fixed, read).** The handle raises `ProductLabelMismatchError` on its next ingest. The refusal is false but safe. The caller opens a new handle. The cost to fix is small (inferred): read the recorded label again before the refusal.
- **The log line on standard output ahead of the JSON of `snapshot diff -f json` causes the recorded flake of the fast lane (found, not fixed, read).** The evidence is in the entry "One fast-lane run in three failed under `-W error::DeprecationWarning`". That entry is in the section "Open after the closing of the ledger branch (2026-11-26)" and now names the cause. The cost to fix is small (inferred). Send the log line to standard error. Or read the last JSON document of the output in the tests.
- **Two tests pin refusals that no public method accepts any more (recorded, read).** The tests are `tests/integration/test_zarr_metadata_command.py::test_upgrade_library_call_refuses_a_write_mode_or_execution_params` and `tests/integration/test_zarr_rechunk_command.py::test_library_call_refuses_write_mode_execution_and_scratch_in_target`. They call the maintenance functions of `zarr upgrade` and `zarr rechunk` with `write_mode` or `execution`. The methods `p.zarr.upgrade` and `p.zarr.rechunk` take neither. The maintainer decides whether to keep or to drop the two tests.

### Open after the ledger layout (2026-11-25)

Internal contributor material. The ledger layout and the cost gate are in `plans/DONE.md`, 2026-11-25. Each item is recorded, not scheduled, and none is fixed. The label names the evidence.

- **A damaged frozen segment of a complete run has no recovery path (found, not fixed, ran).** One `events-*.jsonl` of a complete run holds a garbage line. `chunks runs abandon --run-id` exits 0 and leaves the run `complete`, because an abandon after a completion changes nothing. The abandon command that the refusal prints is a dead end. The row `test_abandon_by_id_recovers_a_damaged_run_and_ingest_then_succeeds[segment_garbage_line]` in `tests/integration/test_damaged_run_records.py` is a strict `xfail`. Remove the mark when the recovery of a damaged complete run is decided and built. The maintainer must decide that recovery. A DirectZarr resume with `resume_existing` now reads which slots complete runs cover. It therefore refuses a store with a damaged complete-run segment too, and its refusal names the abandon command. That command cannot recover this run. `force_reingest` is no recovery either: the test `test_a_damaged_segment_of_a_complete_run_is_refused_with_the_abandon_command` pins that a `force_reingest` append is refused on the same store. A probe found that `force_reingest` on a damaged complete run fails later, during replacement planning.
- **Two public span calls can produce one span key (found, not fixed, read).** The key is `span_<run_id>_<batch_id>_<group>` (`src/firecube/core/controlplane/types.py`). The calls (run `a`, batch `b`, group `c_d`) and (run `a_b`, batch `c`, group `d`) both give `span_a_b_c_d`. With an old overwrite-only carrier, the fast overlap answer can then be empty where a full replay returns the span. The collision exists on the base commit. A fix refuses the separator in a part, or encodes it.
- **A refused plain rerun reads the whole run history after a failed run that wrote a span (named exception, read).** The failed-run lookup in `ResumeGuard._failed_run_ids` calls `list_runs`. The cost gate names it as the one exception to the flat-cost rule (maintainer's decision, 2026-11-25). The exception does not end when no failed run holds a span. The checkpoint keeps a failed count that only grows (`Fold.fold` in `src/firecube/core/controlplane/_checkpoint.py`). A failed attempt can write a span, and the same run id can then succeed. The count stays at 1, `failed_runs_may_hold_spans` answers True, and each refused rerun reads the history before it finds no failed run. The checkpoint records a count, not the ids. No fix is built. The maintainer ruled again on 2026-11-27 that the behaviour and the exception stay.
    - A bounded lookup was designed on 2026-11-25 and stopped. It cannot give today's answers, because today's answer depends on three things that the ledger does not hold.
    - First, the order of two records of one key follows `started_at` of `run.json`, and a restart rewrites that field.
    - Second, `list_spans` drops an active span when a later-started run has an active span of the same group, time bounds and slots. This holds across the whole history, spans of abandoned runs included.
    - Third, the history read raises `ControlPlaneCorruptionError` for a damaged run anywhere in the history.
    - A lookup that reads only the failed runs would name spans that today's answer hides. It would also not raise for damage elsewhere.
    - A decision that redefines the question on the ledger would allow a bounded lookup. One example: the listed records of the failed attempt that `run.json` names, and of the earlier attempts of that run.
- **A store that holds overwrite-only spans needs a new step (found, not fixed, read, inferred for development stores).** The spans come from the first ledger recorder of this branch, and from partial replacements of v0.1.8. The upgrade persists the trims that these spans lost, for a store of an older layout. A development store that is already on the ledger layout gets no such step. Its first later partial replacement can restore an old span over its full range. A command or an upgrade step for these stores is open.
- **A deletion admitted before an ingest starts keeps its claim while the ingest writes payload (found, not fixed, read).** An ingest checks only the exclusive maintenance claim (`check_exclusive_maintenance` in `src/firecube/ingestor/runtime/base.py`). The deletion holds a different claim. Both write at once. The same window exists on the base commit. No fix is designed.
- **A failed restore whose own failure record also fails leaves a foreign failed entry in a legacy store (found, not fixed, read, consequence recorded).** `_record_unnumbered_failure` in `src/firecube/maintenance/archive/restore.py` suppresses its own error. If the record fails, `MaintenanceRun` numbers the failure, and the next upgrade stops at that entry. The behaviour fails closed. No automatic recovery exists.
- **A killed restore can leave a multi-shard ledger that is no prefix (recorded, not re-read in the code).** After a kill and a stale sweep, a writer can complete against a ledger that lacks entry 1. Only a later restore completes the copy.
- **The `s3-versions` inventory still lists `schema.json` (found, not fixed, read).** `_version_inventory` in `src/firecube/maintenance/release/versions.py` skips only the keys that `excluded_from_inventory` names, and that function does not name `schema.json`. The digest inventory skips it, because the upgrade rewrites it. Skip the key in the version inventory too.
- **`chunks runs list -f json` does not carry `ledger_number` (found, not fixed, read).** `RunInfo.ledger_number` exists. `src/firecube/cli/chunks/_runs.py` builds the JSON field by field and leaves it out. Decide whether the command needs it, then add it.
- **A scrub lists the chunks of every product (found, not fixed, read).** `run_scrub` in `src/firecube/core/zarr/scrub.py` calls `create_deletion_plan()` with no filter. It then replaces the chunks of the plan. The first call lists every span of the control plane. The cost gate does not cover `run_scrub`.
- **A Tensogram restore into a local target that holds only `.firecube/` keeps the old ledger and checkpoint (found, not fixed, read, consequence inferred, 2026-11-25).** `_prepare_target` in `src/firecube/core/archive/tensogram/restore.py` returns before `clear_target` when the target holds nothing else. The restore then replays its runs beside the old `ledger/` and `checkpoint/`. The old checkpoint can then give coverage that the restored data does not have. A target that holds payload is cleared. No test covers this case.
- **`firecube_tail_generation` is not a reserved array attribute (found, not fixed, read, consequence inferred, 2026-11-25).** `RESERVED_ARRAY_ATTRS` in `src/firecube/core/zarr/_reserved_attrs.py` omits it. A plugin spec or `zarr metadata set` can therefore write it. A GenericZarr run reads it to decide whether its cached time coordinate is still valid (`_tail_generation` in `src/firecube/ingestor/runtime/zarr/append_order.py`). A written value can make a stale cache pass the check. Add the name to the set, and add a test.
- **Staged promotion can restore an older generation and length of the time coordinate (found, not fixed, read, consequence inferred, 2026-11-25).** The trigger needs a concurrent writer. Its cleanup of a failed batch truncates the tail and sets a new generation after the workspace was seeded. `StorageSession.upload_tree` in `src/firecube/core/storage/session.py` then publishes the `zarr.json` of the workspace. It skips that file only when the stored first axis is at least as long (`_should_skip_upload_tree_zarr_json`). The published file carries the old generation and length. A later resume run can trust a time coordinate that no longer exists. No test reproduces it.
- **An exclusive create of zero bytes through `s3fs` is unconditional (found, not fixed, read in `s3fs`).** `S3File.commit` calls `touch` for an empty buffer, with no `IfNoneMatch` condition. `FsspecAtomicWriter.write_atomic` in `src/firecube/core/filesystem/fsspec_backend.py` opens the file with mode `xb`. An empty create-if-absent on S3 then replaces an existing object. Whether Firecube writes an empty object this way is not checked. The non-empty create is conditional.
- **`RevisionReaderNotBoundError` was neither exported nor documented (closed, read, 2026-11-30).** `ProductRecords.list_applied_metadata_revisions` in `src/firecube/core/product/records.py` raises it for a product that the top-level `firecube.open_product` did not open. `firecube.errors` now exports the name, and `docs/reference/exceptions.md` documents it.
- **A resumed attempt that joins an earlier attempt loses the producer of its earlier segments (found, not fixed, read, consequence inferred).** `LedgerRunWriter._inherit_footprint` in `src/firecube/core/controlplane/_ledger.py` replays the earlier segments through `_note_footprint`. Only `append` sets the producer. The ledger entry then carries the producer of the new events only, or none.
- **A read scope on an absent control root can advance when a writer creates the store (found, not fixed, read, ran by probe, 2026-11-25).** The scope is `ChunkManager.history_read_scope`, which uses `run_entries_cache_scope` in `src/firecube/core/controlplane/repo.py`. The first span question on a store with no control root returns before it caches an empty run listing. A second manager then creates the store. Later questions in the same scope read the new runs, so overlap and span-of-run answers change inside one scope. The probe printed `[]` before and `span_one` after (ran by probe). A second thread can also bypass the fresh pin, because `_layout` reads the shared `_layouts` cache before it reads the fresh set of the scope (read). The fix is open.
- **`list_runs` in a read scope is not pinned to the head of the span questions (found, not fixed, read, ran by probe, 2026-11-25).** `ManifestRepository._list_run_entries` lists the run directory at the first call of the scope. A second manager can complete a run after a span question pinned head 1 and before that first call. The listing then includes the later run, and span questions still answer at head 1. The probe printed `one` as complete and `two` as started (ran by probe). The scope has no single boundary for the run listing and the ledger view. The fix is open.

### Open after the storage listing fixes (2026-11-26)

Internal contributor material. Two driver fixes of 2026-11-26 changed the listing cost: the directory probe of the `obstore` driver, and `FsspecFilesystem.ls` on S3 for an absent directory. Each item is recorded, not scheduled. The label names the evidence.

- **A staged ingest on the `obstore` driver lists 16 names under `.firecube/` at every size (found, not fixed, measured on moto).** The `fsspec` driver lists 2. The count is flat from 10 to 1,000 claims, and before the fix it grew to 17,002. 14 of the 16 names come from seven `exists` probes of `.firecube/` in the preflight of `_ensure_product_control_root` in `src/firecube/core/controlplane/repo.py`. Each probe returns `product.json` and `schema.json`. `obstore` 0.11 and 0.12 have no max-keys option, so the driver cannot ask for one entry. A cheaper probe, such as a head request on a known key, removes the names. The seven-probe count comes from the evidence and was not recounted in the code.
- **On `obstore`, an existence probe of a directory with over 1,000 children costs one request per 1,000 (found, not fixed, measured at 1,500 children).** The delimiter listing reads every page. `exists(runs_dir)` before `ls(runs_dir)` in `src/firecube/core/controlplane/_wal_reader.py` (near line 406) then doubles the pages of the runs listing above 1,000 runs. The doubling is inferred from the wide probe and is not measured above 1,000 runs. Two other callers probe a wide directory and then list it: `exists(chunk_dir)` in `src/firecube/core/zarr/validation.py` and `exists(records_dir)` in `src/firecube/core/controlplane/metadata_snapshots.py`. Dropping the `exists` is a change in each caller.
- **The S3 branch of `FsspecFilesystem.ls` copies the body of `s3fs` `_ls` and calls private `s3fs` methods (found, recorded, read).** The file is `src/firecube/core/filesystem/fsspec_backend.py`. It uses `_lsdir`, `_find_bucket_key`, `_fill_info`, `_parent`, `set_session`, `get_s3`, `req_kw`, `version_aware` and the `dircache`. A change in these names or in the copied body can break the branch. It was checked on `s3fs` 2025.9.0 and 2026.6.0 (ran). The lookup of an absent directory costs 2 requests (read, as the audit of the ended plan gave it, not run again). `_iterdir` appears only in a comment. A guard test compares the answers with raw `s3fs`. Add a version guard if the supported `s3fs` range widens.
- **The exact-key lookup of an absent directory assumes the order of S3 listings (found, recorded, read).** `_s3_entries_beside` in `src/firecube/core/filesystem/fsspec_backend.py` sends one request with `MaxKeys` 1 and the exact key as prefix. It assumes that S3 lists keys in binary order. On a versioned bucket it also assumes that the newest object version comes first, a deletion marker included. Moto and the documented S3 contract agree. Ceph RGW was not tested.
- **Raw `s3fs` `walk` and `find(maxdepth=...)` still list the parent of an absent directory (found, recorded, read).** They call the `_ls` of `s3fs`, and the adapter does not intercept them. No hot path reaches them with an absent run directory. That statement comes from a review of the callers. It is not a test.
- **The cost rows of CI cannot see a cost that exists only on S3 (recorded, ran).** They run on local disk, where listings do not page and no parent fallback exists. Only the request-count campaign on moto and Ceph sees such a cost. The first CI rows on moto, for `obstore` and `fsspec`, were added on 2026-11-26. A row on moto should exist for every hot path at more than 1,000 prior runs. The hot-path rows at 1,010 prior runs are not in CI, because the build takes over an hour.
- **The `fsspec` fix costs requests where an old side effect used to answer (measured on moto, 2026-11-26).** The old lookup of an absent directory listed and cached its parent. Later calls read that cache.
    - Slot-range ingest costs 1 request more at every size, a head request of `product.json`: 151 to 152 at head 20.
    - Before the first checkpoint, at head 3, the refused rerun costs 57 requests, from 54, and the slot-range ingest 160, from 159.
    - `refresh=True` on an absent child now drops the cached parent listing. Later calls that it used to answer cost 1 request each.
    - The `obstore` rows do not change.
- **The first write after the upgrade of an old store is bounded by 5R + 512 requests (measured on moto, 2026-11-26).** R is the number of old runs. At R = 1,000 the first write measured 5,430 requests on `fsspec` and 5,401 on `obstore`. The bound at R = 1,000 is 5,512. The formula counts one scan of the runs. It adds a directory listing, the segment reads and one entry create for each ended run. It adds up to 256 checkpoint bucket writes and a fixed overhead. The bound replaced an earlier bound that the measurement exceeded.
- **Two commands outside the cost rows still grow with the number of runs, by design (recorded, measured on moto, 2026-11-26).** `adopt --dry-run` scans the runs to decide whether the store is a product. It took 45 requests at 10 prior runs and 1,036 at 1,000 on `fsspec`, and 44 and 1,035 on `obstore`. A stale-claim sweep over every slot took 20 and 1,011 requests on `fsspec`, and 19 and 1,010 on `obstore`. Before the change it took 18 and 1,009. Both rows belong to the `DEFERRED_V020` class.

### Open after the closing of the ledger branch (2026-11-26)

Internal contributor material. The fixes of the closing work are in `plans/DONE.md`, 2026-11-26. Each item is recorded, not scheduled, and none is fixed unless it says so. The label names the evidence.

- **An upgraded store reads the whole history on each plain rerun after any old failed run (found, not fixed, read, measured).** The upgrade counts every old failed run as one that may hold spans (`failed_with_spans` in `src/firecube/core/controlplane/_checkpoint.py`). It does so whether the run wrote a span or not. The count never goes down. A refused plain rerun then lists the runs (`ResumeGuard._active_failed_run_spans` in `src/firecube/ingestor/runtime/resume_guard.py`). The maintainer's exception of 2026-11-25, in the entry on the failed-run lookup above, covers only a failed run that wrote a span. The upgrade case is wider, because one old failed run of any kind is enough. The numbers were measured on a store that this version wrote. With no failed run, a refused rerun made 0 run reads. With one failed run that held a span, it made 24 run reads at 20 prior runs and 204 at 200. They do not measure an upgraded store. The cost rows pin `True` as the safe answer, and no cost row has a failed run.
- **The stale sweep releases the claims of a run by run id, not by attempt (found, not fixed, read, never run).** `_retire_attempt_claims` in `src/firecube/core/controlplane/manager.py` goes by run id. After a restart, the old attempt is stale and the new attempt is live under the same run id. A stale claim of the live attempt could then be released on behalf of the old attempt. The sweep classifies a run from the marker listing that it captured at its start. It no longer lists a run as abandoned when that listing shows a live successor (`plans/DONE.md`, 2026-11-26). A successor that starts after the listing can still be reported as abandoned, as the entry on the sweep report below records. The release is unchanged. No test reaches it.
- **An interrupted upgrade that an older writer outlives is unsupported (ruled misuse by the maintainer on 2026-11-26, ran).** A v0.1.8 writer was active during the first write of this version, and the upgrade died after its fence. The older run then ended. Every writer of this version is locked out of the store, and v0.1.8 cannot read its spans. v0.1.8 can still write the store. The code does not change. The refusal now names the run and the cause. It points to the section "An upgrade interrupted while an older writer ran" in `docs/operations/chunk-manager/recover.md`. That recovery was run by hand on a store in a local directory. The result equalled a control store with no crash. Object stores were not tested.
- **Two writers that join different upgraded runs share a commit token (found, not fixed, ran).** `_commit` in `src/firecube/core/controlplane/_ledger.py` builds the token `<kind>:<attempt>`. Every run that the upgrade carries over has the attempt `LEGACY_ATTEMPT`. Two such runs that end at the same ledger head build the same token. `Ledger.append` hands the second writer the entry of the first. The second completion raises `RunAlreadyTerminalError`, and its `run.json` stays `started`. The likelihood is low for ordinary ingestion. The closing work made the legacy abandon token run-specific, and left the commit token. The handoff of 2026-11-27, "legacy commit token collision", holds the cost and the smallest fix.
- **A run that two competing upgraders refuse can name a run that ended before the fence (found, not fixed, ran).** The raise sites near lines 340 and 537 of `src/firecube/core/controlplane/_upgrade.py` reach this in two interleavings. The message then says "ended after that". The sequential wedge of the recovery page reaches neither site. A fix words the refusal of a competing scan without a chronology.
- **The refusal for a changed `schema.json` still says "Run the command again." (found, not fixed, read).** The text is near line 273 of `src/firecube/core/controlplane/_upgrade.py`. The new refusal for an interrupted upgrade does not say it.
- **The sweep can report a run as abandoned when its successor started after the sweep listed the markers (found, not fixed, ran).** `_sweep_attempts` in `src/firecube/core/controlplane/manager.py` decides that a run is live elsewhere from the marker listing it already holds. A second process that restarts a stale run after that listing is not in it. The sweep then lists the run as `abandoned` while the successor is live. A fix reuses the run record that the sweep already reads for the settled attempt, with no new storage call.
- **A renewed attempt keeps its old tombstone in the sweep (found, not fixed, read).** The `RENEWED` branch of `_sweep_attempts` continues before it appends to `settled_runs`. The old tombstone stays. The behaviour is older than the closing work.
- **A legacy tombstone with the old abandon token gets a second abandon after a restart (found, not fixed, read).** A marker of an upgraded run that was tombstoned and numbered under the old token gets a second `abandon` entry under the new token. The earlier entry still decides the outcome. Only a store written by an unreleased state of this branch can hold such a marker.
- **The remote mirror write route has no focused test (found, not fixed, read).** The closing work removed the test of the remote mirror together with `_mirror_attrs`. `_open_store_for_mirror` in `src/firecube/core/controlplane/manager.py` now has no row of its own that opens a remote store.
- **A span removal whose record fails still completes (found, not fixed, read).** `delete_spans` and `execute_deletion` in `src/firecube/core/controlplane/deletion.py` collect a `ManifestError` of the span removal in a list. They then record the maintenance run complete after the payload was filled. The new `ReplanLimitError` joins that list. The pattern is older than the ledger.
- **After an explicit abandon, the tombstoned marker blocks admission for 120 s after the last heartbeat (found, not fixed, ran).** A sweep earlier than that returns an empty result. The operator is told to wait. The refusal text in `src/firecube/core/controlplane/manager.py` and the page `docs/operations/chunk-manager/delete.md` both say 120 s. What stays open is the wait itself.
- **A writer that joins an attempt starts no marker heartbeat (found, not fixed, read).** A maintenance run that a new process resumes works under a stale marker (`src/firecube/core/controlplane/_ledger.py`). Only its exclusive claim keeps the sweep away.
- **After a restore, no checkpoint exists until a later write (found, not fixed, ran).** The restore skips `checkpoint/`, and readers replay the whole ledger. The next write makes a checkpoint when the restored ledger is longer than 20 entries. A ledger of 33 entries had no checkpoint after the restore, and entry 34 wrote one. A shorter ledger waits for a multiple of 10 (`checkpoint_hook` in `src/firecube/core/controlplane/repo.py`).
- **A writer kept after a failed `finalize` keeps its heartbeat thread (found, not fixed, read).** In a long-lived process, a dead attempt's marker then stays fresh (`src/firecube/core/controlplane/_wal_writer.py`). A CLI run ends with its process. The Python writer API makes this case ordinary.
- **The upgrade removes other manifests after its check that no one else finished (found, not fixed, read, reasoned).** A checkpoint that another process publishes in between is removed while the hint names it. Answers stay right and cost grows (`src/firecube/core/controlplane/_upgrade.py`).
- **The cost gate has no check that its table only shrinks (found, not fixed, read).** The docstring of `tests/architecture/test_command_cost_rows.py` says the table only shrinks. A check at about lines 775 to 780 finds a row that matches nothing. A row that someone adds is unchecked. The table holds 57 commands, of which 4 are `COST_TESTED`, 18 are `DEFERRED_V020` and 13 are `NO_HISTORY_OBSERVED`.
- **Maintenance code calls the private `_scan_runs` and `_list_run_journals` of `ChunkManager` (found, not fixed, read).** The count is 11 call sites outside `manager.py` (ran, grep, 2026-11-26). A public question method on the manager would replace them.
- **Three modules of the control plane are large (found, not fixed, measured).** On 2026-11-26, `manager.py` had 3,973 lines (3,177 at the base of the ledger work), `_ledger.py` 2,018 lines and `_checkpoint.py` 1,838 lines. `_sweep_attempts` is about 172 lines. `plans/STYLE.md` says to split before adding more.
- **Some added test rows assert too little (found, not fixed, read).** The row `test_bypass_flag_clears_existing_span_block` in `tests/unit/test_resume_guard.py` asserts nothing beyond "no exception". The refusal row `test_the_admission_refuses_on_every_marker_while_it_stays` in `tests/unit/test_controlplane_ledger.py` matches the text with `match="a"`. Twelve more rows assert only that an error is raised. About 42 of 290 added rows were read, and a script screened the rest. Eight rows added with the storage listing fixes pass with their fix reverted (ran for one, reasoned for the rest). One of them is the row on the single request of an absent S3 child. The row on the `direct` half of the staged coordinate check is another.
- **Two tables of claim and admission categories are defined twice (found, not fixed, read).** The marker-covered categories are `_MARKER_COVERED_CATEGORIES` in `src/firecube/core/controlplane/repo.py` and `MARKER_COVERED_CATEGORIES` in `src/firecube/maintenance/_run.py`. The admission table is `_ADMISSION_CLAIM_DOMAINS` in `manager.py` and `ADMISSION_CLAIM_DOMAINS` in `_run.py`. That makes four definitions. A gate checks that each pair agrees. One definition for each table would remove the gate.
- **The rename of `list_chunks` to `list_spans` stopped at the manager (found, not fixed, read).** The repository method is still `list_chunks`, with 8 callers in `manager.py`, `deletion.py`, `_wal_writer.py` and `recording.py`. The replacement listing of a force reingest in `src/firecube/ingestor/runtime/recording.py` stays on it. The mapping to `list_spans(include_replaced=True, group=...)` returns the span of a later failed run, not of the run that replaced it. The earlier plan decided on 2026-11-23 to keep it until the replacement listing is rebuilt from the ledger.
- **One fast-lane run in three failed under `-W error::DeprecationWarning` (found, not fixed, ran).** A JSON log line stood ahead of the JSON document of `snapshot diff -f json`. The failure came once in three runs of the fast lane. In the first gate run of the ended plan, the same lane also failed once on `test_metadata_apply_applies_the_step_once_over_untouched_chunks[v2]`. Both are flakes of the lane. The same log line causes the second flake. The test parses the whole output with `json.loads` (`tests/integration/test_zarr_metadata_command.py`, read). No fix is designed. The race lane is separate and fails 30 of 30 tests by design (read, `plans/TEST.md` and the audit of the ended plan). It is outside every gate lane.
- **Two methods have no caller in `src/` and tests depend on them (found, not fixed, read, ran).** They are `ChunkManager.time_coverage_summary` in `src/firecube/core/controlplane/manager.py` and `read_run_segment` in `src/firecube/core/controlplane/_wal_reader.py`. Remove them together with their tests.
- **A damaged complete run has no recovery path, and the maintainer has not decided one (open decision).** The row `test_abandon_by_id_recovers_a_damaged_run_and_ingest_then_succeeds[segment_garbage_line]` fails on purpose. The first entry of the section "Open after the ledger layout (2026-11-25)" holds the evidence. The fast lane and the warning lane of the closing work pass when this row is their only failure (`plans/DONE.md`, 2026-11-26).
- **An abandon of a damaged run without event segments exits 2 and writes no terminal record (found, not fixed, read).** The printed abandon hint omits the confirmation flag. The CLI asks for confirmation on every single-run abandon. Set the flag on every executable hint, and update the tests that assert its absence (`src/firecube/core/controlplane/repo.py`, hint rendering).
- **The public run writer accepts `''`, `'.'` and `'..'` as run ids (found, not fixed, ran).** `_validate_run_id` rejects them, but the entry point in `src/firecube/core/controlplane/events.py` does not call it first. An empty id wrote `runs/run.json`, and `'..'` wrote `.firecube/run.json`. Check the id before the upgrade and before any path is built.
- **`replaces_index_ranges` is visible in span metadata and the specification does not name it (found, not fixed, read).** Add the field to `docs/reference/control-plane-spec.md`, or hide it from the metadata.
- **An archive taken while writers run can lack an entry below the hint (found, not fixed, read).** The archive then holds a ledger with a gap. The code path was read by the audit of 2026-11-25 and not run again.
- **`write_checkpoint` stamps `product.json` on a store without a label (found, not fixed, read).** A direct library call on an unlabelled store writes the file before the early return for a store with no ledger. The CLI cases have a recorded label (`src/firecube/core/controlplane/manager.py`).
- **A hand-made or pre-ledger claim on a group that is not stored is not read by the admission (found, not fixed, read).** The admission reads claims by computed key for stored groups only (`ADMISSION_CLAIM_DOMAINS` in `src/firecube/maintenance/_run.py`). A claim on a group that no store holds yet is not read.
- **The append cost baseline was loosened to "recorded plus claims taken" (recorded, measured).** `test_append_ingest_requests_stay_within_recorded_baseline[10]` measures 789 requests against 711 recorded. The marker fence adds one marker read for each marker-covered claim. The count is constant per slot and does not grow with the history. A tighter bound needs a cheaper fence.
- **Notes on the two listing fixes that are in no other entry (found, not fixed, read).** After the `fsspec` fix, `info()` of a name beside an absent directory comes from a `HeadObject`, so keys beyond `name`, `size` and `type` differ. A throttled or denied fallback listing makes `ls` of an existing file raise `FileNotFoundError`, as `s3fs` did. In staged mode, the cached copy of the target's time coordinate lives for the whole run. A change of its values by another writer at the same length goes unseen.
- **Plan-style labels remain in tests outside the gate (found, not fixed, ran).** Task labels such as `T4b` and `T17` remain in `tests/architecture/test_storage_redaction.py` and in `test_storage_flows.py`, `test_storage_driver_config_boundary.py` and `test_storage_type_coherence.py`. They remain in `tests/cli/test_chunks_manager_typed.py`, `tests/sdk/test_facade_exports.py`, `tests/integration/test_phase2_behavior_preserved.py`, `tests/integration/test_obstore_streaming_upload.py` and `tests/unit/test_index_spec.py`. In `tests/unit/test_resume_guard_enforce_op_counts.py`, the text "Tagged e2:" and the label "p1" remain. Two comments are of the same kind. One in `tests/unit/test_chunk_manager.py` "names the node whose code makes it pass". One in `tests/unit/test_controlplane_checkpoint.py` says "the question methods arrive with that node".
- **Comments that cited a rule number lost their pointer (found, not fixed, read).** The rename stripped "rule 17" and similar from comments, for example in `tests/integration/test_archive_restore_audit.py`. Where the spec is meant, the tests now say "spec rule N". Elsewhere the pointer into `docs/reference/control-plane-spec.md` is gone, and the rule text is still there.
- **The lint gate for plan tags is line-based (recorded, read).** `tests/architecture/test_no_planning_notation_leaks.py` does not see adjacent split string literals. It flags tag-shaped data strings. It scans no file that is not `.py` under `tests/`.
- **A docstring names a class that no longer exists (found, not fixed, read).** The docstring near line 739 of `tests/architecture/test_cli_boundary.py` names `ClaimService._claim_path_for`. It must say `FilesystemClaimService`.
- **A docstring compares with nothing (found, not fixed, read).** The sentence "as the checkpoint did" near line 1233 of `src/firecube/core/controlplane/repo.py` no longer compares anything. Remove the clause.
- **Three comments still say "compact cache" (found, not fixed, ran).** They are in `tests/fixtures/stores/build_store.py` (line 8), `tests/integration/test_pipeline_manifest_creation.py` (line 51) and `tests/integration/test_run_record_backward_compat.py` (line 443). The output, the errors and the pages say "checkpoint".
- **Three wording notes on the operator pages remain (found, not fixed, read).** In `docs/operations/chunk-manager/post-crash-recovery.md`, "Its new process is writing" overstates what `Skipped fresh:` proves. "May still be writing" is accurate. The example block with an invented run id has no "For example:" label. In `docs/operations/chunk-manager/recover.md`, "In the cause of the refusal" reads badly. "In this case" is clearer.
- **The recovery of an interrupted upgrade has three limits (found, not fixed, ran).** Step 5 did nothing in the wedge that was tested, because the crash came before any checkpoint. A crash after a partial checkpoint was not run. Step 7 removes a `.firecube-claims.lock` inside `runs/<fence run id>/`, which the page does not mention. The removal is harmless. The foreign ledger entry that step 3 refuses was synthetic, a copy of entry 1 with its `op` rewritten.
- **Four `Fixed` entries of `CHANGELOG.md` describe corrections to an unreleased layout (found, not fixed, read).** A reader of the release sees fixes of a state that no release held. They could fold into the `Changed` entry of the layout.
- **The process-replaced entry of `CHANGELOG.md` names the refused completion as the place of detection (found, not fixed, read).** A failure record or a maintenance failure check can also detect it. The entry is narrower than the code and not false.
- **The test budget of the ended plan was overrun (recorded, measured).** The plan added 13,153 test lines against a budget of 4,500, raised once to 8,000. The closing work added 672 lines against 800 (`plans/DONE.md`, 2026-11-26). The overrun of the ended plan was in no file of the repository until now.
- **14 commit subjects of the ended plan are too long, and a fixture recipe needs a missing builder (found, not fixed, read).** The subjects run 72 to 84 characters. The recipe of `tests/fixtures/stores/README.md` needs a builder that the base commit does not have.
- **Two test names of the branch state no expected outcome (found, not fixed, unverified).** The end report of the ended plan names the defect and no test. No file records which two tests it meant. The checklist in `plans/TESTING_STANDARDS.md` requires that a test name states the behaviour and its expected outcome. To find the two tests, read the test names that the branch added against that rule. The closing work of 2026-11-26 renamed 280 test functions with tagged names (measured). It also reworded three names for the same reason. The two tests may already be among them, and this is not checked.
- **The origin of the 23 renamed older-tag test names is no longer tracked (recorded, read).** The older forms are a `symptom` prefix with a letter and a number, `test_p12_` and `_pr25_`. No file records where those 23 names came from after the rename. This note does not state what the origin was.

### Open after the marker layout and the lifecycle fixes (2026-11-22)

Internal contributor material. Each item is recorded, not scheduled, and none is fixed. The label names the evidence. `plans/DONE.md`, 2026-11-22, records the work that these items follow.

- **`chunks delete` and `zarr scrub` keep a run lifecycle of their own (found, not fixed, read).** `DeletionEngine.execute_deletion` in `src/firecube/core/controlplane/deletion.py` serves both commands. It records the start, completion and failure with its own methods and catches `Exception`. Ctrl-C therefore leaves the run `started`. The commands on `MaintenanceRun` record `failed` and exit 130. `MaintenanceRun` is in `src/firecube/maintenance/`, and `firecube.core` must not import `firecube.maintenance` (`tests/architecture/test_core_independence.py`). The engine cannot use the shared context where it stands. A fix moves the lifecycle to a module that core can import, or moves the engine. It needs its own plan.
- **One run has three views (recorded, read).** `RunRecord` in `src/firecube/core/controlplane/_run_state.py`, `RunInfo` in `src/firecube/core/controlplane/types.py` and `JournaledRun` in `src/firecube/maintenance/zarr/_journal.py` describe one run. `JournaledRun` has its own `is_terminal`. `WalReader._damaged_entry` turns a `RunRecord` into a dictionary, and `classify_entry` classifies the dictionary again. `classify_entry` has 17 call sites in `src/` (read, counted by a structural search). One view removes the second classification. It touches every reader of a run and has no defect behind it, so it was left.
- **Unused re-exports, and an abandon hint that a refusal can drop (recorded, read).** `src/firecube/maintenance/zarr/metadata/journal.py` re-exports six names from `_journal.py` under `# noqa: F401`. Only `_DIGEST_PREFIX` has an importer through that module. `WalReader.read_run_segment` has no caller in `src/`, and tests keep it. `MaintenanceRun._refusal` returns the refusal without the abandon commands when `get_product_root` raises. `MaintenanceRun._record_failure` writes no maintenance failure record when the run failure record raises.
- **For a host provider that is not an SDK `TracerProvider`, an override is still attempted (recorded, read).** `configure_tracing` in `src/firecube/core/observability/tracing.py` leaves a host provider alone only when it is an SDK `TracerProvider`. For another provider, such as `NoOpTracerProvider`, it calls `set_tracer_provider`. OpenTelemetry refuses the override and logs "Overriding of current TracerProvider is not allowed" on each command. A fix tests the host provider by its API type, not its SDK class.
- **`AttributePatch` accepts a deep list, a huge int and a lone surrogate (recorded, ran for the check).** `_non_json_type` in `src/firecube/core/zarr/migration.py` accepts every `int` and every `str`, and it walks a list of any depth. A list nested 5,000 deep, `10**5000` and `"\ud800"` all pass the check. `json.dumps` of `10**5000` then fails with the Python text "Exceeds the limit (4300 digits)". A fix refuses them at plan time, with a text that names the attribute.
- **A `file://` URI with percent-encoding is read as a literal path (recorded, read, older than this work).** The URI `file:///data/a%2Bb.zarr` names the directory `a%2Bb.zarr`, not `a+b.zarr`. `src/firecube/core/uris.py` strips the scheme and decodes nothing. `adopt` exits 1 for such a path. A fix decodes the path once, in the one URI parser, and states the rule for a literal `%`.
- **Two operator messages name the wrong remedy (recorded, read).** A rerun of `archive restore` on an existing store prints "Use overwrite=True to replace it". The source is `src/firecube/core/archive/zip/archive.py`, and the flag is `--overwrite`. The refusal of `zarr metadata apply` for documents in neither the planned before nor after state says "stop the writer that changed them" (`src/firecube/maintenance/zarr/metadata/apply.py`). After a killed restore, it names no restore run.
- **`chunks runs abandon --run-id` fails on a legacy store with no product label when a stray file sits under `runs/` (found, not fixed, ran).** The command exits 1 on both drivers and leaves the file. The cause is the read-only label resolution in `open_product` (`src/firecube/core/product/open.py`), which `target_product` in `src/firecube/cli/chunks/_manager.py` calls before the abandon. A store with no recorded label takes its label from the records. `_run_labels` in `src/firecube/core/controlplane/product_label.py` reads `runs/<name>/run.json` for every entry. A file at `runs/<name>` makes that read raise "control-plane record … cannot be read". The intended guarantee is that the abandon recovers a damaged run (`plans/DESIGN.md`). This legacy store is the exception. Skipping the entries that are no run directory is not enough. A store that holds only a stray file then has no trustworthy label. The fix needs an explicit recovery or adoption policy for such a store, so it is no one-line fix.
- **`ClaimHandle` has no public method that stops its heartbeat (found, not fixed, read).** `MaintenanceRun` stops the heartbeat of a claim it cannot release, so that the claim goes stale. It sets the private event `ClaimHandle._stop` (`_stop_heartbeat` in `src/firecube/maintenance/_run.py`). `release` sets the same event first. A public method on the handle removes the private access.
- **The heartbeat stop of a maintenance run does not survive a second interrupt at its entry (found, not fixed, read, consequence inferred).** `MaintenanceRun._stop_heartbeats` repeats the stop up to 3 times after an interrupt inside the stop. An interrupt that arrives before the first attempt skips the stop. In a long-lived host process, the claim then keeps its heartbeat and does not go stale.
- **On an old-layout store, the stale sweep still overwrites a run record that turns damaged after the sweep read it (found, not fixed, read).** `ManifestWalWriter.abandon_run` in `src/firecube/core/controlplane/_wal_writer.py` reads the run. On the old-layout path it then replaces `run.json` with no condition. A record that turns damaged between the two steps is replaced, and the sweep lists the run as abandoned. On a ledger store the abandon writes `run.json` by `compare_replace`. The old-layout window is the read-then-replace limit below, for a damaged record.
- **A bare `OSError`, `ENOMEM` and `ECONNRESET` still exit 70 (recorded, ran).** `classify` in `src/firecube/cli/_errors.py` returns exit 4 for an `OSError` only with the number ENOSPC, EDQUOT, EFBIG, EROFS, EIO, ESTALE or ETIMEDOUT, or for a path error. `OSError(12, ...)`, `ConnectionResetError` and an `OSError` with no number return 70. Each number a fix adds is a decision about what counts as a storage failure.
- **The `obstore` driver reports a refused connection as exit 70, where the `fsspec` driver exits 4 (recorded, read, class mapping ran).** The `fsspec` driver raises a botocore error, and `classify` returns 4 for it. `obstore.exceptions.GenericError` derives from `Exception` alone, so `classify` returns 70 (ran). A refused connection itself was not rerun here. A fix maps the exception classes of `obstore` in `classify`.

### Open after the release rework, step 5 (2026-11-11)

Internal contributor material. The release rework (2026-11-10) reworked release, archive, snapshot and ad-hoc Zarr metadata revisions. Each item below is recorded, not scheduled, and none is fixed. The label names the evidence. The ledger entry names the review note that the item comes from.

- **Local release documents are published with `os.link` outside the storage driver (found, not fixed, read, ledger entry `s5-rel-export`).** `_create_document` in `src/firecube/maintenance/archive/artifact.py` writes a reserved temporary file and links it. `AGENTS.md` says all I/O goes through the chosen driver. The driver's local create-if-absent leaves a permanent `.firecube-claims.lock`, and the exact-contents check of the artifact would count it as an added key. The zip writer and the container's directory handling already do local I/O outside the driver. The reverse path: use the driver's create-if-absent and exclude the guard file in `src/firecube/core/archive/store/check.py`. That reopens the rule that a hidden foreign guard file is reported. The deviation awaits a decision.
- **A hard exit between the artifact and the release record leaves an orphan artifact (found, not fixed, read, ledger entries `s5-rel-core` and `s5-rel-verify`).** A rerun refuses an occupied output location, and no command removes the artifact. A zip staging file of the `release-partial` kind can also stay behind. A failed local store artifact leaves empty directories. A failure of the progress callback leaves written objects with no owner.
- **A hard exit during `release export` leaves partial objects (found, not fixed, read, ledger entry `s5-rel-export`).** The cleanup promise excludes process death. The reserved temporary name is a uuid, not an exclusive reservation, so a forced collision overwrote a foreign `.firecube-publish-*.tmp` (ran, ledger entry `s5-rel-export`). Two concurrent exports to one store destination can remove each other's shared keys, because nothing fences writers.
- **A restored pinned record fails `release verify` (found, not fixed, read, ledger entry `s5-rel-export`).** A product restored from an exported artifact has a release that still pins the version ids of the source. `release verify` there reports the pins lost, or refuses the driver.
- **`release diff` lists the `.firecube/` keys among the data objects (found, not fixed, read, ledger entry `s5-rel-diff`).** The release inventory includes the control plane. Filter the keys in `_compare_inventories` or group them. An array document with no parsable shape counts as absent in the extent diff. Identical bytes under a new version id read as changed. The help does not say so.
- **`reset_plugin_discovery_cache` followed by rediscovery finds no plugin (found, not fixed, read, ledger entry `s5-rel-version`).** The registry is cleared, and cached modules do not rerun their decorators. A long-lived process that resets discovery makes the version-attribute resolver report that no plugin resolved.
- **`copy_file` in `src/firecube/core/storage/transfer.py` cannot copy a local key that holds `#` or `?` (found, not fixed, read, ledger entry `s5-a-store`).** It converts typed local URIs to strings and back, and its local branches ignore the sessions. The obstore path also buffers a whole object. The store-to-store container copies through its own streaming copy and does not call `copy_file`.
- **`--write-mode direct` with `--storage-driver obstore` on an `http://` endpoint panics (found, not fixed, ran, ledger entry `s5-own-base`).** The panic is in `pyo3-object_store` with the message `Expected config prefix to start with aws_`. Dask tokenizes the zarr store, and pickling an obstore `S3Store` whose configuration holds `aws_allow_http` fails. The configuration is set in `src/firecube/core/filesystem/obstore_backend.py` and `store_factory.py`. Staged mode is not affected.
- **An incremental `archive create` does not check the health of the chain of its predecessor (found, not fixed, read, ledger entries `s5-a-since` and `s5-d-archive`).** The CLI takes an observation snapshot, not a coherent one. A user snapshot with an inventory but no recorded archive refuses, and the refusal points to the snapshot id that `archive create` printed.
- **`snapshot restore` has gaps that a design fact explains (found, not fixed, read, ledger entry `s5-snap-restore`).** An earlier removal has no rollback when a later removal refuses, and a test pins that fact. A v3 store that holds an array-local v2 `.zmetadata` is refused as mixed, as consolidation refuses it. A hard exit between the claim and the recorded start leaves an unrecorded claim, as in every maintenance operation. The interrupted-run refusal names the run and not `chunks runs abandon` (ledger entry `s5-meta-set`).
- **Small code gaps (found, not fixed, read, ledger entries `s5-rel-core`, `s5-rel-pinned`, `s5-snap-inv`, `s5-cycles-c`, `s5-rel-export`).**
    - `AppliedMetadataRevision` is not exported from `firecube.plugin_sdk` or the top-level `firecube`. `ReleaseNotPinnedError` is exported from `firecube.errors` since 2026-11-30, and from no other facade.
    - `RELEASE_ATTR` in `src/firecube/core/controlplane/types.py` has no writer. The name stays reserved.
    - `snapshot_inventory.py` duplicates the metadata membership names of `core/zarr/metadata_documents.py`. A shared public policy would remove the drift risk.
    - `open_release_store` in `pinned.py` repeats the store-opening lines of `_zarr_store` in the rechunk package. A shared helper below both packages would remove the copy.
    - `firecube.maintenance.zarr.metadata.types.MetadataTarget` no longer resolves after the import-cycle cut. A re-export line would restore the path.
    - `_REQUIRED_OPTIONS` in `src/firecube/cli/_groups.py` has no row for `release export`, `release diff` or `snapshot restore`.
- **Missing tests of snapshots, the store container and release export (recorded, read, ledger entries `s5-snap-inv`, `s5-t-store`, `s5-t-rel-more`, `s5-t-snap-restore`).**
    - A CliRunner test that `snapshot take --inventory` forwards the flag, and one for the dispatch of `snapshot show`.
    - Mixed-root exclusion cases of the store container, and an ordinary foreign object after the copy.
    - The container refusals for a protocol, S3 versions, a symlinked root and an alias.
    - A real S3 or obstore run of `release export`. The tests use moto only.
    - A recorded started ingest with a `zarr_region` claim that refuses `snapshot restore`, two competing restore processes, and a restore over an inventoried snapshot.
- **A root-group-only store exports to ZIP, and `archive restore` refuses it (found, not fixed, read, ledger entry `s5-rel-export`).** The restore stops with "produced no output". The defect is older than the export.
- **`SnapshotRestoreRefusedError` has no `__reduce__` (found, not fixed, read, ledger entry `s5-snap-restore`).** Pickling the error loses its fields, as with `MetadataStateError`.
- **`zarr rechunk` resets the shard index options even without layout flags (found, not fixed, ran).** A source with `index_location` `start` and `index_codecs` `[bytes]` comes out with `end` and `[bytes, crc32c]`, and the run prints `verified`. The cause is `_resolve_array` in `src/firecube/core/zarr/layout.py`.
- **`zarr rechunk` raises a raw `TypeError` for a malformed codec entry (found, not fixed, ran with a zarr open probe).** `_handle_dtype` runs before `_stored_layout_of` in `src/firecube/maintenance/zarr/rechunk/source.py`. A bare string such as `"crc32c"` in the codec list reaches zarr, which raises `TypeError` and not `RechunkRefusedError`. The rendering by the CLI is not checked.
- **Two `zarr rechunk` codec choices wait for a decision (inferred).** `--shards none` on a source with codecs after `sharding_indexed` exits 2. The alternatives are to append the outer codecs to the flat chain, or to drop them. `--codec` replaces the codecs after `sharding_indexed` too. Both choices can be reversed.
- **Documentation gaps left open by the documentation nodes (found, not fixed, read, ledger section `s5-d-*`).**
    - The archive pages say Firecube has no historical-read API. `open_release_store` reads a pinned release.
    - The archive pages prefix the existing-output refusal differently with and without `--overwrite`. A predecessor named as the output reaches the same refusal. A create does not check the chain of a journal predecessor. The CLI snapshot is an observation, not a coherent snapshot.
    - `docs/operations/maintenance/snapshot.md` has a recovery row for a malformed snapshot id that suggests `latest`, which `snapshot restore` refuses. Its sentence on the comparison of raw bytes needs a check against the restore.
    - `docs/operations/maintenance/verify-a-release.md` line 190 shows `firecube release verify 3.1.0` without `--target`, which exits 2.
- **Out of scope of the plan, not yet recorded (recorded, read, plan header of the release rework).**
    - The plan of the release rework lists five later decisions. They are a zip written directly to S3, a manifest of ingest input files, and a Zarr metadata revision tier that rewrites data values. The other two are a general deprecation policy, and real S3, obstore and race-lane coverage beyond the tests of each step.
    - The writer fencing and the CLI boundary phase B of that section are in other sections of this file.
    - The notebooks under `docs/showcase/` pin `firecube==NEXT_RELEASE`. The release process replaces the pin.

### Known limits after the ingest attribute check was withdrawn (2026-11-12)

Internal contributor material. The ingest attribute check was withdrawn and reversed (`plans/DONE.md`, 2026-11-12). Each item is a known limit or a design gap, not scheduled. The label names the evidence.

- **The order of records for `zarr metadata apply` and `zarr metadata list` is wall clock (recorded, read, decision of 2026-11-11).** The module `src/firecube/maintenance/zarr/metadata/revision_history.py` replays the runs in wall-clock order of their start. Clock skew between two writers can change which write is the latest for a key. The decision names no other order, and nothing is built for one.
- **An archive chain from a restored cube is a design gap (recorded, 2026-11-11).** No design states how a cube restored from an archive continues the chain of that archive. Nothing is built for it.
- **A second `init_observability` in one process keeps the first `service.name` on its spans (found, not fixed, read, ran by the plan review of 2026-11-11).** `configure_tracing` in `src/firecube/core/observability/tracing.py` reuses the global tracer provider when one exists, and the provider keeps the resource of its first creation. A command that ends calls `shutdown_tracing`. The next `configure_tracing` after it builds a new provider with its own `service.name` (2026-11-12). Two configures with no shutdown between them still share the first one.
- **A tracer that code obtained before a reconfigure stops exporting (found, not fixed, ran, 2026-11-21).** `shutdown_tracing` in `src/firecube/core/observability/tracing.py` shuts down the provider that Firecube created. A tracer obtained from that provider keeps its reference to the retired span processor. After `configure_tracing` installs a new provider, the cached tracer exports no span. `span()` obtains a tracer on each call and is not affected. `src/firecube/core/observability/telemetry/sinks.py` and `pushgateway.py` store a tracer in `self._tracer`. Whether a long-lived sink is affected is inferred, not run. No one-line fix exists, because the SDK tracer holds its processor by reference. A fix needs a tracer that resolves the provider on each span, or a reset of the cached tracers at shutdown. Firecube now leaves a provider that a host installed alone, so only a provider that Firecube created is affected.
- **A mode `w` first write removes other children of a group that lacks `zarr.json` (found, not fixed, ran, malformed store only).** The write is a GenericZarr write to a non-root group. It removes the other children of that group. The run was on 2026-11-11. A valid store refuses before any write. The defect needs a store without the group document.
- **Staged promotion can drop curator keys of a named group (found, not fixed, ran for the merge primitive, inferred for the full path).** This holds for a staged slot-window promotion. A fresh workspace is initialised from the schema before seeding. Seeding skips the existing named-group document. Promotion replaces the group document of the target. `_merge_promoted_document` returned only `{"title": "plugin"}` for a target group with `{title: revision, curator_only: retain}`.
- **The GenericZarr append crash window (found, not fixed, read, narrowed on 2026-11-21).** A raw xarray append replaces the group attributes, and Firecube restores the stored ones afterwards (`write.py`). A hard crash (SIGKILL) between the two steps leaves the attributes that the raw write left. A raised exception during an append leaves them too. A first write to an existing root group has no such window, because it writes the merged attributes in one write.
- **A multi-group direct refusal hides the committed group from the default projection (found, not fixed, ran, ledger entry `s5-own`, pre-existing in `_compact.py`).** Group a is written and group b is refused. The run is `failed`. The span of group a therefore does not show in the default projection. `include_replaced=True` shows it.
- **DirectZarr serial ingest stamps the declared group keys again in every batch, while a windowed ingest on a matching cube writes none (read).**
- **No test asserts that `title` and `history` survive an ingest after a Zarr metadata revision or a release (read).**

### Open limits and costs of the release rework (2026-11-12 to 2026-11-19)

Internal contributor material. Each item is a known limit or a cost, not scheduled. The label names the evidence.

- **`zarr metadata apply` and `list` scan the run records a second time for the undone replay (recorded, ran, 2026-11-12).** `_history` in `src/firecube/maintenance/zarr/metadata/journal.py` scans the runs. `_completed_restores` in `revision_history.py` scans them again. At 200 runs with one restore, `list` made 2,024 local filesystem calls where it made 1,410 before the replay existed. The command is a `DEFERRED_V020` row of the cost gate (see "Open after the ledger layout"). Remove the second scan when v0.2.0 moves `zarr metadata list` onto the ledger.
- **Archive-class lifecycle transitions are a documented limit (accepted 2026-11-12, read).** `release create --retain-versions` accepts a rule that moves noncurrent versions to an archive storage class such as GLACIER. `release verify` can then report the pins intact while `release export` cannot read them. moto cannot show it.
- **On a store that keeps the old layout, a completion or failure record reads `run.json` and then replaces it (found, not fixed, read).** The old layout stays on a driver with no conditional write. `_refuse_terminal_run` in `src/firecube/core/controlplane/_wal_writer.py` reads the status first, and the old-layout replace has no condition. A process that abandons the run between the read and the replace loses its abandon. On a ledger store the first terminal entry of the attempt decides the status, and `run.json` follows it by `compare_replace`.
- **A process that stalls past the stale threshold of its claim can still write over an abandoned run (found, not fixed, inferred).** The sweep skips a run whose exclusive maintenance claim is fresh. After the claim turns stale, the sweep abandons the run. The stalled process then reaches `record_maintenance_completed` or `record_maintenance_failed`. It meets `RunAlreadyTerminalError`. On a store that keeps the old layout, it can also win the read-then-replace window above. The callers differ in what they do with the error.
    - `record_run_terminal` and `record_run_failed` refuse a run that another process ended, as the maintenance records do. Only a caller that passes `refuse_ended=False` skips the refusal. `ingest` and `zarr index rebuild` do (see the ingest item below).
    - The completion record's error propagates in `adopt`, the run of a Zarr metadata revision (`set` and `apply`) and `zarr metadata consolidate`. It also propagates in `snapshot restore`, `zarr rechunk` and `zarr upgrade`. It propagates in `archive create` (wrapped as `ArchiveRecordError`) and `release create`. In `archive restore`, the terminal ledger entry is committed first. Any `Exception` of the maintenance record then becomes a warning and the command exits 0. An interrupt propagates. The deletion module logs it and does not propagate it.
    - The failure record's error becomes a warning, or a log line in the deletion module, in every caller. `release create` keeps the error only when the work itself did not fail.
- **Ingest does not refuse a terminal record for a run that another process ended (open, measured 2026-11-20).** `ingest` and `zarr index rebuild` pass `refuse_ended=False` in `src/firecube/ingestor/runtime/recording.py` and `index_record.py`. A stalled ingest that another process abandoned can therefore overwrite the abandon. The refusal was tried on ingest (commit `c106fcb3`) and reverted (commit `0b524a9b`). It cost 2 more storage requests on the fsspec driver and 3 more on the obstore driver in one append ingest. The extra cost held at 10, 100 and 1000 prior runs (measured, local). The fsspec counts rose from 162, 522 and 4123 to 164, 524 and 4125. The obstore counts rose from 173, 713 and 6114 to 176, 716 and 6117. The requirement was exactly 1 more request. Wall time on the FCI single-pod case showed no difference beyond the spread (measured). The median was 24.86 s without the refusal and 24.66 s with it, 5 runs each. A fix needs a refusal that costs 1 request. Measure it again with the same harness.
- **The stale sweep protects only the exclusive maintenance claim (found, not fixed, read, consequence inferred).** A run of `archive create`, `archive restore` or `chunks delete` holds the claim domain of its own. The sweep does not look at those domains, so a live run of that kind can be abandoned once its run record turns stale.
- **The continuation memory `_ended` of the control-plane run writer never shrinks (found, not fixed, read).** The writer adds an entry for each terminal run it records. A long-lived repository object keeps all of them.
- **A legacy zero-byte `run.json` beside event segments now refuses an outcome record (recorded, read).** The run is damaged, and the record methods raise `ControlPlaneCorruptionError`. The run needs `chunks runs abandon`.
- **`record_replacement_committed` still writes over a corrupt `run.json` (found, not fixed, read).** It catches the corruption error that `_get_run_entry` now raises, and with a cached writer it goes on. Re-raise `ControlPlaneCorruptionError` before that catch.
- **A programming error in the maintenance record of `archive restore` is reported only as a warning (found, not fixed, read, 2026-11-26).** `MaintenanceRun.complete` in `src/firecube/maintenance/_run.py` catches any `Exception` of that write after the terminal ledger entry commits. A defect in that one step therefore shows as the warning text and the command exits 0. This is by decision. No action.
- **The staged coordinate cache drops a copy only in a case that no end-to-end test reaches (found, not fixed, read, 2026-11-26).** `forget_fillable` in `src/firecube/ingestor/runtime/zarr/append_order.py` drops a copy only when it holds the fill value. The seed fills every coordinate chunk first, so the public flow never reaches that case. Only a unit row pins the guard: `tests/unit/test_append_indexed_coordinate_helper.py::test_forget_fillable_drops_only_copies_a_seed_can_fill`.
- **A fresh pinned release lists the object versions three times instead of two (found, not fixed, read).** The check under the claim, before the start record, adds one listing (commit `a9ed0e5d`). A settings-only check in `src/firecube/maintenance/release/versions.py` that reads the versioning and the lifecycle only would remove it.
- **Docstrings and pages still describe the lifecycle check as a difference from the record (found, not fixed, read).** `src/firecube/maintenance/release/verify.py` (the `lifecycle` attribute and the class docstring) and `create.py` (the `Raises` section near line 346) say "differs from the recorded one". `docs/operations/maintenance/snapshot.md` near line 321 says that a restore which stops records the run as failed, which is too broad for a hard kill. `docs/operations/chunk-manager/post-crash-recovery.md` near lines 10 to 13 and 278 describes `--all-stale` without the exception for a fresh exclusive maintenance claim.

### Deferred by the Zarr layout migration (2026-11-08)

Internal contributor material. The layout decisions are in `plans/DONE.md`, 2026-11-08. Each item is deferred, not scheduled. The label names the evidence.

- **`--replace` on `zarr rechunk` (deferred 2026-11-08, read).** The option would swap a rechunked copy into the place of the source. The swap moves `.firecube/` and the guard file `.firecube-claims.lock`. `plans/DESIGN.md` says that Firecube never removes or replaces the guard file. The swap also repeats the swap pattern of `consolidate_time_coords`. That pattern bypasses `guarded_write` and `MetadataAuthority` and takes no claim. The first version writes a new target only.
- **ETag `If-Match` source reads for a rechunk (deferred, read).** An `If-Match` read would pin an unversioned S3 source to the ETag it had at planning. The obstore `info` method returns no ETag: `ObstoreFilesystem.info` in `src/firecube/core/filesystem/obstore_backend.py` returns the name, the size and the type only. The fix must reuse the ETag that `ConditionalWrite.read_snapshot` already returns, not add a second path. The first version relies on a release with a digest inventory or with S3 version ids (decision of 2026-11-08).
- **Version-pinned reads on the obstore driver (deferred, recorded).** Only the fsspec driver reports `ObjectVersions`, and obstore 0.11.0 has no version listing. A rechunk from an S3 version-id release therefore needs the fsspec driver. Add the capability to obstore when obstore lists versions. It shares the open item "`release create --retain-versions` refuses the obstore driver" below.
- **A release record does not link to its derived copies (deferred 2026-11-08, recorded).** A rechunked target records its source URI, source release version and snapshot id. The release record of the source records no link to the copies made from it. Release-derived layouts were dropped from the layout migration. A future `release create` that writes a derived copy needs this link first.
- **Multi-pod rechunk (deferred 2026-11-08, recorded).** One exclusive maintenance claim cannot span pods. A rechunk therefore runs in one process, with threads that each own a disjoint set of target shards. A multi-pod rechunk needs a design for claims across pods. It also needs an S3 throughput measurement first.
- **Failed runs and claims (deferred, ran).** The change that lets `abandon_run` relabel a `failed` run as `abandoned` was dropped (2026-11-08). `chunks runs abandon --run-id <failed run>` already releases the claims of a failed run. The run stays `failed`. A reproduction on a clean tree returned `status: failed, abandoned: False` with the exclusive maintenance claim released. The relabelling had two reproduced side effects:
    - A plain ingest rerun slips past the resume guard. `ResumeGuard._failed_run_ids` (`src/firecube/ingestor/runtime/resume_guard.py`, near line 478) reads only runs with the status `failed`. A failed ingest run that left active spans makes the rerun raise `ResumeConflictError`. After the relabelling, the guard admitted the rerun with one active span still present. The compaction projection excludes failed and abandoned runs, so no other check caught it.
    - The stale-run sweep can relabel a run that failed in between. `ChunkManager.abandon_stale_runs` (`src/firecube/core/controlplane/manager.py`, lines 1762 to 1810) checks at line 1792 that the run is not terminal. The run can fail before the writer reads it. The writer then accepted `failed`, and the sweep replaced the failure in status-filtered listings.
    - The narrower design allows the relabelling for maintenance runs only. `RunInfo` has no run kind. The kind lives in the WAL event `maintenance_started` and in `scope_meta`. Option A reads the first event inside `abandon_run`. It needs 8 to 12 lines and one extra event read per abandon. Option B stores `kind` in `run.json` and `RunInfo`. It needs about 10 lines, and a legacy run has no kind. Neither option closes the sweep race. The race is harmless for a maintenance run, because both outcomes release the claims.
    - Untested: a migrate-shaped claim owner id `<run_id>:<suffix>`, released through `chunks runs abandon`. The reproduction used an owner id equal to the run id. Check that the candidate-prefix rule in `manager.py` (near line 1223) resolves the suffixed id.
    - Documentation follow-up: the operator pages of `zarr upgrade` and `zarr rechunk` must say that `chunks runs abandon --run-id <id>` releases the claims of a failed run and leaves its status `failed`. The migrate operator page needs the same sentence.
    - Leave the docstring of `ChunkManager.abandon_run` as it is. It says that a terminal run keeps its status, and that stays true.
- **`--memory-budget` of `zarr rechunk` does not bound the source-side reads (deferred, ran).** The budget is a plan figure. It counts the target encode buffers and one decoded source chunk per worker. The store library also reads a whole encoded shard per request. It decodes up to `async.concurrency` chunks at once, which is 10 by default. In one measured case, the plan gave an expected RSS of 49 bytes for a 276-byte read. Three fixes exist: count these buffers in the planner, bound the concurrency of the library, or keep the figure and disclose it. The first version keeps the figure. Help, the dry-run output and the docstrings of `src/firecube/core/zarr/layout.py` disclose it. On 2026-11-09 the weaker contract was accepted. The figure excludes the source-side read buffers of the store library. The open item is the deferred accounting of these buffers. Evidence: `src/firecube/maintenance/zarr/rechunk/plan.py`.
- **The metadata format scan of the writer guard is serial (deferred, ran).** `refuse_v2_metadata` in `src/firecube/core/zarr/metadata_documents.py` reads up to five candidate documents for each node, one after the other. A counted stand-in with 100000 nodes needed about 500000 reads. At an assumed 10 ms per remote request that is about 5000 s, once per run. A driver-efficient scan, for example one listing for each group, would remove most reads. The counted stand-in ran once, and no tracked file keeps it.
- **The obstore driver leaves staging files in two places (deferred, read).** An interrupted local write leaves the staging file `<name>#<digits>`. The `StagedUploads` capability in `src/firecube/core/filesystem/staging.py` lets `zarr rechunk` remove them from the data of the target. It does not clean `.firecube/` and the scratch directory of a two-stage copy. A hard kill leaves a staging file there. The obstore driver also removes no directory, so a local scratch location keeps empty directories. Evidence: the section on limits in `docs/operations/zarr-rechunk.md`.
- **`maintenance/zarr/upgrade/upgrade.py` has 1110 lines (recorded, ran 2026-11-21).** `plans/STYLE.md` says to split a growing module before adding more. The steps of the release rework split the rechunk, release, archive and metadata revision engines. They left `upgrade.py` whole. A split changes no behaviour.
- **`StorageConfig` has no `session_token` (found, not fixed, inferred).** `Credentials` in `src/firecube/core/credentials.py` holds a session token. `StorageConfig` in `src/firecube/core/config.py` does not. The bridge from `StorageConfig` to a driver, used by `strict_compare_zarr_stores` and `driver_config.py`, therefore drops the token. A comparison or an upgrade on S3 with temporary credentials is not established. Evidence: the two classes named above.
- **The obstore driver prefers an ambient `AWS_ENDPOINT_URL` (found, not fixed, inferred).** The installed obstore reads the variable before the explicit `aws_endpoint` of the binding in `src/firecube/core/filesystem/obstore_backend.py`. A run can then reach another endpoint than the one the target names. A diagnostic read in session records reproduced it.
- **A v2 source exported with `--zarr-format 2` fails verification (found, not fixed, ran).** An integer array with a non-null v2 fill fails. The command exits 1 and prints "The fill of 'count' differs in its bytes: 0 and null". The export writes the fill `null` by the decision of 2026-11-08, and the strict comparison of the target against a v2 source finds the difference. The operator page promises v3 to v2 only. Decide whether a v2 source needs a crosswalk row for this case or a plan-time refusal.
- **The check passes a spec that declares shards for a stored unsharded array (found, not fixed, ran).** `verify_array_spec` in `src/firecube/core/zarr/region_writer.py` compares declared `shards` only if the stored array is also sharded. A review reproduced a spec with shards (4, 3, 2) against a stored array with shards `None`, and the check accepted it. The opposite direction, stored shards against `shards=None`, refuses. The check also skips undeclared `chunks` and skips the codec comparison unless the spec declares a codec field. Refuse a declared shard shape for an unsharded array. Evidence: session records of step s0-d of the plan `2026-11-10-release-design-canon`.
- **A completed rechunk copy stops being a source after later maintenance (found, not fixed, inferred).** The completeness record in `src/firecube/maintenance/zarr/rechunk/` ties the copy to the digests of the Zarr documents. A later ingest or Zarr metadata revision changes a document and makes the copy unusable as a source, even after a new release. Separate an unfinished copy from a finished product that later maintenance changed. Evidence: session records of the same node.
- **Two crosswalk tests pin counts, not conversion correctness (recorded, inferred).** `tests/unit/test_zarr_crosswalk.py` has `test_crosswalk_has_52_unique_row_ids` and two row-coverage tests. They do not prove that a conversion is right. Treat the document and store tests as the evidence. Evidence: session records of the same node.
- **Test gap of the rechunk admission fix (recorded, read).** The strict probe of `_enclosing_product` and the resume check of the journaled scratch location have tests since 2026-11-10 (commit e54c4905). One gap stays open.
    - A child directory that holds only `.zattrs` or `.zmetadata` beneath a v3 group. `tests/unit/test_zarr_metadata_documents.py` covers a root directory only.
- **`_read_stamp` hides a denied read on obstore (found, not fixed, inferred).** `_read_stamp` in `src/firecube/core/controlplane/product_label.py` calls `fs.exists` before it reads. On obstore the probe swallows a denied HEAD and reports no stamp. Read the stamp directly and map only a missing object to `None`.
- **An external scratch on obstore S3 is removed through the source session (found, not fixed, inferred).** `_remove` in `src/firecube/maintenance/zarr/rechunk/copy.py` removes the scratch through the session of the source. That session can address keys under the source prefix. Bind the removal to a session of the scratch location.
- **The obstore driver exits 70 for a denied read where fsspec exits 4 (found, not fixed, read).** `classify` in `src/firecube/cli/_errors.py` maps the fsspec denial to a storage code but not the obstore `PermissionDeniedError`. Map both to the same code.
- **Test gaps of the layout migration (recorded, read).** Each gap needs a test.
    - The moto resume matrix of `zarr upgrade` and a root-array case.
    - The `--product-name` override of `zarr rechunk`, and the provenance of the label on the target.
    - A CLI test that `zarr compare --strict` exits 2 on a dual store. The command exits 2 in a manual run. No test pins it.
    - S3 parity for the v2 export. The s3 lane covers the v3 cases only.
    - An environment with the pinned zarr-python 2.18 reader. The v2 read test needs `zarr<3` and is not pinned to 2.18.
    - A Tensogram restore test with a datetime fixture. The restore fails today at an existing schema check.

### Open after the release rework, step 1 (2026-11-10)

Internal contributor material. Decision of 2026-11-10: record items 5, 11, 12 and 13 of section 2.3 of the review of 2026-11-09. The plan does not fix them. The label names the evidence.

- **A metadata change walks the store six times (found, not fixed, ran).** Four walks run outside the snapshots and two run inside them. The count was measured with a snapshot-cost experiment that no tracked file keeps. The fix belongs to the cleanup that makes one admission scan serve the whole run. A recorded ingest also repeated the metadata walk after the format admission, with 38 GET requests for the admission on a seven-node moto cube. The 42 requests of the layout check belonged to the layout record, which `plans/DONE.md` (2026-11-10) removed.
- **A DirectZarr append on an adopted store needs an index record (found, not fixed, ran).** The second run of `direct_zarr_capable_test_plugin` exits 1 with "zarr root attrs have resolved-index identity hash but no control-plane record". `adopt` writes no index record. Not checked: a store with a valid index record, S3 and the obstore driver.
- **Older follow-ups of the layout migration (read).** The cases "a v2 source exported with `--zarr-format 2`", the missing `session_token` and the ambient `AWS_ENDPOINT_URL` are in the section "Deferred by the Zarr layout migration".
    - `InstrumentedFilesystem.read_version` is not instrumented.
    - The strict null-fill check materialises every expected key.
    - `register_ingestor("firecube")` is not refused.
- **Seven sites still parse a v3 codec chain on their own (recorded, read).** The shared reader `read_codec_chain` in `src/firecube/core/zarr/codec_pipeline.py` serves `strict_compare.py` and `rechunk.py` since 2026-11-10. These sites keep their own parse. A divergence between readers caused a past blocker.
    - `src/firecube/core/zarr/validation.py`: `read_chunk_grid_with_shards_from_handle` and `read_chunk_grid_with_shards`. Both look for `sharding_indexed` and read its `chunk_shape`.
    - `src/firecube/core/zarr/guard/unit_buffer.py`: `_codec_is_lossless` and `_chunk_shape`. `_codec_is_lossless` runs for every outer codec and reads the index codecs and inner codecs of a `sharding_indexed` codec. `_chunk_shape` reads only `codecs[0]` and takes the inner chunk shape from it.
    - `src/firecube/core/zarr/crosswalk.py`: `_has_shards`, `_is_big_endian` and the v3 to v2 chain conversion. All three read the list through `_v3_codec_list`.
    - `read_codec_chain` treats a chain as sharded when its first codec is `sharding_indexed`. The sites above must agree, or each needs a note on why it differs.
- **A consolidate after a failed metadata revision run can strand its resume (found, not fixed, read).** `firecube zarr metadata consolidate` rewrites an image that the interrupted migration planned. The resume then refuses with "neither before nor after". The tree stays as it is and nothing is lost. Prevention: refuse the consolidation while an image intersects an unresolved partial migration journal.
- **The ingest warning about a stale consolidated image is silent for a child-only stale image (found, not fixed, read).** The warning covers the image of the root `zarr.json`. A stale image in a child group gives no warning. `zarr metadata consolidate` refreshes the child images too.
- **A failure after growth still pays one read of the root `zarr.json` (recorded, read).** The ingest checks the root image for the stale-image warning after an array grew. A failure in the completion or the recording of the run still pays that read. Only a failed batch pays none. Deferring the check to terminal success would remove the read.

### Open after the metadata snapshots and migrate plan (2026-11-04)

Internal contributor material. The plan landed the metadata snapshot store, release records, the migrate executor and the `snapshot`, `migrate` and `release` command groups (`plans/DONE.md`, 2026-11-04). Each item is recorded, not scheduled. The label names the evidence.

- **Snapshots have no retention (recorded, read).** No pin, no expiry and no garbage collection exist, and nothing removes a blob. A future expiry must make an expired snapshot say what it can no longer restore.
- **A failed metadata revision run cannot be relabelled `abandoned` (found, not fixed, ran).** The command `chunks runs abandon --run-id <failed run>` releases the claims of a failed run. The run keeps the status `failed`. What stays open is the relabelling, because `abandon_run` (`src/firecube/core/controlplane/_wal_writer.py:397`) skips terminal runs. The relabelling was dropped (2026-11-08) after two reproduced side effects. They are in "Failed runs and claims" in the section "Deferred by the Zarr layout migration". That decision does not change the next sentences. `_prior_runs` (`src/firecube/maintenance/zarr/metadata/resume.py`) replays the journal of the latest failed run and checks it for third states first. After a failed run, three changes refuse the step: a later change of a planned document, an unplanned drift and a new distribution version. The operator must restore the documents by hand. A fix needs an explicit abandon of a failed metadata revision run. The abandon keeps the earlier events and the journal. It lets `_prior_runs` skip the run. It needs a decision on the operator command.
- **The held-claim check compares the owner id, not the claim incarnation (recorded, read).** `ChunkManager.require_exclusive_maintenance` in `src/firecube/core/controlplane/manager.py` replaced the absent-claim pass in the migrate and upgrade executors and in `zarr rechunk`. The helper `is_exclusive_maintenance_holder` compares the domain and `owner_id`. A claim that another process cleared and took again under the same owner id passes. Ordinary writers still use `check_exclusive_maintenance`, which passes an absent claim.
- **Rerunning an earlier migrate step after a later step may refuse as a third state (recorded, not rechecked).** The identity of an applied step now holds a digest of its options. This closes the earlier limit: a second run with other options printed `already applied`. The later `firecube_last_modifier` stamp may still change the after-set of an earlier step. Reproduce the case on the current tree before any fix.
- **`firecube zarr consolidate-time-coord --dry-run` on a missing target creates `zarr.json` (found, not fixed, read).** The writable open at `src/firecube/core/zarr/coord_consolidation.py:169` creates root metadata. A dry run needs a read-only open.
- **A kill between the claim and the start record of `release create` leaves a claim that `chunks runs abandon` cannot release (found, not fixed, read).** Since commit `b2dcff58` the run is recorded as started before the snapshot, so a later kill is recovered with `chunks runs abandon`. A kill before that record leaves no run to abandon. `chunks claims clear` releases the claim. `restore_archive` has the same gap (`src/firecube/maintenance/archive/restore.py`).
- **`ChunkManager.latest_producer` reads every run when none records a producer (recorded, read).** It lists every run entry and reads the events newest first until a producer is found. The cost grows with the run count. `release create` and `zarr metadata set` call it. Both are `DEFERRED_V020` rows of the cost gate, so v0.2.0 moves the read onto the ledger.
- **`firecube_last_modifier.run_id` of a replayed failed metadata revision run names the run of the journal (recorded, ran).** The `resumed_from` key links it to the run that completed.

### Open after the release chunk retention plan (2026-11-04)

Internal contributor material. The plan added `release create --archive` and `--retain-versions` (`plans/DONE.md`, 2026-11-04, issue 135). The release rework of 2026-11-11 removed `--archive`, so an item that names it describes the archive engine now. Each item is recorded, not scheduled. The label names the evidence.

- **`release create --retain-versions` refuses the obstore driver (recorded, ran).** obstore 0.11.0 has no version listing: `dir(obstore)` and `dir(obstore.store.S3Store)` hold no such call. `ObstoreFilesystem.capabilities()` (`src/firecube/core/filesystem/obstore_backend.py:276`) does not report `ObjectVersions`. Add the capability when obstore lists versions.
- **Archive publication fails on a filesystem without hard links (found, not fixed, read).** `zarr_to_zip` (`src/firecube/core/archive/zip/archive.py:163`) publishes without `overwrite` through `os.link`. On a mount that refuses hard links the call raises an `OSError`. A review reproduced a `PermissionError` on an unprivileged fuse.rclone mount. Another filesystem can raise another `OSError`. The same refusal is inferred, not run, for vfat and some SMB shares. A fallback to check-then-replace keeps the old race on those mounts.
- **The digest inventory sees a rewritten S3 key only by its effect (found, not fixed, read).** A listing rewrites a key with an empty, `.` or `..` segment (`//`, `./`, `../`). `build_digest_inventory` (`src/firecube/core/controlplane/inventories.py:170`) refuses the product when it finds a duplicate key, a missing object or a name shaped like a publication temporary. It cannot compare the raw key. The tests ran against moto only. A real RGW or AWS listing of such a key is not checked.
- **A local product with a file named `<name>#<digits>` cannot be retained (recorded, ran).** obstore 0.11.0 does not list such a file. The fsspec driver lists it, and `excluded_from_inventory` refuses it. `build_digest_inventory` walks a local product once and refuses a regular file that the listing lacks, so `release create --output` and `archive create` fail on both drivers and write nothing. The operator renames the file. A driver that lists the name would lift the limit.
- **A failed backup chain restore leaves a partial target (recorded, read).** `restore_backup_chain` (`src/firecube/core/archive/zip/backup_chain.py:582`) puts the full backup, then applies each incremental backup. A failure in the middle stops there with no rollback, and the run is recorded failed. A fix needs a staged restore or a record of the keys already put.
- **`archive list` ignores the marker (found, not fixed, ran).** A zip with a root `zarr.json` and the marker `{"mode":"garbage"}` gets a normal listing from `archive list`. `archive validate` now reports it INVALID through `marker_problem`, and `archive restore` refuses it. Call `marker_problem` from `list_zip` too.
- **A local file whose name holds a backslash is accepted into a full archive and refused by `archive restore` (found, not fixed, ran).** Creation and `archive validate` of a full archive exit 0 and report VALID for a product with the file `back\slash`. `archive restore` exits 1 with `Unsafe entry 'back\\slash'` and restores nothing. Refuse the name at creation, as `deleted_key_problem` does for a control character, or let restore accept it.
- **The exact key `.firecube/claims` passes the deleted-key admission (found, not fixed, ran).** `deleted_key_problem` refuses the prefix `.firecube/claims/`, so its descendants are refused and the exact name returns `None`. Refuse the exact name too.
- **`zip_info` skips the hierarchy walk for any archive without a root `zarr.json` (found, not fixed, read).** The skip at `src/firecube/core/archive/zip/archive.py:381` holds for an unmarked or full archive too, and the result has a synthetic root. Restrict it to an archive with an admitted incremental backup marker.
- **An inventory counts the Zarr leftovers `<stem>.<hex>.partial` as content (found, not fixed, read).** `inventories.py` has no filter for that name. Decide the leftover policy.
- **The inventory maps `FileNotFoundError` only (recorded, read).** The `NotFoundError` of obstore escapes the handler at `src/firecube/core/controlplane/inventories.py:151` and `:307`. The gap existed before this plan.
- **The symlink refusal of backup chain restore gives a wrong reason (found, not fixed, read).** `_symlink_reason` (`src/firecube/core/archive/zip/backup_chain.py:443`) says the restore would follow the link outside the product. `_refuse_symlink` refuses every symlink component, including one inside the product. Change the text, or admit a link that stays inside the product.

### Open after the maintenance foundations (2026-11-03)

Internal contributor material. The foundations plan (`plans/DONE.md`, 2026-11-03) left these open. Each is recorded, not scheduled. The label names the evidence.

- **A plugin that returns `OutputPaths(primary=Path(ctx.target))` fails over a local `file://` target (found, not fixed, ran).** The run ends with `ValueError: Malformed URI 'file:/tmp/...'` at `engine.py:918`, in the `is_remote_target` call. The fixture `cli_test_plugin/__init__.py:50` returns that path. `tests/integration/test_ingest_stac_options.py:171-181` works around it. It reproduced on the tree before the producer change. The decision is that it gets its own plan off `main`, later.
- **`stac_discovery` in `slice_meta` probably breaks force-reingest replacement over `stac://` sources (inferred, not reproduced).** `base.py:597-602` adds `meta["stac_discovery"]` to the dict that `register_run` copies into span records. The replacement query compares the non-excluded keys of that dict. The same defect with `producer` was reproduced and fixed in 72e7a4c. Needs a repro with a `stac://` source.
- **`archive restore` by the holder stays refused, and no CLI command passes `holder_run_id` (recorded, read).** Archive create and chunk deletion pass for the holder when a library caller names its run id (07d3fbc). The migrate executor needs neither restore nor a CLI option, so the holder case stays a library feature.
- **A `zarr preallocate` whose only time axis is irregular materializes its coordinate with no materialization claim (found, not fixed, inferred, not run).** The path is `preallocate.py:600-608` at ed45b92. Reproduce it with two concurrent preallocates before a fix.
- **A run marked abandoned while its process still writes is not excluded (recorded, read).** The exclusive claim is checked at a run start and at an index ensure. A stale but live writer can continue after `chunks runs abandon`. The migrate and release executors repeat the check before every write, and the operator pages say that the maintenance owner stops the writers first.
- **`docs/operations/parallel-zarr-writes.md` tells the operator to abandon a run only when the run is stale (found, not fixed, read).** A stale run can have a live process, and that process can continue to write after the abandon. Change the sentence to say that the process must have stopped. The page is at line 269 of the troubleshooting table. This is a docs fix.
- **`zarr multires` and `zarr consolidate-time-coord` take no claim and record no run (recorded, read).** Both now refuse while another run holds the exclusive claim, but a run that starts while one of them writes is not stopped. They rewrite consolidated root documents (`layers.py:203-219`, `coord_consolidation.py`), so a coherent snapshot taken during either is not guaranteed.
- **A coordinate-free `zarr preallocate` blocks peer slot-range ingests (found, accepted, ran).** Since a5fc159 such a preallocate records its `run_started` before the first write. `ResumeGuard` sees a live serial run for the whole span and refuses peer slot-range ingests. Review accepted it. To restore the concurrency, add explicit safe-preallocate rules to `ResumeGuard` (`resume_guard.py:550`).
- **Writers the exclusive claim does not cover (recorded, read).** Plugin CLI commands and anything outside Firecube record no run start, make no check and take no claim. `zarr multires` and `zarr consolidate-time-coord` check once at their start. A writer that makes no check writes under an exclusive claim. The second run that `chunks delete` opens through `mark_chunks_replaced` stays outside the check on purpose, because delete holds its own claim.
- **A symlink loop in the documents walk does not reproduce (checked, no change, ran).** The earlier note inferred that `enumerate_metadata_documents` never returns on a loop. The fsspec local driver types a symlinked directory `other`, so the walk never follows it. The obstore driver raises an error and does not hang (probe of 2026-11-03). Add a visited set only if a layout is found that loops.
- **Test gaps in `tests/unit/test_zarr_metadata_documents.py` (found, not fixed, read).** Review notes on these tests stay open. Three of them closed in 5a64213.
    - The patch test has no explicit null attributes row.
    - The no-array-listing assertion runs on format 2 only. Parametrise it over both formats.
    - The noise fixture holds no compact-cache file.
    - No test covers a node-free directory that holds a nested node.
    - The v2 parsing test does not pin absent, null and present for the fill value and the attributes.
- **Review notes of the exclusive-claim tests (found, not fixed, inferred).** The live-preallocate test at `tests/integration/test_maintenance_claims.py:918` detects the missing start call but does not pin the concurrent admission. Place the competing acquisition at a write boundary that both versions reach. The `index_spec_integer_test` row at line 888 passes without a5fc159, so it is no fail-first evidence.
- **Test budget (ran, accepted).** The foundations added 1044 test lines against a budget of 450. It was accepted (`plans/DONE.md`, 2026-11-03).
- **Cache tests not shown failing first (recorded).** The cases of cde4628 and 02c4a8d have no fail-first run, because the old reader was gone. The mutation runs of the cache review caught eight substitutions.

### Deferred by the compact rename (2026-11-03)

Internal contributor material. The rename kept names that are documented output, so a user script does not break. Each item has a release to land in.

- **Telemetry rename for the next minor (recorded, read).** The metrics `firecube_control_plane_snapshot_rebuild_*`, and the summary keys `wal_snapshot_rebuild_*` still say snapshot. They are documented (`docs/_macros.py:188-197`, `RELEASE.md:54-76`). Rename them with a Deprecated and a Changed entry in one minor release.
- **Drop the hidden `chunks snapshots` alias (recorded, read).** `src/firecube/cli/chunks/_compact.py` registers the same two command objects under a hidden `snapshots` group for one release. Drop the group and its rows in `_audience.py` and `tests/cli/_command_contracts.py` in the release after the alias shipped.
- **Two diagrams and one alt text still say snapshot (read).** `docs/assets/images/firecube-chunkmanager-records.svg` and `docs/assets/images/firecube-storage-chunkmanager-flow.svg` show the old word. The alt text at `docs/concepts/chunk-management.md:16` repeats it. Redraw the diagrams and update their `.ABOUT` files and the alt text together.
- **The legacy files stay (recorded).** `.firecube/snapshots/snapshot-*` and the root `.firecube/LATEST.json` are ignored on read. No code deletes them. A cleanup tool needs its own command.
- **Producer identity covers ingest and preallocate only (recorded, read).** Index rebuild, archive, delete, scrub, `consolidate-time-coord` and `multires` record no producer. A `run.json` projection of it does not exist. A completed ingest has no producer in its projected run meta. The latest event wins, and 72e7a4c keeps `producer` out of the completed event (`base.py`, `recording.py`). The producer sits on the `run_started` event of the WAL. A fix gives `register_run` a separate terminal meta in `recording.py`.
- **Canonical-JSON copies are not merged (recorded).** `types.py:101`, `types.py:655`, `types.py:785` and `slot_index.py:108` each hold a copy. They feed stored identity hashes, so one shared helper needs a hash-stability test first.

---

### Open after the CF-packed append fix (2026-11-01)

Internal contributor material. The fix for #114 (`plans/DONE.md`, 2026-11-01) left these open on purpose. Each is recorded, not scheduled.

- **Per-variable attribute drift on append (recorded, not scheduled, ran).** On append xarray keeps the attributes of the first batch and drops those of later batches. A later batch that changes `units` or `long_name` changes nothing in the store, and nothing warns. The fix compares the CF packing keys only.
- **NaN cells of a float variable with `_FillValue` (recorded, not scheduled, ran).** An append and a region write store a NaN cell as the fill value. Both stores decode the cell to NaN. A reader of the raw values sees the fill.
- **A packing outside the float64 bound (recorded, not scheduled, read).** An append and a region write refuse it with `ConfigurationError`. The create path still writes it. A cube can therefore hold a first batch that no later batch can extend.
- **Raw integers without CF attrs appended into a packed array (recorded, not scheduled, ran).** xarray re-encodes them as physical values. A numpy batch raises. A dask batch stores wrong values. Nothing refuses them, because telling raw values from decoded values would be a guess.
- **Coordinates with CF keys in their attrs (recorded, not scheduled, read).** The fix covers time-indexed data variables only. A coordinate with a CF key in its attrs still fails on append.
- **A CF value too large for a float (recorded, not scheduled, ran).** A `scale_factor` or `missing_value` such as `10**400` raises `OverflowError` instead of `ConfigurationError`. The call writes nothing.
- **The order of the keys in a drift message (recorded, not scheduled, ran).** If a `scale_factor` drift and a `dtype` drift occur together, the message lists the keys unsorted.
- **`_Unsigned` of "false" on an unsigned integer (recorded, not scheduled, ran).** If the fill lies outside the signed range, the append fails inside xarray itself.

---

### Calendar-declared time axes - follow-ups (2026-10-20)

**Status**: OPEN. None started.

The design is in [DONE.md](DONE.md), 2026-09-23. These cases are refused with a clear error. They are not half-supported:

- `mode="floor"` (observed placement) with a non-Gregorian calendar.
- `end_date` with a non-Gregorian calendar. Use `slot_count`.
- Units other than the derived ones on a regular axis.
- A non-Gregorian calendar on a serial-mode `DirectZarrIngestor` that declares no `index_spec`.

Open items:

- **`mode="floor"` with a non-Gregorian calendar.** Blocked. xarray decodes a fill value in a `float64` non-Gregorian coordinate to a valid-looking date. An `int64` fill value fails to open the store. Both defeat the rule that a non-Gregorian coordinate is complete before a reader opens it. This needs an upstream fill-masking fix.
- **`end_date` with a non-Gregorian calendar.** Small. Parse an `end_date` string on the axis calendar. For a fixed cadence it is equal to `slot_count`, and it keeps the rule that the coordinate is complete up front.
- **Serial-mode `DirectZarrIngestor` with a non-Gregorian calendar.** Not supported. A serial plugin has no axis to carry the calendar. The loud refusal stays. The documented path is to declare an `index_spec`.
- An optional encoding unit that matches the source, on a fixed-cadence non-Gregorian axis. Today the unit is always derived from the reference point.
- Consolidation of a complete encoded coordinate into a denser chunk layout. The command changes nothing on a calendar store today. A real use case, for example a legacy sparse layout, needs its own encode-aware path.
- **Encoded storage for every calendar, Gregorian included.** See IDEAS.md §44. The stored `firecube_group_identity_hash` already includes the dtype string, so it needs no new field. The change moves the stored value of every existing Gregorian group. That needs a migration of the stored attribute and dual acceptance of the old and new value. The resolved-index record holds no dtype and no group hash. Adding the encoding identity to it is a proposed schema change and would need a version bump.
- **Archive and restore lose the CF encoding of a time coordinate.** Folded into the Tensogram entry in this file ("Archive restore loses time-coordinate encoding").
- **In-calendar comparison of control-plane time bounds.** A `360_day` span can record a bound such as 2049-02-30 that has no Gregorian date. `chunks list --time-range` and `chunks delete --time-range` refuse such a span with `UnparseableSpanBoundsError` and delete nothing. A comparison on the span calendar would let these queries select the span. It needs the calendar recorded with the bounds, and a filter in `_projection.py` that compares through it. The refusal is opt-in (`refuse_unparseable`) because force-reingest and resume record spans through the same filter.
- **Appending a Gregorian batch to a `360_day` store fails without a clear refusal.** The batch fails and the run is recorded failed. The message is a library comparison error (`cannot compare cftime...`, or a numpy `isnan` error for numeric CF batches). It does not name both calendars. Add a check where the append batch decodes its time coordinate.
- **Review items on encoded coordinates.** Found in the review of 77. Not fixed.
    - `months since` units pass axis construction and fail at encode time. Refuse them at declaration, because a month has no fixed length in seconds.
    - A numeric CF-encoded batch appended to a calendar append store fails with a `TypeError`. Decode it, or refuse it with a message that names the calendar.
    - The minimum `int64`, the missing-value sentinel of an encoded coordinate, is accepted as an explicit coordinate value. Refuse it, so that a written slot cannot read as missing.
    - A `float64` coordinate spec collapses values that differ by microseconds. The collapse is silent. It needs an explicit `float64` array spec.
- **Archive of a region-written (DirectZarr) Zarr cube fails.** `firecube archive create` fails with `cannot convert datetime64 to CBOR` on a cube whose time coordinate the region writer materialized. The converter copies the raw zarr fill value of the coordinate (a `datetime64` NaT) into the archive metadata, and the archive encoder cannot serialise it. Cubes from the append template are not affected. xarray CF-encodes their time coordinate to integers with an integer fill value. It reproduces on v0.1.7. Fix: write a `NaT` or `NaN` fill value in a serialisable form in the archive metadata. Map it back on restore. Add a region-written cube to the archive tests. A strict xfail test, `test_archive_create_gregorian_direct_zarr_store`, pins this in the tree of 77 only. It is not in this branch, so no test pins the defect here. owner: unassigned
- **The discovery of a Gregorian integer array in consolidation has no repository test.** `consolidate_time_coords` treats an integer array as a calendar coordinate only when its `calendar` attr is not Gregorian-like (`_is_encoded_time_coord` in `src/firecube/core/zarr/coord_consolidation.py`). No test in `tests/integration/test_consolidate_time_coord_command.py` runs a Gregorian integer array that carries `units` and `calendar`. A later change of the predicate is not guarded. Add a row to that test home.
- **A marked group at a calendar coordinate path passes pod startup, then fails with `AttributeError`.** `_verify_calendar_axes_preallocated_at_startup` in `src/firecube/ingestor/templates/direct_zarr.py` accepts a group that carries `firecube_preallocated`. `write_timestamp` then reads `dtype` from the group and raises `AttributeError`. The case came from 77 and was not introduced by the landing. No supported producer makes such a group. Fix: require an array before the startup check accepts its marker.
- **Eager `xarray` import on every plugin import path.** The core Zarr I/O module imports `xarray` when the module loads. The time-decode helper imports it lazily. Every plugin pays that cost, even when it never uses Zarr I/O. Fold it into a pass that makes imports lazy.

---

### Generic numeric flag helpers (2026-09-12)

**Status**: FUTURE; no implementation in the current core-readiness work.

Explore domain-agnostic numeric flag construction only after agreeing concrete caller contracts. Thresholds, bit meanings, missing-value rules, and published metadata remain caller-owned. Require behavior tests against caller-supplied rules; do not embed product conventions or change aggregation counts.

The same readiness scope defers `firecube.testing`, numeric aggregation counts, composite-source APIs, a new extraction lifecycle API, universal item-time filtering, new group/layout/slice hooks, and plugin-specific write ordering.

### Pattern parser adoption (2026-09-12)

**Status**: OPEN; intended first consumers are plugins that parse filename fields with their own code. No plugin migration is included in core readiness.

Replace each plugin's explicit filename-field parser with `parse_pattern` after verifying its accepted names, field values, and failure behavior. Keep timestamp selection, timezone policy, and source filtering in the plugin. Adoption must remove the replaced parsing code; the two-consumer duplication-removal condition is not yet met, so this is an optional utility addition, not a completed promotion.

### Typed Zarr codec entries (2026-09-14)

**Status**: FUTURE; not part of the plugin scaffolding fixes.

Zarr v3 codec objects are bare `dict` everywhere: `ZarrTemplateConfig.zarr_codecs` (`list[dict]`), `ZarrArraySpec.filters`/`serializer`/`compressors`, the codec pipeline, and the Zarr writer. Editors show their keys and values as `Unknown`. Validation already fixes the shape (`name` required, `configuration` an object when present, no other keys).

Leaning: a public `ZarrCodec` `TypedDict` (`name: str`, `configuration: dict[str, Any]`) applied to every codec field and signature, exported from `firecube.ingestor.api` with a reference entry. A `TypedDict` keeps the plain-dict runtime shape that JSON, TOML, and `coerce_cli_value` produce; a dataclass would need conversion wherever codecs flow. Overturn it if a runtime-validation library is adopted for configuration first.

Decide before implementing:
- Whether `configuration` is required. Validation treats it as optional, but the writer fails every batch without it (confirmed in the 2026-09-14 plugin-guide validation). Either require it in validation and the type, or normalize entries before writing and type it `NotRequired`.
- How the generated `ZarrStorageConfig` example names the type. An override must repeat the parent's exact type or pyright reports an incompatible override, and a live import is unused while the example stays commented.

---

### §36 `ZarrWriteContext` async-concurrency leak — convert to scoped config

**Status**: OPEN
**Scope**: Zarr write configuration hygiene
**Priority**: medium

`src/firecube/ingestor/runtime/zarr/write_context.py` still calls
`zarr.config.set({"async.concurrency": ...})` bare during `ZarrWriteContext.__enter__`.
This pre-existing setting is outside the Wave C2 `zarr_write_empty_chunks` work,
but it should be converted to a scoped context manager so async concurrency is
restored when the write context exits.

---

### §33 DirectZarr slot-range parallelism - roadmap

- **Landed:** `IndexSpec` + `RegularTimeAxis` + `ResolvedIndex`; byte parity for the existing production parallel plugins; recursion defect fixed.
- **Landed:** `IntegerAxis` + engine-owned `.firecube/index/current.json` record (`ResolvedIndexRecord`); `firecube zarr index show/verify/rebuild` CLI; atomic reader migration path documented.
- **Landed:** `IrregularTimeAxis` + `AUTO` sentinel + content-addressed item manifest; `--dry-run` for preallocate; `--derived` for index show; closes #27 spirit. See DONE.md 2026-08-24.
- **Landed:** `IndexedWrite` high-level abstraction, merged into a single `build_write_intents` contract accepting mixed `WriteIntent | IndexedWrite` lists; documented in `docs/guides/plugins/direct-zarr.md` and the API reference. See DONE.md 2026-08-24 and its 2026-09-02 amendment.
- **Future deprecation pass:** `SlotIndexModel`, `SlotAxis`, and `as_legacy_slot_index_model()` are kept for byte-parity compatibility with cubes written before the new index model. Schedule a deprecation pass once all known production cubes have been migrated via `firecube zarr index rebuild`. The deprecation should add `DeprecationWarning` on construction, update the allowlist in `test_api_docs_coverage.py`, and remove the symbols in a subsequent major version.

---

### Parallel chunk ownership follow-ups (2026-10-11)

- **Sparse staged writes by seeding.** A staged run that is not a slot window now merges the stored cells of the target. It does so for a chunk or shard that it writes only in part (decision of 2026-11-28 in `plans/DONE.md`). Three cases stay unsupported, and the run is refused in each. A slot window fills a unit only in part. A strided write goes into a unit. The target outgrew a clipped unit. A design must first say how pods share a unit in a slot window. It must also say how a merge treats a unit that the target grew into.
- **obstore partial write on copy failure (pre-existing; read in code, not run).** `StreamingObstoreWriteBuffer.close()` also runs when a copy fails partway and saves what it holds. Local targets now land that in the publication temporary, which is deleted; on S3/GCS it can still overwrite the object with a partial body.
- **`StorageSession.ls` raises on local fsspec targets (latent; seen raising in a test run, no src caller by grep).** `FsspecFilesystem.ls` returns bare paths and `_storage_uri_from_path("file", ...)` passes them to `StorageUri.parse`, which rejects bare paths.
- **Plugin discovery depends on import order in tests (pre-existing; seen once, not reproduced since).** Running the verify files of the chunk-ownership work together in one pytest process once failed 8 tests of a since-deleted pods test file with `Unknown plugin`: fixture plugins are found through import side effects, not only entry points. The combined files pass (345 tests) without that file, so the symptom is gone, but the cause (discovery by import side effect) is not fixed. Make discovery independent of test order.
- **Refuse serial staged runs with partial chunk coverage earlier (optimisation, read, not run).** Slot-window staged runs are refused before any batch because `inspect_item` yields the planned slots. The merge of stored cells now completes a plain serial staged run that writes a unit only in part (decision of 2026-11-28). The idea must not refuse such a run early. It applies only to a serial run that the merge still refuses. The cases that stay refused are listed in `plans/DESIGN.md`, "Staged promotion check". Such a run is refused just before promotion, after the workspace writes. The target stays untouched, and only compute is wasted. Idea: when the plugin overrides `inspect_item` and has a resolved index, inspect the already-filtered batch items before the first batch and reuse `require_planned_slots_fill_units`. The late ledger check must stay either way. It is the `_IncompleteUnitsRefusal` call in the post-pipeline lifecycle method of the engine. Estimate from review: four files (`engine.py`, `direct_zarr.py`, two test files). It needs about 150 to 250 production lines and 300 to 500 test lines. The work takes 1 to 2 days plus two reviews. Four hazards exist.
  - `ItemInfo` carries no group, array or row/channel footprint. Early inspection cannot prove that rows and channels are complete.
  - A fresh serial run that writes 6 slots into shape `(6,)` with chunks `(12,)` succeeds today. The declared 12-slot extent would refuse it falsely. Serial creation derives the extent from the `ts_index` of the intents (the `max_ts` computation in `IndexedRegionStrategy._write_groups`).
  - Discovery overcounts the writes that a plugin skips on resume. It cannot prove the coverage of a `force_reingest`.
  - A second `inspect_item` call may cost time or have side effects.
- **A refused `zarr preallocate` can leave files outside `.firecube/` changed (run on 2026-10-12; read in code).** The ownership refusals (`_refuse_ownership_change` in `src/firecube/ingestor/runtime/preallocate.py`) fire per array, inside the per-group loop of `preallocate_product`, after earlier work has already run. Arrays declared before the refused one in its group are created first (`_create_array`): a one-group run that adds two such arrays and then refuses exits 1 with their `zarr.json` files left behind, for both refusal kinds. Earlier groups are processed completely first, including observed coordinate values and engine-owned values (`_materialize_engine_owned_arrays`). What the order guarantees is only that the refused group's own coordinate and engine-owned materialization has not started. Separately, a preallocate that reaches an existing regular coordinate rewrites its `zarr.json`, refused or not (the `update_array_attrs` calls on an existing coordinate in `materialize_regular_coord_array`, `src/firecube/core/zarr/coord_materialization.py`): identical bytes with a new mtime when the coordinate's metadata is unchanged, new bytes when the spec's coordinate attrs changed. The adoption test watches only the engine-owned array for preallocate (`test_preallocate_then_pods_preserve_engine_arrays_and_layout` in `tests/integration/test_engine_owned_arrays.py`); its one-group scenario declares no earlier arrays, so watching the whole group passes there and would not catch any of these cases. Repair: check ownership for every group before the group loop creates or materializes anything.
- **Sharded time coordinates are claimed by inner chunk, and their layout depends on who creates them (pre-existing on `c160535`; run on 2026-10-12).** The coordinate claim compares a sharded coordinate by its inner chunk, not by its shard, so two windows in different inner chunks of one shard are admitted (the `chunk_axis_range` comparison in `ChunkManager.claim_coord_materialization_window`, `src/firecube/core/controlplane/manager.py`). One coordinate declaration also gets different layouts depending on who creates it: an observed (`mode="floor"`) preallocate makes `min(256, slots)` chunks, unsharded (`resolve_coord_chunks` in `src/firecube/core/zarr/_coord_chunks.py`, called from `src/firecube/core/zarr/coord_materialization.py`); grid or irregular preallocate and ingest make the largest divisor of the shard as chunk, inside the declared shards (`_divisor_chunks` and `resolve_effective_layout` in `src/firecube/core/zarr/guard/_layout.py`). For a coordinate that preallocate marked, no lost update is reachable through these claims: only preallocate writes its values, under product-wide claims on which a second preallocate fails at once, and ingest workers only verify it. Not examined: `firecube zarr consolidate-time-coord`. Unmarked (legacy) coordinates, which ingest writes, are covered by the bullet on unmarked time coordinates below. Repair, if one is needed: claim a sharded coordinate by its shard, and create the coordinate with one layout whoever creates it.
- **A slot-window ingest is accepted on an unmarked time coordinate, and two processes can lose a timestamp (pre-existing on `c160535`; run on 2026-10-12).** The group's time coordinate carries neither `firecube_preallocated` nor `firecube_coord_managed` when no preallocate ran or the store predates the markers. Pods then write it through the legacy path under an in-process lock only (`RegionZarrWriter._write_legacy_timestamp` in `src/firecube/core/zarr/region_writer.py`), and pod startup and the per-batch check skip the coordinate by name (`is_pod_written_slot_array` in `src/firecube/core/zarr/guard/engine_owned.py`, used by `DirectRegionAdapter.pod_written_specs` and `IndexedRegionStrategy._pod_written_paths`). Two processes with windows [0,1) and [1,2) in one coordinate chunk, held so that both read before either wrote, both exited 0 and slot 0's timestamp stayed NaT while its data was written (measured on `c160535`); unforced runs can lose a value, rarely (0 of 20 in the research sample; a review sample lost 2 of 20, not re-run); a control whose values were already stored lost nothing; a fresh target with concurrent pods was not tested. The unmarked store was simulated (markers stripped, values reset to NaT). Repair: refuse a slot-window ingest whose time coordinate is absent or unmarked, naming `firecube zarr preallocate`, as the engine-owned refusal does. Preallocate refuses an unmarked observed shell (`tests/unit/test_materialize_regular_coord_array.py::test_floor_mode_existing_unmarked_array_refuses_legacy_shell`), so an unmarked observed shell has no upgrade path today (grid and irregular coordinates were reported upgradable by a review probe; not run here).
- **Staged runs do not enforce static write-once (pre-existing on `c160535`; run on 2026-10-12).** Staged runs write and check static data in the workspace copy, never in the final target, and seeding strips `firecube_static_written` from the workspace (`src/firecube/ingestor/runtime/zarr/staged_metadata.py`), so the write-once check never sees the previous run's values. Promotion publishes array metadata through the session's publisher (`update_document` in `src/firecube/core/zarr/guard/metadata_authority.py`: target attributes win, the workspace adds missing keys), so the marker does reach and stay on the target; it is not consulted. Reproduced after the guarded write layer on 2026-10-14: after a preallocate, or on a target a staged run created, two successful staged runs (the second with `resume_existing=true`) changed a static array from [0, 0] to [1, 1], with the marker on disk throughout. A later staged run with another static payload exits 0 and overwrites it (100 to 900) in every sequence run before the layer: staged then staged, and direct then staged, each with and without a preceding preallocate. A direct run after an unmarked staged overwrite stamps the marker over data it never compared; direct after direct refuses. The `WriteIntent.static` docstring promises `SchemaDriftError` on any later run (`src/firecube/ingestor/templates/direct_zarr.py:861-864`), and the `plans/DONE.md` entry "2026-06-25 — DirectZarr plugin parity — core fixes" (T3, staged-seed marker strip) claim that the final target keeps the marker describes retention only, not enforcement. Repair: verify a staged static payload against the final target (as engine-owned verification does), at promotion or at the first batch.
- **A static array's write transaction is not serialised between processes (pre-existing on `c160535`; read in code on 2026-10-12, not reproduced).** `IndexedRegionStrategy` dispatches static intents outside the slot claims (the `static_intents` loops in `IndexedRegionStrategy._write_groups`, `src/firecube/ingestor/runtime/zarr/strategies/indexed_region.py`), and the whole-array lock that serialises a static array's marker check, write and stamp is held in one process only; non-owner suppression (`suppress_static_emission_for_non_owner`) defaults to false. Two slot-window processes that both emit the same unmarked static array can therefore both pass the marker check and write, the later replacing the earlier when their payloads differ. Identical payloads, the usual latitude and longitude grids, are harmless. Repair: let only the owner of the range that starts at slot 0 emit a static array, or claim the array across processes.
- **`zarr slots --input-data` does not narrow the plan (2026-10-16; read in code, reproduced under a memory cap).** Discovery binds the index only: ranges always cover the whole remaining axis (`src/firecube/cli/zarr/_slots.py` uses `input_data` only to build the ingestor and its context), so two OLCI granules on the 44,180,640-slot grid axis plan 44,180,640 one-slot ranges. Idea: an opt-in flag that keeps only ranges holding at least one discovered item (`inspect_item` per item, mapped through the resolved index, then merged with resume coverage). Costs a discovery pass at planning time; needs a design for several groups, AUTO axes and items outside the axis.

---

### Guard-check cost follow-ups (2026-10-17)

Left over from the guard-check cost work. Per-file costs were measured on 3,000 chunks and the totals scaled, so the totals are calculated, not run.

- **Staged seeding copies every coordinate chunk of a target that holds data (audit row 3; per-file cost ran, totals calculated).** `src/firecube/ingestor/runtime/zarr/staged_metadata.py` copies each file under the group whose path matches `<coord>/c/` into the workspace on the first staged batch (copy 36 us per file, existence test 7 us per file on later batches). On a target with 172,581 coordinate chunks that is 6.3 s for the first batch and 1.2 s for each later one; the same code at 1,725,807 chunks is calculated at 63 s and 12 s. A target that holds only metadata copies only `zarr.json` files. Repair: seed only the chunks of the pod's window, or none, since pods only verify the coordinate.
- **Staged seeding walks the final target twice per batch (audit row 4; per walk ran, totals calculated).** `_discover_zarr_groups` and the group `find` in `staged_metadata.py` each walk every object under the final target, for every staged batch whose target exists, a metadata-only target included. One walk over 173,283 files took 1.67 s (9.6 us per file); four walks per run are 6.7 s, and the same walk over 1.73M files is calculated at 16.7 s each, 67 s per run, with data objects not counted. Repair: discover the groups once per run, or read the children of the root `zarr.json`.
- **Promotion lists the whole workspace, which includes the seeded coordinate chunks (audit row 5; per listing ran on a stand-in, total calculated).** `list_workspace_objects` in `src/firecube/core/zarr/guard/promotion_plan.py` (called from `StorageSession.plan_promotion`) walks every file under the workspace once per staged delta promotion, a fresh target included. Over 173,283 files it took 5.3 s; at 1.73M files it is calculated at 52.8 s. The stand-in was `perf/new.zarr`, not a real seeded workspace. Repair: list only the prefixes the run wrote (the ledger arrays and the `zarr.json` documents), since seeded coordinate chunks are never written by the run.
- **Promotion reads every unclaimed workspace object twice (audit row 8; per file ran, totals calculated).** `_is_unchanged` in `src/firecube/core/storage/session.py`, driven by `promotion_plan.py`, reads the target object and the workspace file for each workspace object that is not a written unit: always the `zarr.json` documents (17 in the measured cube), and, only when the target held data, every seeded coordinate chunk. 22 us per file gave 3.8 s over 172,581 files; the 1.73M-file total is calculated at 38 s. Repair: compare size and mtime first, or skip arrays the run did not touch. Rows 3, 4, 5 and 8 share a cause, so fixing the seeding in row 3 shrinks rows 5 and 8. Since 2026-10-18 promotion no longer compares the chunks of a managed time coordinate. Its final-target `zarr.json` marks it preallocated or coordinate-managed. Other arrays are not classified. The plan lists those chunks UNCHANGED without a call to `_is_unchanged`. A legacy coordinate, the `zarr.json` documents and every other unclaimed object are still compared.
- **The irregular-axis index record hashes every axis value (audit row 31; per 1M values ran, totals calculated).** `canonical_index_payload` in `src/firecube/core/index_resolve.py` formats each axis value of an `IrregularTimeAxis` with explicit values, then `json.dumps(sort_keys=True)` and a hash of the whole list. It runs at startup, once for the record (`as_resolved_index_record`) and once for the identity hash, so up to twice per run. Cost is 1.22 s per 1M values plus 0.09 s for JSON and hash: 54 s per call at 44.18M values and about 540 s at 441.8M (calculated). The smoke-2 run did not exercise it, because its `time` axis is regular. The same code is in v0.1.7. Repair: hash the axis array bytes once, or record the axis length and a digest of its source.
- **Control-plane `ls` callers can read a stale s3fs listing (inferred from s3fs code; not run against S3).** With the fsspec driver on S3, `ls` is served from a per-instance dircache that never expires (`use_listings_cache` defaults to true, `listings_expiry_time` to `None`), and firecube sets none of the options and passes no `refresh`. `find` without `maxdepth` always calls S3 but only adds missing cache keys; it never repairs an existing entry. A listing taken once in a process can therefore stay stale for the rest of that process, and a write by another process or pod invalidates nothing here. The callers that pass no `refresh` are in `src/firecube/core/controlplane/claims.py` (`ls` calls with `# type: ignore[attr-defined]`), `events.py`, `_wal_reader.py`, `_projection.py` and `src/firecube/core/zarr/validation.py`. Repair: decide per caller whether it needs a fresh listing, and pass `refresh=True` where it does.
- **`ls` is missing from the `StorageFilesystem` Protocol (read; the pyright count ran).** Callers in `src/` reach `ls` without the Protocol declaring it, some through `type: ignore` comments. Declaring `ls(uri, detail=False, refresh=False)` makes pyright report 8 errors in 7 test files: `CountingFilesystem` subclasses that override `ls(uri, detail=False)` without `refresh` in `test_crash_recovery_bulk_sweep.py`, `test_bulk_abandon_stale_runs.py`, `test_bulk_clear_stale_claims.py`, `test_resume_guard_enforce_op_counts.py` and `test_time_coord_consolidations_scan.py`, and fakes with no `ls` in `test_driver_parity_deletion.py` and `test_parquet_cli.py`. Alternative not built: a capability Protocol, which the report notes would break `tests/unit/test_filesystem_capabilities.py:47`.
- **`FsspecFilesystem.read_bytes` on s3fs can fail on an object another process wrote (ran on moto, one run per cell).** `cat_file` looks the object up in the listing cache before its GET (`_size` via the cached `_info`; inferred, `_info` was not read), so a read raises `FileNotFoundError` for an object written after this process listed its directory, with zero S3 operations issued; with nothing cached it costs one HEAD before the GET. Every `read_bytes` caller shares this. The obstore driver has no listing cache and was not affected. Repair: bypass the cache for reads that follow another process's write, or disable the listing cache for the control-plane filesystem.

---

### Claim protocol and follow-up work after #86 (2026-10-18)

Internal contributor material: this section is a maintenance inventory for people working on firecube, not user or plugin documentation. Recorded when the abandon fix for #86 was planned. The first entry is a known limitation of the claim protocol, not scheduled. The second and third name the plans that follow #86, in order. The data-loss plan it lists first has landed (2026-10-18), so the second plan is next. The fourth lists reproduced findings that no plan schedules yet. The last list gives every other finding of the same review its disposition. Findings marked reproduced were run against real code during the review; the rest were read in code unless an entry marks them inferred or unverified, and those marks stand. Nothing was re-run when this section was written; the cited functions and the fail-open listing, the segment overwrite, the sweep and the release code were read again in the repository.

- **`abandon_stale_runs` checks a run's heartbeat age and abandons it in two steps (recorded, not scheduled, ruling of 2026-10-18, narrowed 2026-11-06).** `ChunkManager.abandon_stale_runs` checks a run's heartbeat age again immediately before the abandon, but not atomically with it. So a run that heartbeats in that gap is abandoned. The claim clauses of the earlier entry on check-then-act claim transitions are closed (`plans/DONE.md`, 2026-11-06). The run heartbeat is a WAL record. The claim protocol does not cover it.
- **Next plans, in order (ruling of 2026-10-18).** First, closed on this branch on 2026-10-18 (entry in `plans/DONE.md`). A staged promotion published a seeded copy of a time coordinate chunk it did not own. A concurrent windowed `zarr preallocate` that filled a slot then saw it go back to NaT (reproduced through both CLIs). An overwrite restore removed the whole target, `.firecube/` included, before it validated the archive. That also deleted the restore's own claim, so a second restore without `--overwrite` saw no claim and both wrote (reproduced with two real restores). Promotion now leaves the data objects of a managed time coordinate alone. An overwrite restore now validates first and keeps its claim. The residuals are the open entries below. Second, control-plane listings that fail closed. `list_claims` in `claims.py` and `list_run_entries` in `_wal_reader.py` turn a failed `ls` into "nothing there". `_discover_next_part_index` in `events.py` turns it into segment 0. Then `flush` opens `events-00000.jsonl` with mode `"w"` and replaces the first segment (reproduced in memory).
- **Reproduced findings that no plan schedules yet (recorded, not scheduled; each with its consequence).**
    - GenericZarr append stamps the state array `present=1` before the lazy payload computes (`_write_batch` in `src/firecube/ingestor/runtime/zarr/append.py`, `write_dataset_to_zarr` in `write.py`): after a crash, resume reports `timestamps_skipped: 1` and keeps the hole.
    - Span keys `span_{run_id}_{batch_id}_{group}` (`build_span_entry` in `src/firecube/core/controlplane/types.py`) collide across groups such as `g` and `g_` and across runs; the projection keeps one span and drops the other's coverage. Span and schema-verification keys share one namespace in `src/firecube/core/controlplane/_wal_writer.py` (`ManifestWalWriter.record_span_event`, `record_schema_verification_event`).
    - A pod group recovered from the control plane is not URL-decoded (`parse_pod_run_id_slot` in `src/firecube/core/controlplane/repo_utils.py`): `g/x` comes back as `g%2Fx`, so a second `g/x` pod on the same window passes the resume guard.
    - `ObstoreFilesystem._absolute_key` (`src/firecube/core/filesystem/obstore_backend.py`) takes a relative key that equals or starts with the store prefix for an absolute one: two objects list as one URI and the wrong body is read (reproduced on moto).
    - `zarr consolidate-time-coord` (`consolidate_time_coords` in `src/firecube/core/zarr/coord_consolidation.py`, moved there from the CLI on 2026-10-18; its writes still bypass `guarded_write` and `MetadataAuthority`) takes no claim and deletes the original coordinate before it renames the replacement: a `write_timestamp` between snapshot and swap is lost, two consolidators share one fixed `.consolidating` path, and a crash during the delete followed by a retry seals NaT over good values.
    - WAL segment file names sort lexically, so replay goes out of order past index 99999 (`events-{index:05d}.jsonl`, written by `flush` in `src/firecube/core/controlplane/events.py` and sorted by `list_run_segment_paths` in `_wal_reader.py`).
    - Maintenance admission is list-then-claim on another domain (`_acquire_maintenance_claims`, `deletion.py`): deletion sees no claims, an ingest takes a slot claim, deletion takes its `maintenance:*` claim, and both proceed.
- **Disposition of the other findings of the same review (plan 1 is the branch data-loss plan, landed 2026-10-18 and recorded in `plans/DONE.md`, plan 2 the fail-closed listings plan, plan 3 the structured errors plan).** Items marked "see above" are in the entries above.
    - Reproduced data loss or broken coordination: staged promotion reverts a coordinate fill, closed by plan 1 (2026-10-18); overwrite restore deletes its own claim, closed by plan 1 (2026-10-18); `consolidate-time-coord` takes no claim, see above, recorded, not scheduled; failed WAL listing overwrites history, plan 2; archive create of a DirectZarr product with `datetime64` coordinates fails with "cannot convert datetime64 to CBOR" (reproduced; numeric coordinates work), recorded, not scheduled.
    - Listing failure treated as empty: `list_claims` and the sibling claim listings `_list_products` and `_list_claim_files` in `claims.py`, closed 2026-11-06 (`plans/DONE.md`). An absent directory lists empty. Any other listing error propagates. `list_run_entries` and `list_run_segment_paths`, plan 2; `_discover_next_part_index`, plan 2; metadata read failure read as "group absent" in `AppendResumeService._read_metadata` in `append_services.py` (a resume with `resume_existing=True` then takes `mode="w"` at cursor 0, reproduced), plan 2; strict staged resume skips required metadata seeding when discovery fails, and a test pins the swallow, in `seed_staged_metadata_pre_batch` in `batch_runner.py` (reproduced), plan 2; `ObstoreFilesystem.exists` falls back from a failed HEAD to a prefix listing, and an empty listing means absent, plan 2; deciding per caller where a fresh listing is required, plan 2; stale s3fs listings, already recorded in the guard-check cost entry above.
    - Check-then-act, control plane. The claim items closed on 2026-11-06 (`plans/DONE.md`):
        - A `clear_claim` call on a stale claim deleted a fresh successor.
        - The claim sweep had no freshness re-check.
        - A maintenance run discarded its handles.
        - A heartbeat outlived the release of its claim.
        - A rewrite truncated the heartbeat file, which then read as corrupt JSON.
    - Check-then-act, control plane. Open items, recorded, not scheduled:
        - The next segment number of a run is the highest listed number plus 1 (`_discover_next_part_index` in `src/firecube/core/controlplane/events.py`). The create-only segment publication closes the old overwrite, where an abandon replaced a completion. Whether two writers can still pick the same number is not decided.
        - Two consolidations share the run id `TIME_COORD_CONSOLIDATION_RUN_ID` (`time-coord-consolidation`, in `src/firecube/core/controlplane/types.py`). One of them can lose its events.
        - A deletion plan can be stale when maintenance starts (inferred, not run).
        - The heartbeat re-check of `abandon_stale_runs` stays open. See the entries above. Recorded before 2026-11-25. Not re-checked.
        - The admission of a maintenance run is a check-then-act item. See the entries above. Recorded before 2026-11-25. Not re-checked. The admission was reworked on 2026-11-25. Check this item again.
        - The loser of a recovery race has a mirror of the root attributes. `plans/DESIGN.md` records it. Recorded before 2026-11-25. Not re-checked.
        - Stale S3 listings are a check-then-act item. See the entries above. Recorded before 2026-11-25. Not re-checked.
        - Local WAL segments can be read half written. Recorded before 2026-11-25. Not re-checked.
        - The local mirror hard-codes `LocalStore` under the obstore driver. Recorded before 2026-11-25. Not re-checked.
    - Check-then-act, storage and zarr: the append claim released before failed-batch repair, which can truncate or delete a successor's tail (`append_time_groups`, which holds the claim and dispatches the repair, and `_failed_batch`, which does it, in `src/firecube/ingestor/runtime/zarr/append.py`), recorded, not scheduled; archive admission list-then-claim (`_acquire_maintenance_claim` in `src/firecube/maintenance/archive/claims.py`, extracted from the command on 2026-10-19), recorded, not scheduled; two runs passing `ResumeGuard` before either records `started`, recorded, not scheduled; GenericZarr staged seeding outside its ordered gate, recorded, not scheduled; promotion metadata last-PUT-wins, clipped-unit window, static write-once across processes, legacy coordinate read-modify-write and fsspec root exists-then-set, already recorded in `AGENTS.md` or `plans/DESIGN.md` and in the static-array entries above; `zarr scrub`, `zarr state`, multires taking no claim, the zip archive output no-overwrite race, the shared explicit staged workspace, the unit-lock store identity taken from the caller's URI, and the obstore exclusive open being exists-then-put (unused in production), each recorded, not scheduled.
    - Operator commands that do not run: the structured-errors plan (`plans/DONE.md`, 2026-10-20) fixed the refusal texts of `core/` and `ingestor/` and the quoting of the index rebuild hint and `_json_list_hint`. What remains is three items. The first is the help and scaffold hints of `cli/` in the entry "Open after structured errors (2026-10-20)" below. The second is the `multires` advice of `ZARR_MULTI_RES_REMOVED_MESSAGE` in `ingestor/templates/config.py`, which still names a positional `<target>` the command lacks. The third is the command examples in the docs. The archive create and restore previews exit 2 without a TTY. The chunk-ownership refusal page has paths with spaces. The post-crash recovery, inspect and chunk-manager pages show drifted output. The three are recorded, not scheduled. The docs nodes of #86 fix the two recovery pages. The docs lane runs none of the examples.
    - Error paths that replace or lose the original error: obstore close uploading a partial buffer and the PUT error replacing the body's, already recorded above (obstore partial write); `ClaimHandle.__exit__` replacing the body's exception when the delete fails, and `RunSchemaClaims` passing `(None, None, None)` to it, recorded, not scheduled; a claim GET failure during acquisition surfacing as `ControlPlaneCorruptionError` instead of `ClaimConflictError`, so convergence loops do not retry, recorded, not scheduled; restore's failure recording and claim release replacing the restore error, closed by plan 1 (2026-10-18). `restore_archive` in `src/firecube/maintenance/archive/restore.py` (extracted from the command on 2026-10-19) now keeps the claim handle and releases it in `finally`. A failure to record the failure, to release the claim or to close the manager prints a `Warning:` line and never replaces the restore error. A failure to record the start or the success surfaces as the error itself. An interrupt, or a failed failure-recording, can still leave the run `started`; cleanup that replaces the original error in `WorkspaceManager.materialize` and `WorkspaceManager._materialize_remote_uri` (`src/firecube/ingestor/runtime/workspace.py`), `copy_file` (`src/firecube/core/storage/transfer.py`, plus a source handle leak), `zarr_to_zip` (`core/archive/zip/archive.py`), `_restore_data_message` (`core/archive/tensogram/restore.py`) and the `batch_teardown` calls in `_process_batch` of `GenericZarrIngestor`, `GenericParquetIngestor` and `DirectZarrIngestor` and in `process_tensogram_batch` (`generic_tensogram.py`), recorded, not scheduled; the engine reducing batch errors to `str` and logging "Run recorded as status=failed" before recording it (`_failed_batches_message` and the run loop in `src/firecube/ingestor/runtime/engine.py`; the logging call was not located again), plan 3 for the `str` (done 2026-10-20: `PipelineResult.failure` keeps the exception) and recorded, not scheduled for the log order; I/O failures relabelled as domain diagnoses in `_discover_auto_irregular_axis` (`ingestor/runtime/index_binding.py`), `slots` (`cli/zarr/_slots.py`) and `_stored_time_units` (`ingestor/runtime/slot_plan.py`), `discover_regular_observed_coord_values` and `stamp_coord_managed_marker` (`core/zarr/coord_materialization.py`) and `preflight` (`ingestor/runtime/preflight.py`), recorded, not scheduled.
    - Cost on hot and retry paths (calculated from source, not measured): `WalReader.read_run_entry` (`_wal_reader.py`) listing every segment before it reads `run.json`, the resume guard projecting spans twice (the two projection calls were not located again, so no symbol is named), `recursive=False` discovery walking the whole subtree (`discover_input_files` in `src/firecube/core/discovery/_walk.py`, which calls `find` and then filters), the fresh-target check materialising a full listing for one object (`require_empty_data_target` in `src/firecube/ingestor/runtime/output_guard.py`) and `RegionZarrWriter` opening each array twice (`src/firecube/core/zarr/region_writer.py`; the two opens were not located again, so only the class is named), each recorded, not scheduled; staged seeding, promotion and engine-owned whole-array reads, already recorded in the guard-check cost entry above.
    - Placement and layering. Closed on 2026-10-20 (`plans/DONE.md`): operator CLI strings below `cli/` and Click in core.
    - Placement and layering. Open items, recorded, not scheduled:
        - `_literal_delete` in `src/firecube/core/storage/session.py` reaches into the private fields of both drivers. It belongs in `core/filesystem/` as a capability. It was first recorded on 2026-10-15.
        - The claim retry and convergence loop exists twice, in `ensure_resolved_index` and in `_setup_global_zarr_schema`.
        - Four places encode a unit store key:
            - `unit_store_key` in `src/firecube/core/zarr/guard/guarded_write.py`.
            - `_unit_object_key` in `src/firecube/core/zarr/guard/unit_ownership.py`.
            - `_write_unit_store_key` in `src/firecube/ingestor/runtime/zarr/staged_metadata.py`.
            - The key that `_delete_span_by_chunk_keys` builds by hand in `src/firecube/core/controlplane/deletion.py`.
        - `_unit_object_key` once named `'/c/0'` for an array at the store root, where the store holds `'c/0'`. It now guards a root array (2026-10-20). Merging the four is open.
        - No caller can pass a root array, because the store root of a product is always a group. Recorded before 2026-11-25. Not re-checked.
        - The placement review lists other duplicated homes. No symbol was located, and the list was not re-read. Recorded before 2026-11-25. Not re-checked.
    - Records written before the decision: GenericZarr append stamping state early, and consolidation deleting before the rename, see above; restore with overwrite deleting the target before it validates the archive, closed by plan 1 (2026-10-18, with the `.tgm` residual as an open entry below); multi-span deletion changing payload before its records, so a later span's refusal leaves changed data under `active` spans (`delete_spans` in `deletion.py`), recorded, not scheduled; the engine swallowing span-recorder failures as hook failures and recording the run complete with no spans (`_handle_completed_batch` in `engine.py`, which logs an `on_batch_success` hook failure and keeps the batch as success; the span recording itself is `_record_active_spans` in `src/firecube/ingestor/runtime/recording.py`), recorded, not scheduled; maintenance recorded `complete` despite collected errors (`_record_maintenance_completed`, called at the end of `execute_deletion` and of `delete_spans` in `deletion.py`), recorded, not scheduled.
    - Identity encoded in strings: obstore `_absolute_key`, span keys and the undecoded pod group, see above; an array named `<coord>.consolidating` deleted by consolidation (`_resolve_time_dim_for_group` and `_consolidate_group_time_coord` in `src/firecube/core/zarr/coord_consolidation.py`), fsspec folding `a//b` into `a/b` on S3 (no symbol located), a serial run id shaped like a pod id getting an invented range (`parse_pod_run_id_slot` in `repo_utils.py` is the parser; the place that invents the range was not located), groups `g` and `g/` sharing a path but not a claim (no symbol located), run id `outer/inner` invisible to `list_runs` (`ManifestProjection.list_runs` in `_projection.py`), the delete `--pattern` glob not escaping `.` (`ManifestRepository._matches_pattern` in `core/controlplane/repo.py`), credential fingerprints colliding on `|` (`Credentials.fingerprint` in `core/credentials.py`), an ingest run taking the reserved id `time-coord-consolidation` (`TIME_COORD_CONSOLIDATION_RUN_ID` in `types.py`), validation splitting at the first `/c/` of the absolute path (`_extract_indices_from_key` in `core/zarr/validation.py`), and catalog names colliding (`g/a` against `g_a`; `default_catalog_source_name` and `_normalize_source_suffix` in `core/intake.py`), each recorded, not scheduled; WAL segment ordering past 99999, see above.
- **A `.firecube-atomic-*.tmp` file left in `.firecube/claims/` by a killed writer of an older version (found 2026-11-05, open, not fixed).** The fsspec atomic writer now stages under the reserved `.firecube-publish-*.tmp` name, which the listings leave out. The listings still return the old name. `list_claims` reads the 0-byte file and raises `ControlPlaneCorruptionError`. The operator must delete the file by hand. Decision: the listings leave it in until a decision on leftovers.
- **Fencing of data writes (found 2026-11-05, open, not fixed). The decision of 2026-11-05 left it out of scope.** The claim protocol protects the claim records. It does not stop a writer that lost its claim from finishing the chunk write in progress. A run that loses a claim stops at the next batch. Closing the window needs an epoch, carried by each claim and checked at the chunk write or at the commit boundary. The check must also cover the staged promotion, which holds no claim (`ZarrWriteSession`, `src/firecube/ingestor/runtime/zarr/write_session.py`).
- **The lost-response heartbeat has only a fake as test (found 2026-11-06, open, read).** `_CasFilesystem` in `tests/unit/test_claim_heartbeat_warning.py` checks validators and keeps the writes that commit. No test drives a real driver through a write that commits and then loses its response. `ClaimReleaseError` has coverage on a held heartbeat write in `tests/integration/test_claim_transitions.py` and in `test_s3_heartbeat_in_flight_at_release_does_not_recreate_claim` in `tests/integration/test_obstore_claim_atomicity.py`. The Ceph RGW conformance run covers the release timeout for both drivers.
- **A claim listing on `gs` or `memory` returns empty instead of refusing (found 2026-11-06, open, not fixed, ran).** `_held_claims` in `src/firecube/core/controlplane/claims.py` returns no entries for a missing or empty claims directory before it reaches the `ConditionalWrite` check. `list_claims` and `list_product_claims` return `[]` on a protocol without that capability. Acquire, heartbeat and the read of an existing record raise `ConfigurationError`.
- **The claim guard file can be removed through either driver's `rm` (found 2026-11-06, open, not fixed, read, review `r1-filesystem` B1, 2026-11-06).** A recursive `rm` of `.firecube/claims/` removes `.firecube-claims.lock`. Another `rm` of the file does the same. A later compare creates a new guard file. Two compares can then hold different inodes, and both succeed against one validator. No Firecube path removes the guard while a writer runs, because `clear_target` keeps `.firecube/claims/`. The `conditional.py` module docstring states the limit: the guard excludes only writers that take it. Repair, if wanted: refuse the guard file in the `rm` of both drivers.
- **Released claim files accumulate on S3 until the domain is acquired again (found 2026-11-06, open, not fixed, read).** No S3 binding reports `CompareDelete`, because Ceph RGW ignores `If-Match` on `DeleteObject`. An S3 release therefore leaves a `released` record in `.firecube/claims/`. The listings treat it as absent, and the next acquire of the same domain replaces it. A domain that is never taken again keeps its file. `chunks claims clear` reads a released record as no claim, so no command removes the file. A manual delete is unconditional and is safe only while every writer of the product stays stopped.

---

### Open after the branch data-loss fixes (2026-10-18)

Internal contributor material. These are residuals the branch data-loss plan left on purpose or found on the way. Each names its source. None is scheduled.

- **A `.tgm` message that fails to decode after validation leaves a partial target (accepted residual, ruling of 2026-10-18, not run).** `tgm_to_zarr` in `src/firecube/core/archive/tensogram/restore.py` checks the message count, the version of message 0 and the structure before it deletes. It then replaces the target in place. A message that passes those checks and still fails to decode leaves the target half written. The CLI records `failed` for the restore run on a best-effort basis, so the loss is usually visible. Closing it needs stage-and-swap, which the ruling excluded.
- **What a claim refusal records into the target (recorded, not changed, 2026-10-18, read, not run).** `_record_failure` in `restore_archive` (`src/firecube/maintenance/archive/restore.py`) first writes a `started` record for the restore run. It then writes a `failed` one. Both writes are best effort. A restore that another operation's claim refuses therefore attempts to leave a started and a failed run under the target's `.firecube/runs/`. Whether a refusal should record anything is undecided.
- **A restore holds no product barrier against other writer kinds (found by the storage-race review, 2026-10-18, inferred, not reproduced).** Archive admission lists claims and then takes a maintenance claim on its own domain. An ingest takes slot, schema and append claims on other domains. It can start after the restore passed admission and change files under the copy. One admission barrier shared by every writer and maintenance operation would close this.
- **No test for a staged slot-window run on an unmarked coordinate (2026-10-18).** Such a run is legitimate and writes the right values (a probe ran). The rule that publishes an unmarked coordinate's staged PUT depends on it. Four existing staged tests fail under a mutant that skips every coordinate chunk. They are two tests in `test_cf_time_dim_value_dedup.py`, `test_staged_mode_template_parity.py::test_staged_mode_preserves_cumulative_state[direct_zarr]` and `::test_value_dedup_reingest[value_dedup_staged]`. No test names the slot-window case. This is test-writing work.
- **Restore writes control-plane records through a symlinked `.firecube/` before the symlink refusal (2026-10-18, read).** `restore_archive` in `src/firecube/maintenance/archive/restore.py` writes the claim and the `started` run first. Only afterwards does `clear_target` (in `src/firecube/core/archive/_common.py`, called by `core/archive/zip/archive.py` and `core/archive/tensogram/restore.py`) refuse a symlink on a kept path. A symlinked `.firecube/` therefore receives those two writes, although nothing is deleted. The behaviour predates the plan.
- **Four restore refusals have no persistent test (2026-10-18).** Review probes showed them. No test pins them. The first is the symlink refusal: a symlinked target or kept path raises `ConfigurationError` before any delete. The second is the remote `.tgm` root-group replacement, where a remote target keeps mode `"w"`. The third is the tensogram structural-check refusal. The fourth is the relative-target refusal of `tgm_to_zarr`, where `parse_target` runs before any delete. This is test-writing work.
- **A comment in `staged_metadata.py` overstates (2026-10-18).** The comment in `_seed_root_metadata` (`src/firecube/ingestor/runtime/zarr/staged_metadata.py`) says a root "the writer created empty differs". An empty-attrs target root can be byte-identical. The seed then correctly leaves it alone. The fix is one line of wording. Nobody has made it.
- **The test budget missed by 25 lines (2026-10-18, open for a ruling).** The test budget check against base `300a3cc` counts +275 physical test lines against a budget of 250. Each change met its allocation in non-blank code. The tool also counts blank lines and the helper extension. The plan neither trimmed nor loosened the budget.
- **The perf gate's wall term was not applied at the 200-slot fixture (ruling of 2026-10-18).** The W3 median wall of the final tree was 1.269 s against an original control at 1.070 s (limit 1.124 s). An interleaved rerun gave control 1.269 s and 1.218 s, and final 1.218 s and 1.469 s, with one 3.2 s outlier. Rerun control-1 is 1.186 times the original control. Final-1 is below control-1. The two rerun control medians differ by 1.042 times. The counted events were accepted as the gate. Each one is at most the control's, after the allowance of one extra `open` and one extra `open@root` in W3. A wall regression of a few percent is not detectable at this fixture size.

---

### Open after the archive lifecycle move (2026-10-19)

Internal contributor material. These are residuals the archive-lifecycle plan left on purpose or found on the way. Each names its source. None is scheduled.

- **`create_archive` closes the control plane without a guard (read).** In `src/firecube/maintenance/archive/create.py` the `finally` of `create_archive` releases the claim and then calls `manager.close()` bare, so a failing close replaces the archive error or the record error that is pending. `restore_archive` guards the same call and warns. Kept as the command had it.
- **The index docs still say `rebuild` recovers a corrupted or foreign-format record (2026-10-19, read, a docs fix).** `docs/operations/firecube-index.md` promises a recovery that the code refuses. Lines 113-114 of the `rebuild` section say "Use this command when the record is missing, corrupted, or was written by an older Firecube version that used a different format". The table row near line 152 says "Recover a missing or corrupted index record, with no root attrs hash". `ChunkManager._apply_resolved_index_precedence` (`src/firecube/core/controlplane/manager.py:1341`) and `ResolvedIndexRecord.from_json_bytes` (`src/firecube/core/controlplane/types.py:665-712`) reject an unreadable record or a hash mismatch. The review of the prose change found it.
- **Two `ValueError`s of the archive library have no test (2026-10-19, read).** `create_archive` and `restore_archive` raise `ValueError` for an unknown `archive_format`, and `create_archive` for a zip archive given `group`, `start_date`, `end_date` or `variables`. The commands cannot reach either. This is test-writing work.

---

### Open after the consolidated-metadata sweep (2026-10-19)

Internal contributor material. These are the gaps the sweep (`plans/DONE.md`, 2026-10-19) left on purpose or found on the way. Each is recorded, not scheduled.

- **The converter fallback still trusts a group's own snapshot (recorded, not scheduled).** `_open_group_dataset` in `src/firecube/core/archive/tensogram/converter.py`, after a `KeyError` naming `dimension_names`, walks group objects through `_group_from_root`. Its root now reads live through `ZarrIO.open_group`, but a group that carries its own consolidated snapshot is still trusted there.
- **Opens that already passed `use_consolidated=False` before the sweep were not audited for descent (recorded, not scheduled).** Examples are `region_writer.py` and `deletion.py`. Each may still descend through a group object that carries its own snapshot. The snapshot-leftovers plan (`plans/DONE.md`, 2026-10-19) fixed `_compute_touched_data_chunks` and `verify_post_write_integrity`, which now read their arrays by full path from the live root. The loss they caused, neighbouring target cells replaced by fill values on a staged resume, is recorded in the `plans/DONE.md` entry "Zarr and xarray opens that decide read live metadata" (2026-10-19). Reads that still go through a group object: in `append_services.py`, `_read_state_array`, `read_indexed_append_coordinate`, `classify_dataset` and `compute_state_aware_skip_set`; in `write.py`, `_preflight_compare_static_vars`, `_snapshot_group_attrs`, `_restore_group_attrs` and the `r+` group handle of `write_dataset_to_zarr`.
- **`group_exists` ignores `group` in its fallback and returns True for a missing group (recorded, not scheduled; ran in the sweep survey).** In `src/firecube/core/zarr/validation.py`.
- **`_read_existing_append_values` has no caller in `src` (recorded, not scheduled).** In `src/firecube/ingestor/runtime/zarr/append.py`. Its open goes through the live helper rule, so it stays as it is.
- **`validate_zip` does not check that a snapshot agrees with the documents (recorded, not scheduled).** A stale but well-formed snapshot still passes. The sweep makes it report a child document that does not parse, at any depth.
- **`zarr_consolidate` is documented only by a sample line (recorded, not scheduled, a docs fix).** `docs/reference/config.md:40`.
- **`tests/integration/test_cli_input_data_presence.py::test_override_discovery_no_input_data_succeeds` fails in the multi-file recording (recorded, not fixed; ran at `cfcbe27` and at `573748a`).** The plugin-registry reload in `tests/integration/test_cli_zarr_preallocate_slot_index.py` leaves the registry with a stale class.

---

### Open after the snapshot leftovers (2026-10-19)

Internal contributor material. These are the gaps the snapshot-leftovers plan (`plans/DONE.md`, 2026-10-19) left on purpose or found on the way. Each is recorded, not scheduled.

- **A remote `.tgm` restore ignores `--overwrite` and clears nothing (recorded, not scheduled; read).** `_prepare_target` in `src/firecube/core/archive/tensogram/restore.py` returns early for a remote target, so the flag has no effect there.
- **A remote restore of a root-group `.tgm` writes with mode `"w"`, which deletes the target prefix, `.firecube/` included (recorded, not scheduled; simulated on a local path, not run on S3).** In the simulation the restore then failed on its own WAL segment.
- **`from zarr.api import synchronous as zs` is still not flagged by the live-metadata scanner (recorded, not scheduled; optional note from the review of the scanner node).** `test_zarr_metadata_opens_read_live_metadata` in `tests/unit/test_no_raw_fsspec_usage.py` resolves the dotted, aliased, name-imported and bare `import zarr.api.<module>` spellings of `zarr.api.synchronous` and `zarr.api.asynchronous`, but not this one. Closing it cost 9 lines against 2 allowed in the plan.
- **`build_multires_layers` over S3 with obstore fails in Dask tokenization before the snapshot refresh (recorded, not scheduled; found in the review of the item 2 fix, inferred to predate it, not run on S3).** The failure is a `PanicException`.
- **The restore snapshot test covers one group only (recorded, not scheduled).** `test_remote_grouped_restore_refreshes_existing_root_snapshot` in `tests/integration/test_tensogram_archive.py` restores one group (`--group g1`), because a multi-group archive made its output order vary before the name-order fix. A refresh after several groups is untested. A `g3` group can be added now that new archives list groups in name order.
- **The live-metadata scanner misses a literal `getattr` and an assigned callable (recorded, not scheduled; independent review of the snapshot leftovers, inferred, not a production caller).** `getattr(zarr, "open_group")(p)` and `op = zarr.open_group` followed by `op(p)` returned no hit in `test_zarr_metadata_opens_read_live_metadata` (`tests/unit/test_no_raw_fsspec_usage.py`) while opening a stale shape. The repair is to resolve both spellings or to reject indirect open forms. It adds to the `from zarr.api import synchronous as zs` entry above.

---

### Open after the CLI and API building blocks plan (2026-11-07)

Internal contributor material. The plan added a public facade module and `open_product` (`plans/DONE.md`, 2026-11-07). The module is gone, and the maintenance functions are methods of the product (`plans/DONE.md`, 2026-11-27). Each item is recorded, not scheduled. The label names the evidence.

- **Phase B is not scheduled (recorded, read).** The gate in `tests/architecture/test_cli_boundary.py` keeps `UNTIL phase-b` rows for these commands. Each needs a method of the product behind it. The item "`ingest` runs behind an operation" is closed: `ingest` is the product method `p.ingest` (`plans/DONE.md`, 2026-11-27). The items "`parquet validate` and `parquet consolidate`" and "`advise batch-size` and `advise compliance`" are closed: the commands call `p.parquet` and `p.advise` (`plans/DONE.md`, 2026-11-29). The methods behind `chunks delete`, `chunks list` and `zarr index show` exist too. The rows named below stay until the CLI imports behind them go.
    - `chunks delete` and `chunks list` work on more than one store. `p.chunks` and `firecube.list_products` serve them. The rows of `chunks/_manager.py` remain.
    - `zarr index show` derives coordinates. The rows of `index.py` remain.
    - `archive inspect` dispatch.
- **49 import rows carry `UNTIL unscheduled` (recorded, read).** The rows are CLI modules that import from outside the allowed list. Grouped by reason:
    - Config (5 rows): `firecube.core.config` and `firecube.core.runtime`, from `_ctx.py`, `_input_filters.py`, `archive/_create.py` and `zarr/_slots.py`.
    - Observability (11 rows): `firecube.core.observability`, from 11 modules, `_errors.py` among them.
    - Plugin registry and tooling (12 rows): `firecube.ingestor.registry.loader`, `firecube.ingestor.registry.metadata`, `firecube.ingestor.devtools.scaffolding`, `firecube.ingestor.config.engine` and `firecube.ingestor.config.coercion`.
    - Source admission (4 rows): `firecube.core.discovery`, from `_input_filters.py`, `_input_sources.py`, `_typed_options.py` and `_uri_policy.py`.
    - Catalog (1 row): `firecube.core.intake`, from `catalog.py`.
    - Render types (4 rows): `firecube.core.controlplane.types`, `firecube.core.controlplane.metadata_snapshots` and `firecube.core.zarr.metadata_documents`, from `chunks/` and `snapshot/`.
    - Error classes (3 rows): `firecube.ingestor.errors` and `firecube.ingestor.runtime.preflight`.
    - Runtime-defined errors (3 rows): `IndexRecordError`, `SlotWindowError`, the slot-plan errors and `PLAN_RANGE_CEILING`.
    - Plugin setup helpers (6 rows): `configure_ingestor`, `capture_producer`, `DirectZarrIngestor`, `firecube.core.zarr.layers` and `firecube.core.zarr.validation`.
- **`--codec` was interpolated into SQL (closed, read, 2026-11-29).** `p.parquet.consolidate` checks the codec against `_PARQUET_CODECS` in `src/firecube/_api/parquet.py` before it opens DuckDB. The CLI refuses an unknown codec with exit 2. The decision is in `plans/DONE.md`, 2026-11-29.
- **`firecube.core.api` exports the private name `_compute_group_identity_hash` (found, not fixed, read).** Rename it or drop it from the facade.
- **Two classes were named `SlotWindowError` (closed, read, 2026-11-30).** One was in `src/firecube/core/errors.py` and one in `src/firecube/ingestor/runtime/preallocate.py`. The module `preallocate.py` now imports the core class, and `firecube.errors` exports it.
- **Plugin suites fail against this branch (found, not fixed, ran).** The suites of `firecube-mtg-fci-l1c` and `firecube-sentinel3-slstr-aod` read or pass `engine_config.write_mode`. Other plugin suites fail through the removed `--output-format` and `write_mode` option. Migrate each plugin to `ctx.execution.write_mode`.
- **`tests/integration/test_cli_input_data_presence.py::test_override_discovery_no_input_data_succeeds` fails in the full lane (found, not fixed, ran).** It fails by test order with `tests/integration/test_phase3_single_group_preserved.py` and passes alone. It fails on the base commit too.
- **`ChunkManager` allocates a `firecube_chunks_*` temporary workspace that close never removes (found, not fixed, read).** The code is in `src/firecube/core/controlplane/manager.py` and `repo.py`. The defect is older than the plan.
- **Some `ChunkManager` method docstrings carry private-caller prose (found, not fixed, read).** A docs page that renders the members would publish it. `docs/reference/product.md` must render the class without members for this reason.
- **The archive dry runs are weaker than the real run (found, not fixed, read).** They do not read every entry of a standalone (full) zip archive for its CRC. An incremental backup chain is read in full, so its dry run does check the CRC. With `--overwrite` they do not refuse a symlink at a kept target path. The real run refuses it inside the run.
- **`tgm_product_label` returns `None` for a missing or unopenable `.tgm` (found, not fixed, read).** `archive restore` without `--product-name` then says the archive records no label. It does not say the file is missing.
- **A real archive restore validates the zip metadata, or the tensogram structure, twice (recorded, read).** The preflight and the run each validate.
- **`zarr slots` resume coverage builds its own manager (found, not fixed, read).** It builds the manager from a storage configuration without the anonymous override.
- **`zarr index rebuild` reports the label mismatch first (recorded, ran).** The case is an unknown plugin with a different `--product-name`. The error used to name the plugin first.
- **The `--all-products` scan of `chunks` reads the label of each store twice (recorded, read, state after 2026-11-29).** `list_products` reads each store label in `src/firecube/core/controlplane/manager.py`, and `src/firecube/cli/chunks/_manager.py` opens the store, which reads it again. `zarr index show` and `zarr index verify` no longer resolve the label again. They open once and use `p.records.find_index_record` and `p.zarr.index.verify`.
- **The docs-coverage test checks the prefix of a facade directive, not that the name is in `__all__` (found, not fixed, read).** The facade module that this entry named is gone. The facades are now the top-level `firecube` and `firecube.plugin_sdk`.
- **Five literal aliases of result records are not exported from the top-level `firecube` (recorded, read).** They are `ReleaseOutcome`, `ArchiveState`, `RecordedState`, `InventoryState` and `CheckedScope`.
- **Plugin hooks receive the run id `zarr-preallocate`, and the control plane records `preallocate:<hex>` (found, not fixed, read).** Decide which id the hooks get.
- **`open_product` with `require_label=False` and no name labels an unlabelled store with its URI (recorded, read, state after 2026-11-27).** A handle opened with an explicit name keeps that name, also when it equals the URI (`_run_label` in `src/firecube/_api/ingest.py`). An unnamed handle on a store that records no label takes the `PRODUCT_NAME` of the plugin when `p.ingest` runs. The handle is then rebound to that label. A plugin with no `PRODUCT_NAME` raises `MissingProductNameError`. The label by URI remains for every other method of such a handle.

---

### Open after the CLI surface rework (2026-11-07)

Internal contributor material. The rework recorded the product label once and made `-t/--target` the one spelling of the product URI (`plans/DONE.md`, 2026-11-07). Each item below is recorded, not scheduled. The label names the evidence.

- **Coherent snapshots do not capture the label record (recorded, read).** `_CONTROL_DOCUMENTS` in `src/firecube/core/zarr/metadata_documents.py` lists the schema, the index and the slot index, and not `.firecube/product.json`. A restore from a snapshot cannot recover the label.
- **An unparsable claim record lets a foreign label through on an unlabelled store (recorded, read).** `_read_json` in `src/firecube/core/controlplane/product_label.py` returns `None` for text that is not JSON, so `_label_from_records` skips that record.
- **`RunEventWriter` objects outlive a deleted store (recorded, read, inferred).** `repo._writers` in `src/firecube/core/controlplane/repo.py` caches a writer per product and run. `_wal_writer.py` reuses a cached writer, so a store that is deleted and created again can receive a stale writer. Same family as the stale label cache that the rework removed.
- **Observation snapshot argument validation and compaction admission run after the label stamp (recorded, read).** `ChunkManager.take_snapshot` stamps an observation snapshot before `_check_take` in `src/firecube/core/controlplane/metadata_snapshots.py` validates the arguments. `ChunkManager.write_checkpoint` stamps before `_assert_compaction_allowed` in `src/firecube/core/controlplane/repo.py` refuses. A refused call can leave a new `product.json` in a store that had none. A coherent snapshot checks its arguments before `verify_holder` stamps, so it is not affected.
- **Library refusals that raise a plain `ValueError` exit 70 (recorded, read).** The slot range checks, the reserved attribute check and the tensogram decode check give "Error: ValueError: ..." and the debug hint. `zarr multires` converts the `ValueError` of its layer check to `click.ClickException` in `src/firecube/cli/zarr/_multires.py`, so that check exits 1 with no debug hint. Raise `ConfigurationError` at those sites so that they exit 2. `src/firecube/ingestor/extensions/patterns.py` raises a plain `ImportError` for a missing trollsift. It must raise `OptionalExtraMissingError` so that it exits 4.
- **`_delete_from_s3` never deleted an object (recorded, read).** `DeletionEngine._delete_from_s3` in `src/firecube/core/controlplane/deletion.py` passes `StorageUri` representations to `fs.exists`. The defect is older than the rework.
- **An obstore S3 store with an HTTP endpoint and `path_style=True` raises a `PanicException` when it is pickled (recorded, ran in a review).** The message is "Expected config prefix to start with aws_". It comes from the pickle path of the obstore dependency, not from a Python raise in `src/firecube/core/filesystem/store_factory.py`. An in-memory pickle round trip reproduced it. Anonymous and ordinary credential configurations round-tripped. `firecube advise compliance` on S3 with the obstore driver can reach it. The failure does not come from the CLI identity code.
- **`zarr validate` on a nonexistent store exits 1 with "Group ... not found" (recorded, ran in the smoke run).** `src/firecube/cli/zarr/_validate.py` turns `FileNotFoundError` into `click.ClickException`. The command must tell a missing store from a missing group and exit 4 for the store.
- **A half credential pair given only through the environment reaches botocore (recorded, ran in the smoke run).** With `FIRECUBE_ACCESS_KEY` alone, the command exits 4 with "Unable to locate credentials". The refusal that names both environment variables appears only for a config file (`src/firecube/core/config.py`). Apply the refusal to the environment too.
- **A supplied storage session of another format bypasses the format of the plugin class (recorded, read).** The rework moved the output format to the plugin class. A caller that passes its own `StorageSession` can still write another format through it.
- **A configure-time refusal leaves the temporary workspace on disk (recorded, read).** The rework adds one more trigger. The workspace is created before the refusal.
- **The dry run has no targeted claim read (recorded, read).** `ChunkManager` has no method that reads one claim. The dry run calls `manager.repo.read_claim_by_domain` in `src/firecube/ingestor/runtime/base.py` and `index_record.py`. That reads the repository behind the facade.
- **Four previews skip the exclusive maintenance claim check (found by the final review, 2026-11-07, read).** The previews are `zarr metadata set`, `zarr metadata apply`, `adopt` and `zarr preallocate`. The dry-run branches in `src/firecube/maintenance/zarr/metadata/run.py` (`apply_zarr_metadata_revision`) and `adopt.py` (`adopt_product`), and in `preallocate.py` (`preallocate_product`) return before any `check_exclusive_maintenance` call. A held claim makes the real run exit 1 and the preview exit 0. `index rebuild`, `snapshot take`, `release create` and the ingest dry run do refuse.
- **The dry run does not cover three refusals of the real run (recorded, read).** They are the staged sparse-window refusal, the DirectZarr pod-startup check of dtype and schema drift, and the remote `AUTO` irregular axis.
- **The release preflight reads the snapshot ref outside `ChunkManager` (recorded, read).** `latest_snapshot_id` in `src/firecube/core/controlplane/metadata_snapshots.py` takes a filesystem, and `src/firecube/maintenance/release/create.py` passes `session.fs()`.
- **A `file://` URI that `Path.as_uri()` builds percent-encodes brackets, and the label lookup then reports no label (recorded, read).** `src/firecube/core/storage/uri.py` treats the path of a file URI literally by design. Decide whether a bracket in a store path is supported.
- **A `ConfigurationError` raised inside the batch-processing hook (`_process_batch`) exits 1, not 2 (recorded 2026-11-08, read).** `PipelineFailedBatchesError` wraps the error, and the error boundary classifies the wrapper as `CHECK_FAILED` (1), not `USAGE` (2). A moved-field read in that hook is one case (`plans/DONE.md`, 2026-11-08). Whether batch aggregation should preserve the class of a configuration refusal is open for a decision.

### Open after structured errors (2026-10-20)

Internal contributor material. These are the gaps the structured-errors plan (`plans/DONE.md`, 2026-10-20) left on purpose or found on the way. Each is recorded, not scheduled.

- **Three help and scaffold hints under `cli/` do not run (recorded, not scheduled, ruling of 2026-10-19, five of eight closed 2026-11-07).** The CLI surface rework replaced the `advise compliance`, `catalog intake` and `archive restore` examples with long flags and `file:///` paths. A test parses every example against its own command (`tests/cli/test_help_conformance.py`). Two rows remain in the list, and they hold three hints.
    - `src/firecube/cli/plugins/commands.py:279` and `:284`: `create_plugin` prints `cd {project_path}` and `firecube plugins install --editable {project_path}` with the path unquoted, so a path with a space splits into two arguments.
    - `src/firecube/cli/_shared_options.py:246`: the shared `--dry-run` help promises no changes in every command, but `chunks claims clear` refuses the flag without `--all-stale` (`src/firecube/cli/chunks/_claims.py:185`).
- **Some refusals reach the operator only as a traceback (text change 17 of the structured-errors entry in `plans/DONE.md`, recorded, not scheduled, read).** Their last line is now the library sentence, with no flags in it. Three classes:
    - (a) Uncaught `ValueError`s on the CLI path, where an operator sees a traceback: `ZarrTemplateConfig.from_options` in `src/firecube/ingestor/templates/config.py:274` (`zarr_multi_res`) and `:279` (unknown template options); `src/firecube/ingestor/runtime/configure.py:120` (unknown options) and `:243` (the obstore driver with a storage type other than local or s3).
    - (b) An uncaught `ManifestError` (a `FirecubeError`, not a `ValueError`): the one `manager.execute_deletion` raises under `firecube chunks delete` (`src/firecube/cli/chunks/_delete.py:275`).
    - (c) Library-only `ValueError`s, with no operator traceback: the slot-range checks in `src/firecube/ingestor/config/engine.py:190-233` for library callers, and `StorageConfig.validate` in `src/firecube/core/config.py:95` when called directly (the CLI adapter at `src/firecube/cli/_ctx.py:68` catches it and exits 1).
    - The fix for (a) and (b) is to raise caught `ConfigurationError` subclasses and map them at the boundary.
- **Seven exception-text helpers do the same job (recorded, not scheduled, final review, recounted on 2026-11-12 with `rg`).** `exception_text` in `src/firecube/core/zarr/guard/engine_owned.py:62`, `_error_text` in `src/firecube/core/controlplane/deletion.py:364`, in `src/firecube/maintenance/archive/errors.py:78`, in `src/firecube/maintenance/release/create.py:75` and in `src/firecube/maintenance/zarr/metadata/errors.py:83`, `_text_keeping_message` in `src/firecube/ingestor/runtime/index_record.py:110` and `_cause_text` in `src/firecube/ingestor/runtime/slot_plan.py:154` each return a `Message` when the exception carries one, else its text. Merge them beside `Message` in `src/firecube/core/errors.py`. `_cause_text` requires a `FirecubeError`. The others take any exception.
- **One refusal of the resolved-index record still flattens (recorded, not scheduled; review of the index node).**
    - `verify_index_record` in `src/firecube/ingestor/runtime/index_record.py:338` builds the unreadable-record detail with `str(exc)`, the shape that flattened a `Message` in the other two verdicts.
- **The batch summary does not trim some trailing parts (recorded, not scheduled; review of the engine node).** `Message.without_trailing_stop()` in `src/firecube/core/errors.py` (moved unchanged from `src/firecube/ingestor/runtime/engine.py` on 2026-10-20) trims a trailing full stop or space from plain text only. A final `Param`, `PluginOption`, `Operation` or `CommandName` whose shown text ends that way, and a nested `Message` under a format spec, keep it. No site ends that way today. The repair is a change to that method.
- **The `product_uri` fact of two refusals holds the object's repr (recorded, not scheduled).** `src/firecube/core/duckdb/bridge.py:61` and `src/firecube/core/archive/tensogram/metadata.py:199` pass `str(...)` of a `StorageUri`; use `.to_str()`.
- **The `multires` advice keeps text the command does not accept (recorded, not scheduled).** `ZARR_MULTI_RES_REMOVED_MESSAGE` in `src/firecube/ingestor/templates/config.py:35` uses `CommandName(("zarr", "multires"), library="ZarrMultiresBuilder.build")` so the CLI text stayed byte-identical, and that advice names a positional `<target>` the command lacks. `Operation("multires")` would print `--target <target> --product-name <product_name>`; switch to it as a listed text change. The `multires` key was deleted from `OPERATION_FUNCTIONS` and `OPERATIONS` on 2026-10-20 because nothing raised it. The switch must restore both entries and the `multires` sample in `tests/cli/test_click_error_boundary.py`.
- **Some CLI sites print `str(exc)` of a source that is not a `Message` (recorded, not scheduled).** `src/firecube/cli/_uri_policy.py:99` and `:109`, `src/firecube/cli/advise.py:126`, `src/firecube/cli/_command_schemas.py:85`, `src/firecube/cli/plugins/mgmt.py:150` and `src/firecube/cli/plugins/registry.py:118`. None of their sources is converted, so nothing is lost today. A source converted later needs `render` at the site.
- **The boundary gate does not scan module constants or `warn` arguments (recorded, not scheduled, read).** `tests/architecture/test_cli_boundary.py` checks the strings that raise, log or warn. Seven locations escaped it (the brief counted nine strings): `bridge.py:27`, `core/formats/_input_filters.py:22`, `engine_owned.py:56-57`, `templates/config.py:34`, `slot_plan.py:248`, `engine.py:95-96` and `ingestor/errors.py:137`. The change converted them by hand, and nothing stops a new one.
- **The generated plugin scaffolding names CLI commands (recorded, not scheduled; read, 57 strings).** `git grep -c 'firecube [a-z]\|--[a-z-]' -- src/firecube/ingestor/devtools` counts 57 matches across `scaffolding.py` (30) and the templates under `_templates/` (27). They are output for a plugin author, not a refusal, and they sit outside the gate.
- **16 of the 17 exceptions that carry fields fail a pickle round trip (recorded, not scheduled, not rerun here).** A survey script run at `573748a` found it. That survey found 16 of 17 field-carrying exceptions failing. `AppendBatchFailed` and `PipelineFailedBatchesError` carry fields now, and both also fail: `pickle.loads(pickle.dumps(x))` and `copy.copy(x)` on constructed instances raise `TypeError` for missing constructor arguments (ran at `9576ad3`). Nothing pickles a `PipelineResult` (`pipeline_workers` is a thread pool, `engine.py:598`), so no caller is hurt today. A process pool would need a `__reduce__` on each. `ConfigFileError` and `RemovedConfigKeyError` did not raise `TypeError`: they came back with a wrong sentence. Both now rebuild from their constructor facts (2026-10-20). The other classes stay as recorded.
- **The types of a refusal's message are not exported from a facade (recorded, not scheduled).** `Message`, `Param`, `PluginOption`, `Operation`, `CommandName`, `Placeholder` and `RefusalContext` live in `firecube.core.errors` and are in no `__all__`. A plugin author cannot raise a refusal that carries facts without a deep import.
- **`RangeOverlapError` prints a command in its docstring (recorded, not scheduled, read).** `src/firecube/ingestor/errors.py:103` says "Abandon the conflicting run first: firecube chunks runs abandon ...", and `docs/reference/exceptions.md:50` renders it. Name the operation without the shell text. Update the page after the docstring changes.
- **Carried from the plan (recorded, not scheduled).**
    - `tests/integration/test_cli_input_data_presence.py::test_override_discovery_no_input_data_succeeds` fails after `tests/integration/test_phase3_single_group_preserved.py` in one run; it also failed at `573748a`. It is the order-dependent failure of the entry above, with a second trigger.
    - `tests/integration/test_preallocate_slot_group_env.py::test_env_unbounded_slot_group_raises_usage_error` never reaches its "no resolvable extent" branch (x1 review).
    - `tests/integration/test_maintenance_claims.py:454` sleeps a fixed 2.5 s.

---

### Open after STAC source discovery (2026-10-26)

Internal contributor material. STAC source discovery (#97, `plans/DONE.md`, 2026-10-26) left these out of scope on purpose. Each is recorded, not scheduled.

- **Reading `http(s)://` asset hrefs: the anonymous download is done, the rest is open (recorded, not scheduled, read).** `ctx.materialize` downloads an `http://` or `https://` href to the run workspace. It calls `download_http_source` in `src/firecube/core/filesystem/ops.py`, which sends one streaming GET without Range requests, no credentials and no extra headers. The engine never calls `ctx.materialize`. A plugin hook must call it. These parts stay open and belong to the same work:
    - Signing URLs, and credentials or headers for `http(s)://`. Firecube does not generate or refresh signatures and does not supply configured authentication headers. An href that is already signed in its query string reaches fsspec whole.
    - Listing a tree over `http(s)://`. `open_source_filesystem` does not admit `http(s)://`.
    - Asset alternates. `SourceItem` carries one href per asset. An `s3://` twin of an `https://` asset, which the STAC API can publish as an alternate, is not carried, so a run cannot prefer the bucket copy.
- **An `http(s)://` download stops after 300 s (recorded, not scheduled, read).** `download_http_source` passes no timeout. The fsspec client session keeps the default total limit of aiohttp, 300 s (`aiohttp/client.py`, `ClientTimeout`). A transfer that takes longer fails. The fix needs a timeout setting and a test with a stalled read.
- **The `item_ids` list of the `stac_discovery` run record is unbounded (recorded, not scheduled, read).** `BaseIngestor.stac_discovery_record` in `src/firecube/ingestor/runtime/base.py` writes the sorted `collection/item_id` of every discovered STAC item into the record. The record grows with the item count of the run.
- **Tensogram loads when `firecube.core.api` is imported (recorded, not scheduled, read).** `src/firecube/core/api.py` imports `require_tensogram` from `src/firecube/core/archive/tensogram/_compat.py`. That module imports `tensogram` and `tensogram_xarray` at module scope. `plans/STYLE.md` requires lazy optional dependencies, and `pystac-client` follows that rule.
- **`stac_search` has a different precedence in `ingest` and in the `zarr` commands (recorded, not scheduled, read).** In `ingest`, an `--option stac_search=…` value overrides `--stac-search`, because the loop over the free-form options runs after the flag is stored. In `configure_ingestor` (`src/firecube/ingestor/runtime/configure.py`), `--stac-search` overrides the option. The refusal for a missing `stac://` source does not see a value given through `--option`.
- **Uppercase `FILE:///x` in `ctx.materialize` returns `<cwd>/FILE:/x` (recorded, not scheduled, pre-existing).** `LocalSourceFile` in `src/firecube/ingestor/runtime/workspace.py` finds the local path with `local_path_from_target`, which accepts the lowercase `file://` only. The scheme match of a URI is case-insensitive, so the result is wrong.
- **The fallback materializer has no `file://`, `SourceItem` or `http(s)://` branch (recorded, not scheduled, read).** `RuntimeIngestContext.materialize` in `src/firecube/ingestor/types/context.py` uses the fallback when no workspace materializer is configured. It resolves an existing path or the `local_path` of a `SourceFile`. Any other value raises `RuntimeError`.
- **Paging of a STAC search has no limit on the number of pages (recorded, not scheduled, read).** The paging in `src/firecube/core/discovery/_stac.py` refuses a next link that repeats a request. It also refuses `MAX_CONSECUTIVE_EMPTY_PAGES` empty pages in a row. An API that returns new, non-empty pages without end keeps the run paging.
- **The paging request key ignores a `request_modifier` on the IO (recorded, not scheduled, inferred from the key code).** `_request_key` in `src/firecube/core/discovery/_stac.py` hashes the href, method, body and the headers of the session and the link. A `request_modifier` on the `StacApiIO` can change the headers after that. Two requests that differ only in such headers count as a repeat.
- **Static `catalog.json` catalogues (out of scope, recorded).** `stac://` names one collection of a STAC API with item search. A static catalogue has no search endpoint; walking its links is a separate backend.
- **Zarr prefixes as source (out of scope, recorded).** An asset whose href is a Zarr store is handed through as an href, nothing more. Discovery does not open it, list it or treat its groups as granules.
- **Multi-collection joins (out of scope, recorded).** One `stac://` URI names one collection, and several sources are deduplicated and sorted, never joined. A plugin that pairs items across collections overrides `discover_source_files` and calls `discover` once per collection.
- **Item identity reaches the engine only for `SOURCE_ITEMS` plugins (recorded, not scheduled, read).** `SourceItem.identity` is `collection/item_id/asset_key` for a STAC asset. A plugin without `SOURCE_ITEMS` receives href strings, so `files_hash` (`src/firecube/ingestor/runtime/batching.py`) and the AUTO-axis item manifest (`_item_identity_hash` in `src/firecube/ingestor/runtime/index_binding.py`) hash the href. No resume path reads `files_hash` today; `ResumeGuard` decides on WAL state and `slice_meta_keys`. Item-keyed resume is its own change.
- **A walk href and a STAC asset with the same href are not deduplicated (recorded, not scheduled, read).** Their identities differ (href vs `collection/item_id/asset_key`), so a plugin without `SOURCE_ITEMS` can receive the same href twice when a file-tree source and a STAC source both reach it.
- **`cli_test_plugin` cannot complete a run against a `file://` target (recorded, not scheduled, ran).** Its `_process_batch` returns `OutputPaths(primary=Path(ctx.target))`, which turns `file:///x` into `file:/x`; the run then fails with `ValueError: Malformed URI`. Reproduced on clean HEAD (14e7f94) with `firecube ingest cli_test_plugin --input-data <dir> --target file:///<dir>/out.zarr ...`. `tests/integration/test_ingest_stac_options.py` patches `_process_batch`.

### Open after the CLI URI rule (2026-10-24)

Internal contributor material. The CLI URI rule (`plans/DONE.md`, 2026-10-24) left these gaps on purpose. Each is recorded, not scheduled.

- **A `file://` path is literal everywhere, and RFC 8089 does not read it so (recorded, not scheduled, 2026-10-24).** `file:///tmp/a%20b` names a directory `a%20b`. RFC 8089 and Python's `url2pathname` read it as `a b`. A move to decoding needs three parts. `StorageUri.to_str` must encode. The local adapters must decode once. A rule must cover the locations that are already persisted.
- **Core keeps URI helpers that accept bare paths for library callers (recorded, not scheduled, read).** The helpers are `parse_uri`, `local_path_from_target`, `storage_uri_from_target` and `parse_target` in `src/firecube/core/uris.py`. Three more sit beside them: `ProductTarget.resolve` in `src/firecube/core/product/target.py`, `resolve_dataset_target` in `src/firecube/core/product/resolver.py` and `_storage_uri_from_raw` in `src/firecube/ingestor/runtime/base.py`.
    - `local_path_from_target` and `storage_uri_from_target` match a lowercase `file://` only (`src/firecube/core/uris.py:137` and `:149`). A library caller that passes `FILE://` gets a path under the working directory.
    - Ran: `local_path_from_target("FILE:///tmp/x")` returns `<cwd>/FILE:/tmp/x`.
    - Merging these helpers onto `StorageUri` is its own change.
- ~~**The `--input-data` flag stayed outside the CLI URI rule (recorded, not scheduled, inferred).**~~ Closed 2026-11-01 (issue #118). The `--input-data` of `ingest`, `zarr preallocate` and `zarr slots` goes through `parse_and_validate_source_uri`. `ingest` no longer calls `is_remote_target` or `local_path_from_target`, and the two gate rows are gone. See `plans/DONE.md`, 2026-11-01.
- **`StorageUri.parse` keeps userinfo and a port of an `s3://` authority in the bucket name (recorded, not scheduled, inferred).** The authority is the parsed network location (`src/firecube/core/storage/uri.py:114`). Bucket-name validation is a separate policy.
- **The CLI rule does not check the `[storage]` config of a config file (recorded, not scheduled, read, and the example values inferred).** `_storage_uri_from_base` in `src/firecube/cli/chunks/_manager.py` refuses a base URI without `://` and passes any other value to `StorageUri.parse`. `derive_target_uri` in `src/firecube/core/config.py` returns `target_path` unchanged. A config value such as `FILE:///data` or `file://localhost/data` passes the first check.
- **The coherence refusal says "change --target" for every option (recorded, not scheduled, read).** `validate_uri_storage_coherence` in `src/firecube/cli/_uri_policy.py` ends its sentence with `change --target to ...`. The sentence is the same for `--source` and `A_URI`, and for `--target` itself. Pinned tests hold the text, so a fix needs a new text and a change to those tests.

---

### Root-cube smoke follow-ups (2026-10-26)

Internal contributor material. Two plugin smoke tests wrote a cube at the store root `/` and under named groups, on branch `fix/root-group-cube`. The fixes that the branch takes up are not listed here. Each bullet below records an item and schedules nothing. The evidence for these items is not in the repository. The smoke tests never wrote a cube at a root that the plugin declared as `/`. The AOD scratch plugin stripped `/` to `""`. The FCI root preallocation exited 1.

- **A `.tgm` archive drops nested multires groups (B1, recorded, not scheduled, ran).** `zarr_to_tgm` archives the root arrays and the direct subgroups of the root. A cube at the root loses the groups below `multires/` (`src/firecube/core/archive/tensogram/converter.py:171-182`). Cell T6 fails at `/` on local and fsspec S3.
- **The repair of an existing root group reloads a consolidated snapshot, and six sites reload a group through `root[group]` (B2, recorded, not scheduled, inferred).** No cell covers B2. A review reproduced it: with a stale snapshot, a failed tail survives a repair that reports success. The reload is `root[group]` at `src/firecube/ingestor/runtime/zarr/append_failure.py:253` (the review cites `:246`). The other sites are `append_order.py:67`, `append_services.py:922`, `append_services.py:1006`, `write.py:481` and `write.py:307`, all under `src/firecube/ingestor/runtime/zarr/`. They break the live-read rule in `plans/DESIGN.md`. Only the reload in `schema.py` is repaired.
- **The S3 obstore driver fails at `/` in cells T5, T6, T8, T10 and T12 (recorded, not scheduled, ran).** The five fail the same way on `14e7f94` and on the branch. T6 fails earlier on this driver: archive creation fails with `Expected config prefix to start with aws_`.
- **Recovery with an accepted base run id that contains `__group=` stays ambiguous (recorded, not scheduled, ran).** `parse_pod_run_id_slot` in `src/firecube/core/controlplane/repo_utils.py` decodes the group with a regular expression (`repo_utils.py:58` in the review, the `__group=` branch is at lines 60-64 today). A base run id that contains `__group=` can read as a pod run id with a group. The probe used an accepted base, not a malformed encoded group.
- **Staged promotion replaces a group document whole (recorded, not scheduled, read).** `_merge_promoted_document` in `src/firecube/ingestor/runtime/zarr/write_session.py:180-181` returns the promoted payload unchanged when either document is not an array. The target's group document is therefore replaced, and its attributes are not merged. For a root group, the document also holds the index mirror (inferred). `plans/DESIGN.md` records that repeated staged root seeding replaces the workspace root document.
- **The index-mirror claim and a schema claim can lose an edit of the root document (recorded, not scheduled, inferred).** `_write_root_mirror` (`src/firecube/core/controlplane/manager.py:1920-1940`) and `set_group_attrs` (`src/firecube/core/zarr/region_writer.py:803-829`) each edit the root `zarr.json` under their own authority. Two processes that hold different claims can interleave. Inferred from the two claim domains, not run.
- **`_delete_from_s3` passes `str` paths to the filesystem (recorded, not scheduled, read).** `_delete_from_s3` in `src/firecube/core/controlplane/deletion.py` (lines 1076-1080 after the smoke-fixes plan) calls `fs.exists` and `fs.rm` with strings and silences pyright. A `TODO(uri-refactor)` comment marks it. The filesystem route `_delete_with_filesystem` is fixed (`plans/DONE.md`, 2026-10-26).
- **A GenericZarr cube at `/` records odd span paths (recorded, not scheduled, ran).** When the plugin spells the root `/`, a span lists array paths as `//<name>`, and its state array is `//firecube_timestamp_state`. The span key ends with `_/`. The sources are `src/firecube/ingestor/runtime/zarr/append_services.py:343` and `:1223`, and `src/firecube/core/controlplane/types.py:525`. Every maintenance command copes, the same way as under a named group.
- **Two group comparisons read the group raw (recorded, not scheduled, read).** `_slice_dedupe_key` (`src/firecube/core/controlplane/manager.py:112`) and the slot-group check in `src/firecube/ingestor/runtime/resume_guard.py:679` compare the group string as recorded. The spellings `""` and `"/"` name the root group and compare as different groups (inferred). Normalise the group before the comparison.
- **A DirectZarr span records a `state_array` that DirectZarr never creates (recorded, not scheduled, read).** `src/firecube/ingestor/runtime/coverage.py:170` sets `<group>/firecube_timestamp_state` for every span. Before the smoke-fixes plan, deletion recorded an error for the missing array. Commit `f2e8d1c` makes `delete-span` take the chunk boundaries from the time-chunk grids of the span's own arrays (`plans/DONE.md`, 2026-10-26). The record still names an array that does not exist. Decide whether to stop recording it or to make the field optional.
- **The zip restore omits the `Groups:` line for a root cube (recorded, not scheduled, ran).** The restore prints `Variables`, `Coordinates` and `Control-plane` lines and no `Groups:` line.
- **Replication cell G8 asserts the wrong behaviour now (recorded, not scheduled, ran).** G8 expects that a plugin which declares no group lands at the root. The plugin now declares `/` itself, so the cell is moot. It fails on `14e7f94` and on the branch. Retire the cell or turn it into a test of the declared root.
- **Smaller smoke findings (recorded, not scheduled, the label follows each item).**
    - `zarr compare` of a grouped store against a root store prints one missing line per array. The output gives no hint that the arrays are the same under a group. It reports no difference in group attributes or coordinate attributes (ran).
    - `zarr consolidate-time-coord` finds no time coordinate on a GenericZarr cube (ran). On a coordinate-managed DirectZarr cube it refuses by design.
    - `chunks snapshots rebuild` prints `records=2`, then `chunks snapshots status` prints `Records: 0` (ran, both AOD cubes).
    - The finding order of `advise compliance --profile cf-18` changes between runs (ran, AOD).
    - Check CF005 flags `time` units `''` on a coordinate stored as `datetime64` without a `units` attribute (read). Decide whether the advisor reads the dtype.
    - A repeat ingest without `force_reingest` prints the overlap as `[0, 2]` for the slot range `(0, 3)`. The text mixes inclusive and half-open bounds (ran, FCI log `22b`).
- **Found by the root-cube smoke fixes and left open (2026-10-26).** The next bullets record what the reviews and the acceptance runs found. The branch did not fix them.
    - **Other `rm` calls expand glob characters in an s3 product name (recorded, not scheduled, read, the exposure inferred).** `delete_spans` in `src/firecube/core/controlplane/deletion.py` (line 1534) calls `fs.rm(uri, recursive=False)`. Non-recursive s3fs `rm` still expands glob characters. `claims.py`, `repo.py`, `src/firecube/core/filesystem/ops.py` (lines 409 and 419, both recursive) and `src/firecube/core/storage/session.py` call `rm` on paths built from the product URI. The exposure there is inferred. The fix of `chunks delete` deletes the literal object only (`df0c538`).
    - **`execute_deletion` drops the manifest records although the storage delete failed (recorded, not scheduled, ran).** The method keeps going when `storage_errors` is not empty. `chunks delete` prints `Storage errors: 1` and exits 0, and a fresh manager finds no record for the object that remains. Retain the records of the objects that were not deleted, and keep `--manifest-only` as it is.
    - **A repeat append records a span with `arrays: []`, and `chunks delete-span` then exits 1 (recorded, not scheduled, ran).** The error is `missing span.arrays`. The command still removes the populated spans. The result is identical on base `14e7f94` and on the branch. A cube without the repeat append exits 0. Admit a span with no coverage as a no-op.
    - **Legacy spans without a recorded time dimension trust the default name (recorded, not scheduled, ran).** A spatial axis named like the default can be taken for time, and `delete-span` then deletes chunk keys along that axis. A review notes that the collateral refusal covers more spans than the ambiguity needs.
    - **The `.tgm` restore drops the shard layout, and the archive skips `processing_baseline` and `source_products` (recorded, not scheduled, ran).** The skipped arrays have an unsupported dtype. The restore keeps the codecs and loses the sharding wrapper.
    - **`archive list` of a `.tgm` with no messages prints `Messages: 0` and exits 0 (recorded, not scheduled, read).** `archive validate` and `archive info` fail on the same file. Make `list` refuse it. Commit `c574606` made `validate` refuse the empty archive.
    - **An s3 bucket-root product URI maps the product name to the bucket (recorded, not scheduled, inferred).** The run also doubles a path segment (`src/firecube/cli/chunks/_manager.py`). Resolve deletion against the bound product URI, or refuse a bucket-root product before any change.
    - **`deletion.py` imports `_literal_delete` from `src/firecube/core/storage/session.py` (recorded, not scheduled, read).** The import couples control-plane deletion to a private name of the session. A public name in the filesystem layer removes it. The existing entry on `_literal_delete` in the placement list above holds the same move.
    - **The remote `.tgm` restore of a root group still writes with mode `"w"` and bypasses the target check (recorded, not scheduled).** This is the open item on the remote restore in "Open after the archive lifecycle move" above. The smoke-fixes plan fixed the local restore only.
    - **Scrub has no CLI command (recorded, not scheduled, read).** Only the library function `run_scrub` in `src/firecube/core/zarr/scrub.py` exists. With `include_orphans=True` it now finds candidates in a DirectZarr container that it did not find before.
    - **`advise compliance --profile cf-18` exits 1 on the AOD cubes (recorded, not scheduled, ran).** The findings are missing CF metadata of the plugin data and are identical on `14e7f94` and on the branch. The expected exit 0 was wrong.
    - **The AOD cell-binning premise is disproved (read).** The entry for the plugin owners below holds the finding. The plan changed no plugin.
- **For the plugin owners: the plugin repositories need three changes (recorded, not scheduled, read).** These are outside this repository.
    - FCI declares `""` for its flat store (`_group_plan.py:29-31`). It must declare `"/"`. Its `flat_store` path is a plugin-side workaround for what core now provides.
    - The AOD cell-binning check needs no change (`ingestor.py:481`). The planning premise that it builds its own `<target>/daily/zarr.json` path was disproved by reading the code. The check joins the groups of the discovered units with `root.join(*group.split("/"), "zarr.json")`. `StorageUri.join` drops empty segments (`src/firecube/core/storage/uri.py:131-132`). Both `""` and `"/"` therefore give `<target>/zarr.json`.
    - The AOD `provenance_bytes` default is 1048576 (`processing.py:128`). A real day of 970 granules needs 2311834 bytes (ran, AOD smoke).
    - AOD refuses `--write-mode staged` (`ingestor.py:372`). A staged run at the root is therefore not tested with this plugin.

---

### GenericZarr on the guarded write layer (2026-10-14)

**Status**: FUTURE. It follows the DirectZarr write session. `guarded_write`, `metadata_authority` and `promotion_plan` exist in `src/firecube/core/zarr/guard/`, and DirectZarr uses them. `GenericZarrIngestor` uses none of the three.

GenericZarr writes through xarray (`to_zarr`) in `write_dataset_to_zarr`, with a per-batch `zarr_append` claim and the ordered gate for in-process order. Zarr leaves overlapping writers to the caller, so nothing below the claim protects a stored unit or a `zarr.json`. Four parts, in this order:

- **`DatasetRegionAdapter`.** Turn each xarray region write of `write_dataset_to_zarr` into footprints (array path plus index box in stored geometry) and send one task per stored unit (shard if sharded, else chunk) through `guarded_write`. The Dask race inside one unit is already closed: with `align_chunks=True` and `xarray>=2026.2.0` (which aligns Dask tasks to shards), a region write whose inner chunks share a shard keeps every value (run on xarray 2026.2.0 and zarr 3.2.1: `[11, 12, 13, 14]`). What the adapter adds is what xarray does not give: the chokepoint's unit locks against other writers of the same unit, absent unit reporting for region writes, and bounded concurrency. Done when region writes go through `guarded_write` and report absent units, with a test that a region write whose inner chunks share a shard keeps every value; that test passes on the current path and is kept as regression coverage, not as a fail-first test.
- **Bounded region mode (opt-in).** A preallocated extent and a slot mapping the plugin declares; disjoint units are then written concurrently, each under its unit lock. Today two concurrent appends grow the shape and one writer's tail is lost silently, so the ordered gate stays the default. Tail growth stays serial: a plugin that does not declare the mapping keeps the append path.
- **Generic staged delta.** Promote a GenericZarr staged run through `promotion_plan` and `publish_plan` instead of `upload_tree`, with the units the run proved written. This also ends the staged all-fill retention: a staged run that rewrites a whole unit to the fill value deletes the object in the workspace (`write_empty_chunks=False`) and promotion by `upload_tree` only copies, so the target keeps the old values. The engine already takes the delta path for a host that reports `_staged_promotion_units`; GenericZarr does not report them. The smaller repair (staged workspace writes keep empty chunks) is not a substitute for the delta.
- **`AppendCoordinator`.** Allocation of the append tail, the cursor and batch order stay serial and move behind one object (`AppendResumeService`'s cursor, `AppendOrder` and `OrderedWriteGate` become its parts, with the per-batch `zarr_append` claim) so the adapter and the bounded region mode share one source of the next slot.

Fold into these the GenericZarr metadata sites that bypass the metadata authority (`metadata_authority`: `zarr.json` changes only under a held authority; its five editing operations `create_or_open_array`, `grow_array`, `set_attributes`, `set_attributes_if_absent` and `update_document` re-read the node from the store under the per-node lock; `grow_array` never makes an array smaller; `update_document` applies a caller-supplied merge under that lock and does not restrict the result, so a caller can shrink; `publish_document` replaces the document it is given and `publish_document_if_absent` writes only where none exists, and neither re-reads):
- Creation and append `to_zarr`, in `write_dataset_to_zarr` of `src/firecube/ingestor/runtime/zarr/write.py`. xarray writes `zarr.json` itself there, so these need a seam, or the authority is held around them. The region `to_zarr` of the same function (`mode="r+"`, no append dimension, `consolidated=False`) writes only chunk payload: a traced region write put a data chunk and no `zarr.json` on xarray 2025.10.1 and 2026.7.0. It belongs to the adapter above, not to this list.
- `_consolidate_metadata_best_effort` in the same file, a separate metadata writer (it rewrites consolidated metadata).
- `_restore_group_attrs` in the same file, which rewrites the first-write group attributes after an append (`attrs.put`).
- State-array creation: `ensure_timestamp_state_array` in `src/firecube/core/zarr/state.py`, reached from `ensure_existing` in `append_services.py`; it creates the array and then writes its attributes in a second metadata write.
- The shrink in `_truncate_group` of `append_failure.py` (`repair_failed_group` resizes every append-dimension array back to the batch start; a fresh group is deleted). The authority has no shrink or delete operation, because DirectZarr never needs one; this one needs a decision on whether the authority gains it.
- `root.attrs["receipts"]` in the `write_lock` docstring example of `GenericZarrIngestor` (`src/firecube/ingestor/templates/generic.py`): a plugin hook writes root attributes from the main thread, outside any authority. Only the example is in the repository; plugin code that follows it is not covered.

---

### Unit write buffer, step 2 (2026-11-02)

**Status**: FUTURE. It follows step 1. Step 1 is done (`plans/DONE.md`, 2026-11-02). `UnitWriteBuffer` (`src/firecube/core/zarr/guard/unit_buffer.py`) and the DirectZarr feeder (`src/firecube/ingestor/runtime/zarr/strategies/_buffered_regions.py`) exist behind the opt-in field `zarr_unit_write_buffer`, which is off by default.

Step 2 makes the buffer the default write path of both ingestors. It has two parts:

- **GenericZarr as the second feeder.** Add a `DatasetRegionAdapter` (see the previous section) that implements the `UnitSink` Protocol over `guarded_publish` and `guarded_write`. The buffer stays shared. Only the feeder and the sink differ.
- **The default.** Switch the field on only after every condition below holds.

Conditions before the buffer is a default (each recorded, not scheduled):

- Staged runs and slot-window runs on real data. Step 1 measured one serial direct run on one slot.
- S3 targets.
- Lossy codecs. The lossless list is `bytes`, `zstd`, `crc32c` and `sharding_indexed` with `bytes` and `crc32c` index codecs. Widen it only with tests for each added codec.
- `pipeline_workers` above 1 with the buffer. The field is refused with `zarr_region_write_concurrency` above 1 today.
- A byte cap per buffer. The buffer holds the encoded bytes of every open unit of a slot, with no limit.
- Partly supplied units. Today a unit that is not supplied completely goes out as box writes. A look-ahead or an encoded merge could publish it once.
- Time-deep units. The feeder takes units one slot deep only.
- A layout copy, such as reshard or rechunk. It needs an intake of already-encoded inner chunks.

The 0.2.0 virtual output needs a reference publish. A reference is a path, an offset and a length, inlined bytes or a missing entry. No object stands at the key of the unit. Two things follow:

- A reference sink is a second sink behind the same buffer.
- The reference publish is a new operation on the frame of `guarded_publish` (unit lock, footprint, `on_result`). `guarded_publish` publishes bytes or no object only.

Review notes of step 1, open:

- **`publish_unit` does not detect a codec or endianness change made between `describe_array` and the publish (recorded, not scheduled, read).** Under the lock it checks the layout and the clip only. A payload encoded against the old codecs would be stored under the new metadata.
- **A `fixed_extent` writer keeps its no-growth precondition (recorded, not scheduled, read).** `publish_unit` and `write_box` go through the cached handle. Growth of the array by another process during the run is not detected.
- **The buffer describes an array once per buffer (recorded, not scheduled, read).** Another process can grow the array during a slot. A non-fixed writer then refuses a publish when the growth changed the clip of that unit, and the batch fails. Growth outside the published unit succeeds and keeps the other cells. There is no retry.

---

### §35 Repo-wide cross-package private-import hardening

**Status**: OPEN
**Scope**: architecture invariant, static test
**Priority**: medium

### Motivation

Post-implementation review during PR #40 preparation found that `test_import_boundaries.py` protects the templates/plugins boundary but not the CLI, and that no test enforces "no cross-package underscore imports" anywhere in the tree. RF-12 (`test_cli_no_private_cross_subsystem_imports.py`, added by PR #40) closes the CLI-specific gap, but the underlying repo-wide invariant is still missing. AST scan of `src/` at PR #40 review time found several cross-subsystem private imports that should be triaged individually:

- `src/firecube/ingestor/runtime/telemetry.py:22` — `from firecube.core.observability.metrics import _to_number, normalize_run_summary`
- `src/firecube/ingestor/runtime/tensogram/strategy.py:28` — `from firecube.core.archive.tensogram.converter import _find_time_dim`
- `src/firecube/core/zarr/validation.py` (the `_open_fsspec_url` import) — `from firecube.core.filesystem.ops import _open_fsspec_url  # type: ignore` (already an accepted deviation per DESIGN.md fsspec allowlist)
- `src/firecube/core/archive/tensogram/converter.py:35` — `from firecube.core.filesystem.ops import _open_fsspec_url` (same — accepted deviation)
- Possibly others surfacing when the invariant is added

### Proposed approach

1. AST-scan `src/firecube/**/*.py` for `ImportFrom` nodes with `name` starting with a single underscore and `module` in a different first-level subpackage than the importing file (e.g., `firecube.ingestor.X` importing from `firecube.core.Y` is cross-subsystem; `firecube.core.zarr.X` importing from `firecube.core.zarr._Y` is same-subsystem).
2. Build a `_PERMANENT_ALLOWLIST` seeded from the AST scan, with an explicit rationale per allowed entry (mirror the `test_no_raw_fsspec_usage.py` pattern).
3. For each currently-allowlisted entry, decide: **promote** (rename to public), **accept** (document in DESIGN.md §"Accepted Deviations"), or **defer** (leave in allowlist with a TODO reference).
4. Reject any NEW cross-subsystem private import that is not in the allowlist.

### Not this branch

PR #40 closes the CLI-specific gap only. The repo-wide invariant, allowlist seeding, and individual triage are follow-up work. The CLI boundary test planned alongside this section has landed (2026-10-18): `tests/architecture/test_cli_boundary.py` forbids Click and `firecube.cli` imports below `cli/`, CLI text in `core/` and `ingestor/` strings, private `core` and `ingestor` modules imported by `cli/`, and `cli/` modules over 500 lines. It covers private modules, not private names; the repo-wide private-name invariant above stays open.

### References

- `tests/architecture/test_cli_no_private_cross_subsystem_imports.py` — RF-12, the CLI-scoped precursor
- `tests/architecture/test_import_boundaries.py` — the existing templates/plugins invariant to model after
- `tests/unit/test_no_raw_fsspec_usage.py` — the canonical `_PERMANENT_ALLOWLIST` pattern

### §29 Test suite overhaul

**Goal:** Reduce noisy static/docs failures and raise behavioral bug-detection
power in the default test loop.

**Current state:**
- The default test loop must prioritize runtime behavior over static prose,
  broad snapshots, and implementation-shape checks.
- Test quality rules live in [TESTING_STANDARDS.md](TESTING_STANDARDS.md).
- High-risk missing behavior coverage lives in [TEST_GAPS.md](TEST_GAPS.md).
- Generic tests must use neutral sample product/plugin names unless the test is
  explicitly about an external plugin migration path.

**Direction:**
1. Keep the fast lane focused on behavior and failure modes.
2. Keep docs/static/help checks narrow, semantic, and outside the default
   behavioral signal when practical.
3. Replace mock-heavy or assertion-light tests with real behavior tests around
   deletion, workspace cleanup, storage operations, plugin management, and
   source readers.
4. Prioritize the P0/P1 gaps in [TEST_GAPS.md](TEST_GAPS.md).

**Acceptance criteria:**
- Default development and CI lanes are explicit and documented.
- A one-line help/prose diff does not fail the fast behavioral lane.
- Strict collection has no unexpected dependency skips.
- Every remaining xfail names an accepted TODO item and removal condition.
- The highest-risk control-plane and deletion bugs are covered by behavior
  tests, not only static checks.

---

### §8 Tensogram ingest routing

**Goal:** Clarify whether `GenericTensogramIngestor` is a public plugin base class, an internal write-path adapter, or both.

**Current state:**
- `GenericTensogramIngestor` exists in `src/firecube/ingestor/templates/generic_tensogram.py` and is exported from `firecube.ingestor.api`.
- `firecube ingest --output-format tensogram` currently accepts only plugins based on `GenericZarrIngestor`, then dynamically borrows `GenericTensogramIngestor._process_batch`.
- A plugin that directly subclasses `GenericTensogramIngestor` appears likely to be rejected by the current CLI guard because it is not a `GenericZarrIngestor` subclass.
- `GenericTensogramIngestor` currently supports only local `.tgm` targets.

**Decision (2026-06-11):** Tensogram is BOTH the archive format and a proper public output format, with the same first-class status as `GenericZarrIngestor`. `GenericTensogramIngestor` is a public plugin base class: direct subclassing must be supported and CLI-routable, the runtime `type()` class synthesis in `cli/main.py` must be replaced with explicit strategy/capability routing, and the local-only target restriction must be lifted via staged upload (reusing the `archive create` temp-file + transfer pattern). See `plans/AUDIT.md` (C4).

**Phase 0 — DONE (2026-06-11):** tensogram dependency upgraded `0.17.0` → `0.21.0` (all three packages, pins `>=0.21.0,<0.22`). See DONE.md 2026-06-11 for details, including the legacy-archive validate fix and the checked-in 0.17 compat fixture.

**Verified broken today (evidence for Phase 1, confirmed identical on tensogram 0.17 and 0.21 — pre-existing, not upgrade regressions):**
- `firecube ingest <plugin> --output-format tensogram --target file://.../out.tgm` fails with `[Errno 21] Is a directory`: the control-plane root (`.firecube/`) is created *inside* the `.tgm` target path before the strategy writes, turning the target into a directory. The synthesized-class path inherits zarr-oriented target preparation that is wrong for a single-file format.
- Archive restore loses time-coordinate encoding: CF `units`/`calendar` live in xarray `.encoding` and are never serialized by the converter, so restored cubes get a raw float64 ns-epoch time coord that xarray cannot decode back to datetime64. Restored variables also receive the raw base-entry dict (`name`, `zarr_chunks`, `zarr_compressor`, `zarr_fill_value`, nested `attrs`) as variable attrs — metadata pollution. Fix: serialize variable `.encoding` (at least time units/calendar) into the firecube message metadata and reapply on restore; map only real attrs onto restored variables. **Ownership: this is a firecube bug, not a tensogram one** — the metadata frame is free-form (room to store encoding), the engine's base-entry passthrough is fed by keys we put there, and our restore path already post-processes the decoded dataset. No upstream change required; optional upstream nice-to-haves (a variable-attrs convention in tensogram-xarray base entries, a logical datetime64 dtype hint in tensogram descriptors) are tracked in IDEAS.md, not blockers.
  - The same loss makes `archive create --archive-format tensogram` refuse a store with a non-Gregorian time coordinate. `zarr_to_tgm` raises `CalendarArchiveError`, because the archive carries no CF time encoding. The fix above must also lift that refusal.
  - The zip format keeps the encoding. `archive restore` accepts a `.zip` or a `.tgm`.

**Phase 1 — DONE (2026-06-11):** `DatasetProducer` protocol defined in `ingestor/contracts/`; CLI `type()` synthesis removed; direct `GenericTensogramIngestor` subclasses are now CLI-routable via protocol-checked strategy selection. `_GenericBatchIngestor` dissolved; `GenericZarrIngestor` and `GenericTensogramIngestor` re-parented directly onto `BaseIngestor`. Evidence: `tests/unit/test_tensogram_routing.py`, `tests/unit/test_template_hierarchy.py`. See DONE.md 2026-06-11 audit dispositions C3, C4.

**Phase 2 plan (separate feature branch) — OPEN:**
1. Fix single-file target handling: control-plane root must not be created inside a `.tgm` path (product-local control plane next to the file, or workspace-local) — resolves the `Is a directory` failure above.
2. Lift the local-only restriction via staged write: `.tgm` to the run workspace, upload through `StorageSession`/`create_filesystem` (extract the existing `archive create` remote pattern). `--write-mode staged` for remote targets; `direct` stays local-only with a loud error. One-driver invariant respected.
3. Control-plane parity: record spans with `SpanCoverage(write_strategy="tensogram", time_dim_name=...)`. Decide ResumeGuard semantics for an overwrite-only format (recommended: each run replaces prior spans for the same slice, `force_reingest`-like).
4. Restore fidelity: fix the time-encoding loss and attrs pollution described above; adopt `verify_hash=True` on decode/restore when frames carry `HASH_PRESENT` (0.21 feature; legacy frames skip with a note, mirroring the validate behavior shipped in Phase 0).
5. Config hygiene: implement or delete the unused `tensogram_message_granularity` field in `TensogramTemplateConfig`.
6. Public surface: scaffolding template, `tests/fixtures/tensogram_capable_test_plugin` (added to the conftest sessionstart guard), remote staged-upload integration test (moto), golden-help regen.
7. Docs + doctrine: output-format page under `docs/concepts/output-formats/` (via `write-user-doc`/`write-plugin-doc` prompts), DONE.md entry closing §8, AGENTS.md "Where things live" update.

---

### §5 Catalog and standards integration

**Goal:** Build a bridge from Firecube's internal view (Zarr + WAL-backed control-plane records) to higher-level discovery standards.

**Direction:**
- Starting from existing Intake support, explore emitting STAC or OGC EDR-style metadata as optional helpers.
- Keep this layer optional and generic. Firecube should not lock users into a single discovery stack.

---

### §7 Safe parallel ingestion patterns

**Goal:** Parallelize ingestion on Kubeflow/Argo safely without a transactional store.

**Current state:**
- `AppendStrategy` (used by `GenericZarrIngestor`) serializes writes with a process-local lock. `pipeline_workers>1` parallelizes preprocessing but still writes one batch at a time.
- `IndexedRegionStrategy` (used by `DirectZarrIngestor`) writes pre-planned, disjoint index ranges via `RegionZarrWriter`. No appends. `IndexedRegionStrategy.write_groups()` auto-computes `expected_time_count` from `WriteIntent.ts_index`; undersized timestamped arrays hard-fail instead of resizing at write time. This is the building block for safe parallelism.
- `FilesystemClaimService` (`src/firecube/core/controlplane/claims.py`) provides exclusive write claims with heartbeat-based stale detection.
- T3 (§7-GENERIC) complete: `GenericZarrIngestor` now uses `WriteDomain(category="zarr_append", ...)` — the construction lives in `src/firecube/ingestor/runtime/zarr/batch_runner.py` since the §22 facade thinning, wired from `templates/generic.py`; integration fixtures updated in `tests/integration/test_maintenance_claims.py` and `tests/integration/test_obstore_claim_atomicity.py`. Code commit: `6329217`.
- T2 (§7-DIRECT) complete: `DirectZarrIngestor` now uses `WriteDomain(category="zarr_region", name=f"{group}:schema")` for schema setup and `WriteDomain(category="zarr_region", name=f"{group}:slot={ts_index}")` for per-slot intent dispatch via optional `claim_for_slot`. `IndexedRegionStrategy.write_groups()` groups intents by `ts_index` and uses fallback `claim_for_slot → claim_for_group → nullcontext`.

**Verified evidence (from review)**: `DirectZarrIngestor.claim_for_group()` used to build `WriteDomain(product=product, category="zarr_group", name=str(group_name))` — per-group granularity only. §7-DIRECT changed this to schema and per-slot `zarr_region` claims. The remaining safe-parallelism gap is the planner/orchestrator layer that assigns deterministic, disjoint index ranges before dispatch.

**Recommended safe model today:** Append writes serialize to one writer per `(product, group)`. DirectZarr writes may run concurrently only across pods with pre-planned disjoint slot/group ranges via the `firecube zarr slots` planner. Intra-pod `pipeline_workers > 1` no longer loses slots that share a stored chunk or shard: read-modify-write of one (store, array, unit) is serialised per process (`src/firecube/core/zarr/guard/_unit_locks.py`; `tests/integration/test_chunk_ownership_races.py`). The per-slot claim still has no retry loop, so a same-slot collision between in-flight batches can fail hard (reproduced 2026-07-12, before the unit locks; not re-run since). Cross-process safety is still slot windows over whole stored units. For large per-slot payload plugins (~14.8 GiB/slot measured for the largest so far), scale via `pipeline_workers=1` × N disjoint-range pods; total cluster memory is unchanged but sized per-pod it fits standard nodes.

**§7-sub / Phase 3 planner — DONE (2026-05-28):** See DONE.md (section 7-sub) for full deliverables. Engine/template-level planner with deterministic time-to-index mappings, chunk-aligned ranges, `firecube zarr slots` JSON output, `firecube zarr preallocate` schema preflight, `--slot-start/--slot-end/--slot-size` CLI flags, K8s env discovery, 6-row ResumeGuard conflict matrix, and per-pod `run_id` derivation are all shipped. (These commands originally shipped as `firecube plan` / `firecube zarr setup-schema` and were later renamed.)

    **§7-Phase 3.1 hardening — DONE (2026-05-28):** See DONE.md §7-Phase 3.1 for full deliverables. Closes 5 safety gaps surfaced by external review: strict `global_expected` coverage enforcement, intent-group-in-schema hard fail, all-arrays chunk validation, `--slot-group` CLI flag + env var, group-aware ResumeGuard, slot-range-aware completed-span check, split bypass semantics (`resume_existing` vs `force_reingest`), and `--slot-group` propagation through capability gate + plan output. All 4 final verification reviews approved. Commits: C1=94d167e, C2=4a5212e, C3=ba90260.
    **Phase 3.2 follow-up DONE (2026-05-29):** See DONE.md §7-Phase 3.2 for full deliverables. Closes 6 review issues: run_id slot_group isolation, strict schema validation via SchemaDriftError + verify_array_spec, per-group slot_size in firecube plan, _ParallelExecutionState + ctx._ctx escape removal, pod-startup schema verification + audit record, docs drift cleanup. All 4 final verification reviews approved. Commits: C1=37f7521, C2=80583a2, C3=84bb1bb, C4=6b6f3a1, C5=450f8f7, C6=416a4b6.
    **Phase 3.3 external-review follow-up DONE (2026-05-29):** See DONE.md §7-Phase 3.3 for full deliverables. Closes 6 external-review issues: sequential slot filter parity, terminal partial chunk + plan-to-ingest contract, URL-encoded slot_group in run_id + WAL reader, phantom group prevention in capability gate + pod-startup, operator docs refresh, sharding test assertion strengthening. All 4 final verification reviews approved. Commits: C1=9fce649, C2=545689f, C3=40977ca, C4=8fc455d, C5=c6fd238, C6=269acdf.
    **Phase 3.4 external-review follow-up DONE (2026-05-30):** See DONE.md §7-Phase 3.4 for full deliverables. Closes 3 additional review issues: phantom global_expected validation added to the planner CLI preflights (now `firecube zarr slots` + `firecube zarr preallocate`), warn_if_misaligned terminal-partial awareness, sharding test spy on xr.Dataset.chunk. All 4 final verification reviews approved. Commits: C1=604a4d8, C2=a9fc6e8, C3=adf41dd.
    **Phase 3.5 external-review follow-up DONE (2026-05-30):** See DONE.md §7-Phase 3.5 for full deliverables. Closes 2 additional review issues: firecube plan fail-closed on blocked partial-chunk ranges (silent slot-loss bug fixed), zarr_schema() called exactly once per plan invocation. All 4 final verification reviews approved. Commits: C1=2992425, C2=8fda71a. Phase 3.6 follow-up DONE 2026-05-30 (closes 1 additional review issue). Phase 3.7 follow-up DONE 2026-05-30 (closes 2 additional review issues: CLI error remediation text + operator docs refresh). Phase 3.8 follow-up DONE 2026-05-31 (closes 2 additional review issues: delete-span remediation now includes --product/--force/full safety flow + regression test strengthened to lock runnable shape).

    **Builds on:** §4a (DONE.md) — `IndexedRegionStrategy` is the missing primitive that enables disjoint-region writes. §21, §23, §23-AUTO, §7-DIRECT, §7-sub, and Phase 3.1 are all DONE as of 2026-05-28. Safe within-group parallelism for `DirectZarrIngestor` plugins is delivered for pod-written time-indexed arrays over whole stored units; an unmarked time coordinate and the static-array transaction are still unsafe between processes (see the open items near the top of this file).

---

### §37 `compare_zarr_stores` chunk-wise value comparison — DONE (amended 2026-11-08)

`_values_equal` in `src/firecube/core/zarr/validation.py` does not load whole arrays. It walks each array in chunk-aligned slabs from `_chunk_aligned_slabs`. `_COMPARE_SLAB_BYTES`, 512 MiB per store, is the target size of a slab. A slab can exceed the target when slabbing recurses into a leading axis with a chunk extent greater than one. For the shape (2, 16384, 16384), the chunks (2, 1024, 1024) and 4 bytes per item, the slabs are 1073741824 bytes (1 GiB, measured). The accounting does not charge that leading extent against the recursive budget (`src/firecube/core/zarr/validation.py`, near line 383). This entry records the limit. The source is unchanged. The walk compares and discards each slab and stops at the first slab that differs. It keeps NaN-aware equality for float, complex, datetime and timedelta dtypes. The entry of `plans/DONE.md` on value comparison in chunk-aligned slabs records the decision. An earlier version of this entry said that the function loads whole arrays with `left[:]`. That statement was stale.

The floor of a slab is one chunk. A single chunk larger than the budget is still decoded whole.

Do not use 512 MiB as a bound in a memory estimate for a comparison.

---

### §38 `zarr validate` time-dimension detection — DONE (2026-10-26)

`zarr validate` finds the time dimension of a group in three steps. It takes
the `--time-dim` value, then the `firecube_timestamp_state` array, then a rank-1
array whose attributes mark it preallocated or coordinate-managed
(`_marked_time_coord_dim` in `src/firecube/core/zarr/validation.py`). A report
that checked no array and evaluated no static array is not valid (`is_valid` is false)
and carries a note that names `--time-dim`. Before, a DirectZarr cube had no state array, so the command
checked no array and reported the cube valid. Evidence: `plans/DONE.md`, 2026-10-26.

**Fixed with the evaluation count (2026-10-26)**: a static array that the marker check evaluates counts as a
checked array. A healthy static-only selection is valid and prints no note, and a report where nothing was
evaluated is still not valid.

### §9 Span planning (optional pre-declared spans)

**Goal:** Make spans a stable unit of work for orchestration and maintenance without making ChunkManager product-aware.

**Current state:** Spans are recorded post-hoc from write coverage (`span.time_index_ranges` + `meta.time_min/time_max`).

**Next step:** Optional SDK hook for "span intent":
- Plugins/templates may pre-declare spans (month windows or chunk-aligned index ranges).
- Engine records `status="started"` spans at begin and finalizes to `complete/failed/noop` with actual coverage at end.

**Builds on:** §4a (DONE.md) — Write strategies now produce explicit write intents; pre-declared spans become a natural extension where templates declare spans before executing strategies.

---

### §11 Multires as a post-step — DONE (2026-05-26)

See DONE.md §25 for details.

**Current state (post-§25):** The post-step CLI `firecube zarr multires <target> --storage-type <local|s3> --storage-driver <fsspec|obstore>` exists and wraps `ZarrMultiresBuilder`. Ingest-time multires has been removed: `AppendMultiresHandler` no longer exists (deleted in §25, commit `89b2737`). The `zarr_multi_res` config field is rejected with a `ValueError` pointing to the CLI subcommand.

**Direction:** Use `firecube zarr multires` as a post-step after ingestion completes. No ingest-time multires path remains.

**Builds on:** §4a (DONE.md) — Zarr is now a runtime subsystem with explicit finalize/commit boundaries. §25 completed the removal of the broken ingest-time path.

---

## Harden Implicit Logic and Heuristics

These items identify areas where the system used greedy logic to guess user intentions. The goal is to make these explicit or more robust. Status re-verified against the code on 2026-06-11.

### §12.2 CLI and Execution Engine

- **BASENAME heuristics — DONE:** `output_name` is no longer guessed from the target path basename. `ProductIdentity.from_uri` hard-fails without an explicit product name, and the `default_output_name` config key is rejected at parse time.
- **Magic output detection — DONE:** the CLI and engine read typed `PipelineResult.outputs` / `result.output_path` attributes; no dict key sniffing remains. The legacy `output_path=` constructor kwarg was removed entirely (DONE.md 2026-06-11).
- **ingest `dry_run` — DONE (2026-11-07):** The rework drops `--option dry_run`. The `--dry-run` flag of `firecube ingest` sets `ExecutionParams.dry_run`. A dry run writes nothing. It reports the blocks that the real run would hit. See `plans/DONE.md`, 2026-11-07.
- **Explicit safety — OPEN:** refusal to upload `HOME` or `/` is hardcoded in the engine's upload-source resolution; should be documented or configurable.
- **Free-form option overload — DONE (2026-06-11):** keys owned by dedicated `firecube ingest` flags (`write_mode`, `slot_start`, `slot_end`, `slot_size`, `slot_group`) are hard-rejected at `--option` parse time with remediation naming the owning flag (`_TYPED_FLAG_OWNED_KEYS` in `cli/_typed_options.py`); the silent post-resolution override is closed. All other typed flags were never config fields and were already rejected as unknown keys. Engine options without a dedicated flag (`force_reingest`, `no_progress`, ...) remain the sanctioned `--option` surface.

### §12.3 Configuration Derivation

- **Automatic env resolution — PARTIALLY FIXED:** `${VAR}` expansion is now scoped to `[storage]` values only (not all config strings), but remains unconditional within that scope — a literal `${FOO}` storage value is impossible when `FOO` is set. Remaining work: opt-in flag or escape syntax.
- **DuckDB option tier is disconnected — OPEN:**
  `src/firecube/core/config.py:get_plugin_defaults()` deliberately does not
  merge `[database.duckdb]`, while
  `src/firecube/ingestor/runtime/configure.py:TierConfigurator` allowlists
  `duckdb_max_temp_directory_size`, `duckdb_memory_limit`, and
  `duckdb_threads` only after they are already present in `ctx.options`.
  `src/firecube/cli/_typed_options.py:_enumerate_all_valid_keys()` does not
  include that tier, so `--show-options` omits the keys and typed `--option`
  rejects them. `DuckDbMixin` in
  `src/firecube/ingestor/extensions/duck.py` therefore has no coherent public
  route for receiving its resource settings. Define one typed owner for these
  fields, load `[database.duckdb]` only for plugins that declare the DuckDB
  capability, and expose the same keys through CLI discovery and coercion.
  Acceptance: config-file and `--option` values reach `DuckDbMixin` with typed
  values; `--show-options` lists the keys only for compatible plugins; plugins
  without the capability reject them; public configuration docs describe the
  same surface.
- **`default_product_name` leaks into plugin option validation — DONE (2026-11-07):**
  `src/firecube/cli/main.py` removes the key from the `options` mapping
  with `options.pop("default_product_name", None)`. Then `TierConfigurator.configure()` in
  `src/firecube/ingestor/runtime/configure.py` never sees it. Strict unknown-key
  rejection is unchanged. Commit f9d0d4e. The precedence stays CLI flag > config
  `default_product_name` > plugin `PRODUCT_NAME` > hard failure, and it applies
  only to the run that records the label. Open: `tests/unit/test_config_file_strict.py` checks only that the config
  accepts the key. No test runs `ingest` with a config-only `default_product_name`
  (a search of `tests/` found none). Add one.

### §12.4 Plugin Heuristics

- **Option aliases — DONE (2026-06-11):** `zarr_chunk` deleted (no shim, per STYLE.md); `zarr_chunk_shape` is the single chunking option and `zarr_chunk` now fails strict unknown-key rejection. Locked by `tests/unit/test_zarr_chunk_alias_removed.py`.
- **Regex guessing — FIXED in-repo:** no filename-regex horizon extraction or `F*` folder discovery remains in core or templates. Remaining occurrences live in an external plugin repository.
- **Hardcoded defaults — DONE (2026-06-11):** lat/lon soft limits gone; multires `(1.0, 0.5)` single-sourced as `DEFAULT_MULTIRES_RESOLUTIONS` (no silent fallback); `group="FWI"` fallback removed from `core/zarr/layers.py`; `"fire_risk.duckdb"` default removed from `extensions/duck.py`. Evidence: `tests/unit/test_domain_defaults_removed.py`.
- **Typed-vs-free-form drift — DONE (2026-06-11):** strict unknown-key rejection enforced on all declared typed configs; `x_*` experimental namespace implemented — keys matching `x_*` pass through without rejection. Evidence: `tests/unit/test_experimental_options.py`.
- **Discovery exclusions — DONE (2026-09-13):** Native `--input-filters` combines additive globs and `!` exclusions in one list on ingest, slots, and preallocate. Configuration uses `input_filters`; `include_patterns` is rejected with migration guidance. CLI introspection and the discovery guide show the native flag. Evidence: `tests/unit/test_input_filters.py` and `tests/integration/test_input_filters_cli.py`.
- **Other discovery controls — DEFERRED:** `include_suffixes`, `recursive`, and `sniff_hdf5` remain Python helper arguments. No additional CLI flags or engine options are selected for implementation. Custom discovery hooks retain responsibility for applying filters to their source items.

---

### §13 Harden PluginContext boundary

**Goal:** Make plugin hook context truly read-only and non-bypassable in normal usage.

**Current state (partially addressed):**
- `options` is a detached copy wrapped in `MappingProxyType`. Mutations to `RuntimeIngestContext.options` after `PluginContext` creation are invisible to plugins.
- `option()` reads from the frozen proxy. `ctx.options["k"]` and `ctx.option("k")` are consistent.
- `__getattr__` blocks direct access to `storage`, `_chunk_manager`, `_materializer`.
- 6 boundary tests in `tests/unit/test_plugin_context_boundary.py`.

**Remaining (structural):**
- `_ctx` escape hatch: `pctx._ctx` still gives full access to `RuntimeIngestContext` (see `PluginContext.__init__` in `src/firecube/ingestor/types/context.py`). Python cannot enforce true private attributes, but a frozen-snapshot design would eliminate the reference entirely.
- **Phase 3.2 partial closure**: The `_parallel_global_schema` escape hatch (the specific `ctx._ctx._parallel_global_schema` pattern used by `DirectZarrIngestor`) was removed in Phase 3.2 C4 (commit `6b6f3a1`). The broader `_ctx` reference-sharing issue remains open.
- Frozen snapshot blocked by initialization order: `PluginContext` is created in `BaseIngestor.run()` (`src/firecube/ingestor/runtime/base.py`) before `runtime_ctx.telemetry` is assigned a few lines later. Fixing this requires restructuring `run()` so telemetry is assigned before context construction.
- Per-worker snapshots: all workers share one `PluginContext` instance wrapping the same `RuntimeIngestContext`. Safe for reads (options detached), but `_ctx` reference-sharing means a convention-breaking plugin could mutate shared state.
- No tests assert `_ctx` is inaccessible (Python cannot enforce this without structural change).

---

### §31 Parquet template configuration parity

**Goal:** Eliminate accepted Parquet configuration keys that silently have no
effect on persisted output.

**Current state:** `ParquetTemplateConfig` in
`src/firecube/ingestor/templates/config.py` declares `parquet_partition_by` and
`parquet_row_group_size`. `GenericParquetIngestor.write_parquet()` in
`src/firecube/ingestor/templates/generic.py` calls `pyarrow.parquet.write_table`
without applying either value. Both keys therefore pass strict configuration
validation but do not change the output.

**Direction:**
1. Pass `parquet_row_group_size` to the default writer and validate invalid
   values before the first write.
2. Remove `parquet_partition_by` from the accepted config until the template has
   an explicit dataset-directory layout, deterministic part naming, write-domain
   ownership, and resume semantics for partitioned output. Do not emulate
   partitioning inside the current one-file-per-batch contract.
3. Keep `docs/reference/config.md` and
   `docs/guides/plugins/generic-parquet.md` aligned with the implemented surface.

**Acceptance criteria:**
- Every accepted `ParquetTemplateConfig` field changes persisted Parquet output;
  unsupported fields fail as unknown configuration.
- Row-group behavior is verified from real Parquet metadata for local output and
  through the selected storage driver for remote output.
- No plugin needs to override `write_parquet()` to use the advertised row-group
  setting.

---

### §32 Public output-writer contract for custom pipelines

**Goal:** Let an external `BaseIngestor` plugin write through Firecube's selected
storage driver using a stable, typed public contract.

**Current state:** `StorageContext` is exported by
`src/firecube/ingestor/api.py`, and `PluginContext.storage.output` exposes the
bound session at runtime. Its annotation in
`src/firecube/ingestor/types/context.py`, however, names the concrete
`StorageSession` from `src/firecube/core/storage/session.py` under
`TYPE_CHECKING`. That concrete class is not exported by
`src/firecube/ingestor/api.py` or `src/firecube/core/api.py`. A custom
`BaseIngestor._process_batch()` implementation can therefore use the object only
through an internal import, implicit duck typing, or `Any`; none defines a
supported plugin contract.

**Direction:** Define a narrow writer `Protocol` in the plugin contract layer,
type `StorageContext.output` against it, and export it from the appropriate
public `api.py` surface. Keep the concrete `StorageSession` internal. The
protocol must expose only operations required by custom output pipelines and
must preserve the one-driver rule; it must not provide a route around Firecube's
write coordination or control-plane ownership.

**Acceptance criteria:**
- An external `BaseIngestor` plugin can type-check and perform its output writes
  using imports from `firecube.ingestor.api` and `firecube.core.api` only.
- The public protocol has behavior-backed local and S3 driver coverage for its
  declared operations.
- Existing template implementations continue to use the same bound session and
  selected driver without deep imports becoming part of the plugin API.
- Public plugin documentation names only the protocol, not
  `firecube.core.storage.session.StorageSession`.

---

### §14 Expand concurrency and race-condition coverage — DONE (2026-06-11)

**Goal:** Catch production-only failures before deployment.

All four open points closed. Evidence:
- Concurrent ingestor instances (same product, `resume_existing`/`force_reingest` combinations): `tests/integration/test_concurrent_same_product.py`
- Workspace materialization races on the same remote URI: `tests/integration/test_workspace_materialization_race.py`
- Control-plane write ordering/consistency under concurrent batch completion: `tests/integration/test_wal_concurrent_ordering.py`
- OTel/thread context propagation under error and retry scenarios: `tests/integration/test_otel_context_concurrency.py`

---

## Zarr Runtime Follow-ups

These items address gaps and bugs surfaced after §4a landed. They are sequenced as refinements/fixes to work that has already shipped, not as new architectural directions. Items §25 and §26 are runtime-crashing bugs and should be prioritised.

### §21 Strategy Protocol unification — DONE (2026-05-27)

See DONE.md §21 for details.

Follow-up: Check external plugins for `ZarrWriteStrategy` import and migrate — out of scope for Phase 1.

---

### §22 GenericZarrIngestor full thinning — DONE (2026-05-27)

**Goal:** Move `GenericZarrIngestor._process_batch` toward a true thin facade.

**Original state (pre-§22):** `_process_batch` was 144 lines and owned five responsibilities inline: staged metadata seeding, lock construction, strategy construction, claim closure construction, and metrics assembly.

**Completed (2026-05-27):** §22 helper extraction is done in `src/firecube/ingestor/runtime/zarr/batch_runner.py` with 5 named helpers and `tests/unit/test_batch_runner.py` (13 tests). T5 wired those helpers into `GenericZarrIngestor._process_batch`, replacing all five inline blocks.

The core write step remains delegated to `AppendStrategy.write_groups()`.

**Result:** `_process_batch` is now a thin orchestrator around preparation, URI/option resolution, batch_runner helper wiring, `strategy.write_groups()`, and final result construction. ~66 lines (down from 143). See DONE.md §22 (helpers) and §22 (wiring complete).

**Builds on:** §4a (DONE.md).

---

### §23 RegionZarrWriter resize-on-write contradicts documented contract — DONE (2026-05-27)

See DONE.md §23 for details.

### §23-AUTO Auto-compute expected_time_count from WriteIntent.ts_index — DONE (2026-05-27)

See DONE.md §23-AUTO for details.

---

---

### §25 AppendMultiresHandler stale kwarg — DONE (2026-05-26)

See DONE.md §25 for details.

Follow-up: Check external plugins for `zarr_multi_res` usage and update if needed — out of scope for this PR.

---

### §27 Stale `build_dataset` documentation — DONE (2026-05-26)

See DONE.md §27 for details.

---

### Phase 2.1 Legacy zarr_group claim sweep removal — DONE (2026-05-28)

`_sweep_legacy_zarr_group_claims` removed in Phase 3 (T18). See DONE.md §7-sub.

---

### §30 `ensure_timestamp_slot` should treat `time_indexed=False` arrays as coords — DONE (2026-06-25)

**Goal:** Stop static (non-time-indexed) coordinate arrays from being mistaken for time axes during the time-slot bounds check, so declaring `time_indexed=False` is sufficient on its own.

**Current state:** `RegionZarrWriter.ensure_timestamp_slot` skips an array from the `ts_index < shape[0]` bounds check only if its name is in `coord_names` (constructor param, default `{"y","x","channel"}`) or it is scalar (`ndim == 0`). It does **not** consult the schema's `ZarrArraySpec.time_indexed=False` flag. The strategy builds `coord_names_by_group` from `spec.coord_names` only.

**Bug it caused:** A DirectZarr plugin declared static 2-D `lat`/`lon` and 1-D `ny`/`nx` projection coords with `time_indexed=False` but did not also list them in `coord_names`. `ensure_timestamp_slot` then read each static coord's dim-0 (the grid size, e.g. 1072/1332) as a time axis and raised "ts_index out of bounds" for any `ts_index` beyond it — i.e. any day far from the reference epoch (slot ~622080 for a 2023 day against a 2018 epoch). Latent for any multi-day ingest; was masked earlier by the axis-size error. The plugin worked around it by adding the names to `coord_names`.

**Direction:** Fold every `time_indexed=False` array into the writer's coord-skip set (the schema already knows which arrays have no time axis), as a union with the existing `spec.coord_names`. Then `time_indexed=False` alone is sufficient and a plugin never has to *also* name the array in `coord_names`.

**Acceptance criteria:**
- A DirectZarr group whose static coords are declared only via `time_indexed=False` (not in `coord_names`) ingests a high-`ts_index` timestamp without a spurious "ts_index out of bounds" error.
- `coord_names` remains honored for back-compat (union, not replacement).

**Surfaced by:** a plugin fix declaring `lat`/`lon`/`ny`/`nx` in `coord_names`.

See: DONE.md "DirectZarr plugin parity — core fixes" (2026-06-25).

---

## Parquet slice identity and replay

The fresh-target safety fix deliberately limits `GenericParquetIngestor` to fresh targets. Do not remove the target guard merely after adding run IDs to part names. Before supporting resume or force-reingest, define a stable, plugin-declared logical slice identity independent of batching and temporary paths; specify physical part ownership, replay deduplication, exact-slice replacement, and failure-safe promotion/recording through `ChunkManager` and the selected driver. Tests must verify rows and active spans across disjoint runs, repeated inputs, changed batch sizes, partial replacement, and failed promotion. The current target guard is covered by `tests/integration/test_parquet_target_safety.py`.

## Data-moving migration tier (deferred from CF-1.8 plan)

The metadata-only migration framework landed (`plans/DONE.md`, 2026-11-04). A migration that moves chunks stays open, for example `rename-dim`. It renames the coordinate folder (`{group}/timestamp` to `{group}/time`), rewrites `dimension_names` and rebuilds the consolidated metadata. The internal control-plane array names stay. A step of this tier needs its own executor and a data-safe journal, because the metadata executor never moves a chunk. IDEAS §44 (a stored dtype) belongs to this tier.

Acceptance criteria for the plan that builds this tier:

- Compatibility matrix tests cover at least the 8 rows defined in the `cf18-compliance` plan.
- An end-to-end test runs `legacy cube -> migrate -> append with new dim -> readback`.
- An integration test shows that a migration refuses to run while another claim is active.
- An integration test shows that `--dry-run` mutates nothing.

Out of scope for the first step of this tier: multi-resolution pyramid groups, a `--force` option that bypasses the safety checks, and automatic migration on append.

---

## CF advisor enhancements (deferred from CF-1.8 plan)

- `firecube advise compliance --profile cf-18 --all-groups`: walk all Zarr groups in a product instead of requiring `--group`.
- Tier 2 — CF Standard Name Table vocabulary validation (check `standard_name` values against the canonical table).
- Tier 3 — UDUNITS-based unit validation. Likely via optional `cf-checker` runtime dependency or a NetCDF temp-export bridge.

---

### Concurrent-metadata-read follow-ups (deferred from the 2026-06-22 `read_bytes` fix)

The 2026-06-22 `StorageFilesystem.read_bytes` change fixed the s3fs 412 crash on the
existing-cube dim-compat read. Two optional hardening items were deliberately NOT
bundled (they change a safety check's timing / touch a separate path):

- **Reduce redundant dim-compat reads.** `_verify_existing_cube_batch_groups` runs
  the dim-compat check once *per batch* (`engine._create_batches_with_parallel_filter`),
  so a pod re-reads the same group `zarr.json` many times. Cache the result per-pod,
  and/or gate the check in parallel slot-range mode where `_verify_schema_at_pod_startup`
  already guarantees the dims from the plugin-declared `time_dim_name`. Care: this
  changes when a public safety check (`verify_dim_compatibility`, DONE.md 2026-06-20)
  runs — preserve the genuine pre-existing-cube append guard.
- **Route `core/zarr/validation.py::_load_array_metadata` through `read_bytes`** for
  consistency (still uses `open().read()`). Lower priority — it's the `firecube zarr
  validate` maintenance path, not the concurrent ingest hot path.

---

### §28 Audit closeout follow-ups (minor)

- **Thin `plugin` marker** — registered in `pyproject.toml` and applied in one module only (`tests/integration/test_slot_index_fixture_plugins.py:44`). Decide: delete the registration or apply it to the other plugin-specific suites.
- **T4 residual** — `tests/unit/test_append_strategy.py` still patches the strategy's own internals; real-store coverage lives in `tests/integration/test_append_strategy_behavior.py`. Candidate for a behavior-based rewrite of the remaining wiring test.
- **A7 watch-item** — the archive-create path (`src/firecube/core/archive/tensogram/converter.py`, `_find_time_dim` call at line 200) does not thread a plugin-declared `time_dim_name`; only the ingest path does.
- **C3 watch-item** — the hierarchy flatten grew `BaseIngestor` to ~815 lines (flatten-by-hoisting); the depth test pins templates only, not plugin-subclassing-plugin chains. Watch for god-base growth; consider extracting batch-lifecycle hooks into a composed collaborator if it keeps growing.

---

### §46 DirectZarr template-level codec drift is not checked on resume (2026-10-14)

**Status**: OPEN

`verify_array_spec` in `src/firecube/core/zarr/region_writer.py` compares stored codecs only with the codecs a `ZarrArraySpec` declares; a spec that declares none is never compared. Codecs that come from the template's `zarr_codecs` therefore escape the check. Run on 2026-10-14: `_setup_global_zarr_schema` over one store with `zarr_codecs` zstd level 1, then again with level 7 and no per-array declaration, raised nothing and the stored array kept level 1. Decide whether a changed template-level codec on resume is drift (refuse with `SchemaDriftError`) or is allowed and documented; either way keep the intended compatibility of a plugin that declares no codec at all, which must still append to an existing store (run: a spec with no codec was accepted against a stored zstd level 1). The schema hash is an audit fingerprint and does not enforce this; drift errors come from `verify_array_spec` for declared codecs.

### §47 GenericZarr discards the filters and the serializer of `zarr_codecs` (2026-10-14)

**Status**: OPEN

`_build_zarr_encoding` in `src/firecube/ingestor/runtime/zarr/write.py` keeps only the compressors of the validated `zarr_codecs` pipeline and passes `compressors` alone to xarray. Run on 2026-10-14: a `ZarrTemplateConfig` that validated `bytes(endian=big)` then `zstd(level=3)` was written as `bytes(endian=little)` then `zstd(level=3)`. Forward the full validated pipeline (filters, serializer, compressors) in `GenericZarrIngestor`. GenericZarr only; DirectZarr forwards all three.

### §48 Document resume-time codec drift and the migration choice (2026-10-14)

**Status**: OPEN

Neither `docs/guides/plugins/configure-zarr-compression.md` nor `docs/reference/config.md` (nor the `ZarrTemplateConfig` docstring that generates its entry) says what a resume does when the codecs change. Document, for a reader who already has a cube: a resume that declares different codecs for an array raises `SchemaDriftError` naming the field; how to keep an existing cube's codecs on append (declare the same codecs, or none); and how to re-ingest from scratch under other codecs, since no in-place codec migration exists (the error says so). Describe the template-level case as §46 settles it.

---

### §44 `delete-span` cannot mark deleted integer variables that have no fill value (2026-10-05)

**Status**: OPEN

`delete-span` fills a deleted span with the array's Zarr `fill_value`. An integer data variable with no CF `units` ... `since` and no `_FillValue` (for example a `record_status (time)` `int64` array) is therefore filled with `0`, which cannot be told from data. Options: encode a `_FillValue` when such a variable is written, or make `delete-span` warn when it zero-fills an integer array with no declared fill. Only CF time arrays get a NaT sentinel today.

### §45 `delete-span` region-fill dry run skips the pre-flight (2026-10-05)

**Status**: OPEN

For region-filled spans, `--dry-run` in `DeletionEngine._delete_span_by_region_fill` returns before `delete_span_via_region_nan_fill` runs. It can report success for a span that execution refuses (missing array, out-of-range, unknown dimensions, unfit state array) and omits the skipped-static-array warning that execution emits. Run the pre-flight in dry-run mode and return its warnings.

---

### Ingest performance

- Report real per-run byte and file counts for direct-S3 completion via filesystem instrumentation instead of returning zeros. Follow-up to the direct-S3 completion fix in 0.1.7; requires wiring per-run counters into the completion path.
