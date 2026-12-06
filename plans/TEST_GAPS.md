# Test Gaps

High-risk behavior that needs better tests. This is a backlog for new tests; it
is not permission to re-add broad snapshots, source-grep tests, or
assertion-light mock tests. An entry leaves this file when a test covers it.

## P0 - Add Before Trusting The Suite

1. Ingestor result typing must be enforced through `BaseIngestor.run()`.
   No test makes a plugin return a bad result shape, plain dict metrics or an
   invalid output container. `tests/architecture/test_typed_pipeline_result.py`
   scans the source for magic-key access, and
   `tests/unit/test_result_constructor_contract.py` covers the constructors.
   Add tests in `tests/unit/` that run a plugin through `BaseIngestor.run()` and
   assert that the runtime boundary fails clearly before downstream code
   consumes the result.

2. The contract matrix does not run a refused URI for each declared role.
   One rule admits every CLI URI option, and behavior tests pin it for the
   archive, catalog, parquet, `zarr index` and `chunks runs` commands.
   `uri_roles` in `tests/cli/_command_contracts.py` declares the URI options
   of each command. No matrix test runs a refused value for each declared
   role. `_local_product_args` in `tests/cli/test_per_command_contracts.py`
   builds arguments for the inspect and artifact-output tiers only.
   Add a matrix test there that builds the arguments of each command and
   asserts the refusal of each declared role.

## P1 - Next Coverage Targets

1. The contract manifest and the smart default disagree.
   `ContractEntry.smart_default_eligible` in `tests/cli/_command_contracts.py`
   is `False` for `ingest` and for every `_row` entry, and no test reads the
   field. Current behavior infers the storage type from `file://` and `s3://`
   targets (`apply_smart_default`, covered by `tests/cli/test_uri_scheme_policy.py`).
   Add tests in `tests/cli/test_per_command_contracts.py` that run `ingest`,
   `zarr slots`, `zarr preallocate` and `zarr multires` with `--storage-type`
   and `--storage-driver` omitted, then make the manifest state the accepted
   contract.

2. `zarr validate` is not tested through the CLI for its limits.
   `tests/unit/test_zarr_validation.py` covers `max_chunks` and
   `on_timeout="fail"` on the function. No test covers `--timeout`, and none
   runs `--max-chunks`, `--timeout` or `--on-timeout fail` through the CLI.
   Add tests in `tests/cli/test_zarr_validate_contract.py` that assert the
   parsed JSON and the exit code, not only that Click accepted the flags.

3. The fake STAC API filters only by collection, id and page token.
   `tests/helpers/fake_stac.py` honours `collections`, `ids` and the page token.
   It ignores `datetime`, `bbox` and `intersects`.
   `STAC_SEARCH_KEYS` admits these three and `ids`, and `discover()` refuses every other key.
   The tests for the three ignored keys prove that Firecube forwards them.
   They do not prove that a search narrows the result. Teach the fake to filter
   each of the three, then assert the discovered items, not the request body.
   The tests that pin the refusal of any other key stay as they are.

4. No test shows that an anonymous source object is fetched.
   `tests/integration/test_ingest_anonymous_moto.py` runs both drivers against
   a moto bucket, with and without `--storage-anonymous`, and asserts that the
   listing reaches the pipeline. Its docstring says the run exits non-zero
   because of the plugin stub, so nothing asserts that a listed object is
   materialized. Add the assertion that a listed object is fetched for each
   driver.

5. The S3 lane skips the resume of an interrupted `zarr upgrade` and the v2
   export of `zarr rechunk`.
   `test_interrupted_upgrade_resumes_to_the_tree_of_a_clean_upgrade` in
   `tests/integration/test_zarr_metadata_command.py` runs on a local store with
   both drivers. The S3 lane holds
   `test_upgrade_through_a_configured_s3_endpoint_leaves_the_tree_of_a_local_upgrade`,
   which runs one uninterrupted upgrade. No S3 test in
   `tests/integration/test_zarr_rechunk_command.py` passes `--zarr-format 2`.
   Both paths hold the object-store specific steps (deletes, create-if-absent).
   Add an S3-marked test that interrupts `zarr upgrade` at a put and at a
   delete, resumes it and compares the tree with an uninterrupted upgrade, and a
   second S3-marked test that runs `zarr rechunk --zarr-format 2` and compares
   the result with the local one.

## P2 - Lower-Risk Gaps

1. DirectZarr retained-payload regression. No test or benchmark bounds how many
   `WriteIntent.data` payloads remain live during `_process_batch()` and
   `write_groups()`. `tests/integration/test_callable_payload_integration.py`
   states that no test in the repository measures retained peak memory. Before
   any change to intent-lifetime semantics (lazy payload thunks, streaming
   variants, sub-slot batching), add an instrumented `slow`-marked regression
   that proves the maximum simultaneously live payload count is bounded by the
   intended contract, using a synthetic plugin that emits multiple large
   data-bearing intents. Absolute RSS or memray evidence belongs in a
   performance lane, not the default behavioral gate.

2. Plugin CLI JSON behavior on error paths. `tests/integration/test_plugin_lifecycle.py`
   covers `plugins list`, `plugins describe` and `plugins explain` with
   `--format json` on success. No test covers the JSON output of an error, such
   as an unknown plugin or an unknown option key.

## Rule For Filling These Gaps

Each new test must name the behavior and risk it protects, use real Firecube
objects where practical, and assert Firecube-visible effects. If the only
assertion is "no traceback", "exit code is not 2", or a source string exists,
the test belongs in this gap file as a missing behavior, not in the suite.
