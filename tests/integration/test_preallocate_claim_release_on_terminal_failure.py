# Copyright 2025-2026 EUMETSAT
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Success-path ``record_run_terminal`` failure must not leak the coord claim.

When ``firecube zarr preallocate`` finishes successfully but the
terminal ``chunk_manager.record_run_terminal`` call raises (e.g. transient
WAL write error), the previous implementation re-raised at the failure site
inside the outer ``finally``. That skipped the claim-release block that ran
immediately after, leaving a stale ``coord_materialization`` claim on the
control-plane. The stale claim blocks every future preallocate for the
product until an operator runs ``firecube chunks claims clear`` by hand.

The fix wraps the terminal-record block in an inner ``try/finally`` that
releases the claim first, defers the terminal-record exception via a local
``_terminal_exc``, and re-raises it after release. If the release itself
also fails, the terminal-record exception (root cause) still propagates
and the release failure is logged separately.

Two scenarios cover the invariant:

* ``test_preallocate_terminal_failure_releases_claim`` — terminal record
  fails, release succeeds: claim file is GONE and the terminal exception
  propagates. This is the claim-leak regression test.
* ``test_preallocate_both_failures_propagate_terminal_error`` — terminal
  record fails AND release also fails: the terminal exception (root cause)
  wins over the release exception, and the release error is logged.

The stub-plugin machinery mirrors ``test_preallocate_release_failure.py``
under a distinct plugin name so all preallocate-failure suites can coexist
in one session.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any, ClassVar

import pytest
from click.testing import CliRunner

from firecube.cli._errors import render
from firecube.cli.main import cli
from firecube.core.controlplane.claims import ClaimHandle
from firecube.core.controlplane.manager import ChunkManager
from firecube.core.controlplane.types import RunAlreadyTerminalError
from firecube.core.filesystem.conditional import GUARD_FILE_NAME
from firecube.ingestor.registry import loader as _loader
from firecube.plugin_sdk import (
    DirectZarrIngestor,
    IndexSpec,
    ItemInfo,
    PipelineBatch,
    PluginContext,
    RegularTimeAxis,
    WriteIntent,
    ZarrArraySpec,
    ZarrGroupSpec,
)
from tests.helpers.cli_hints import run_hint
from tests.helpers.storage import make_test_binding

pytestmark = pytest.mark.integration


_STUB_PLUGIN_NAME = "preallocate_terminal_failure_test_plugin"
_EPOCH_ISO = "2024-01-01T00:00:00Z"
_CADENCE_S = 600
_SLOT_COUNT = 4
_COORD_NAME = "time"
_GROUP = "data"
_VALUES_ARRAY = "values"
_VALUES_X_DIM = 2
_DEFAULT_OFFSET_S = 2


class PreallocateTerminalFailureIngestor(DirectZarrIngestor):
    """Bounded-axis stub used to reach the success path before terminal record.

    Declares one ``RegularTimeAxis(mode="floor", slot_count=4)`` on a single
    group with an ``int`` item per slot. The plugin never returns write
    intents — preallocate only materializes the coord chunk plan; the actual
    ingest write path is out of scope here.
    """

    PRODUCT_NAME: ClassVar[str] = _STUB_PLUGIN_NAME
    time_dim_name: ClassVar[str] = _COORD_NAME

    def index_spec(self, ctx: PluginContext) -> IndexSpec:
        return IndexSpec(
            name=f"{_STUB_PLUGIN_NAME}_v1",
            groups={
                _GROUP: RegularTimeAxis(
                    coordinate=_COORD_NAME,
                    epoch=_EPOCH_ISO,
                    cadence_s=_CADENCE_S,
                    mode="floor",
                    slot_count=_SLOT_COUNT,
                ),
            },
        )

    def inspect_item(self, item: Any, ctx: PluginContext) -> ItemInfo | None:
        if not isinstance(item, int):
            return None
        slot = int(item)
        seconds_since_epoch = slot * _CADENCE_S + _DEFAULT_OFFSET_S
        coord = dt.datetime(2024, 1, 1, tzinfo=dt.UTC) + dt.timedelta(seconds=seconds_since_epoch)
        return ItemInfo(coordinate=coord)

    def discover_source_files(self, ctx: PluginContext) -> list[Any]:
        return list(range(_SLOT_COUNT))

    def zarr_schema(self, ctx: PluginContext) -> list[ZarrGroupSpec]:
        return [
            ZarrGroupSpec(
                group=_GROUP,
                arrays=[
                    ZarrArraySpec(
                        name=_VALUES_ARRAY,
                        shape=(_SLOT_COUNT, _VALUES_X_DIM),
                        dtype="float32",
                        chunks=(1, _VALUES_X_DIM),
                        fill_value=0.0,
                        expected_time_count=_SLOT_COUNT,
                        time_indexed=True,
                        dimension_names=(_COORD_NAME, "x"),
                    ),
                ],
            )
        ]

    def build_write_intents(self, batch: PipelineBatch, ctx: PluginContext) -> list[WriteIntent]:
        return []


@pytest.fixture(autouse=True)
def _register_stub_plugin() -> Iterator[None]:
    original_loaded = _loader._LOADED
    original_registry = dict(_loader.AVAILABLE_INGESTORS)

    _loader._LOADED = True
    _loader.AVAILABLE_INGESTORS.clear()
    PreallocateTerminalFailureIngestor.name = _STUB_PLUGIN_NAME  # pyright: ignore[reportAttributeAccessIssue]
    _loader.AVAILABLE_INGESTORS[_STUB_PLUGIN_NAME] = PreallocateTerminalFailureIngestor
    try:
        yield
    finally:
        _loader._LOADED = original_loaded
        _loader.AVAILABLE_INGESTORS.clear()
        _loader.AVAILABLE_INGESTORS.update(original_registry)


def _preallocate_args(target: Path, source: Path) -> list[str]:
    return [
        "zarr",
        "preallocate",
        _STUB_PLUGIN_NAME,
        "--target",
        f"file://{target}",
        "--product-name",
        _STUB_PLUGIN_NAME,
        "--storage-type",
        "local",
        "--storage-driver",
        "fsspec",
        "--write-mode",
        "direct",
        "--input-data",
        source.as_uri(),
        "--option",
        "no_progress=true",
    ]


def _make_source_dir(tmp_path: Path) -> Path:
    source_dir = tmp_path / "src"
    source_dir.mkdir()
    return source_dir


def _install_error_logger_capture() -> tuple[
    logging.Logger, list[logging.LogRecord], logging.Handler
]:
    firecube_cli_logger = logging.getLogger("firecube.cli.zarr")
    log_records: list[logging.LogRecord] = []

    class _MemoryHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            log_records.append(record)

    memory_handler = _MemoryHandler(level=logging.ERROR)
    firecube_cli_logger.addHandler(memory_handler)
    return firecube_cli_logger, log_records, memory_handler


def _coord_materialization_claims_on_disk(target: Path) -> list[str]:
    """Return the domains of claim files left under ``<target>/.firecube/claims``.

    Reads the claim JSON payloads directly (not ``ChunkManager.held_claims``)
    and keeps those whose ``domain`` field names the ``coord_materialization``
    category (``<product>:coord_materialization:<name>``). Filenames are
    hashed, so the payload is the only reliable identifier. The directory must
    exist: preallocate creates it when it acquires its claims, so a missing
    directory means this helper is looking in the wrong place.
    """
    claims_dir = target / ".firecube" / "claims"
    assert claims_dir.is_dir(), f"claims directory not found at {claims_dir}"
    domains: list[str] = []
    for claim_file in claims_dir.iterdir():
        if claim_file.name == GUARD_FILE_NAME:
            continue
        domain = json.loads(claim_file.read_text(encoding="utf-8")).get("domain", "")
        if ":coord_materialization:" in domain:
            domains.append(domain)
    return domains


def test_preallocate_terminal_failure_releases_claim(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Terminal-record failure on success path must release the claim.

    Injects ``OSError`` from ``ChunkManager.record_run_terminal`` so the
    preallocate cleanup block sees a success-path terminal-record failure.
    The command must:

    * exit non-zero (the terminal-record exception propagates),
    * expose the injected ``OSError`` as ``result.exception``,
    * emit the ``logger.error`` line about the non-terminal run,
    * leave NO ``coord_materialization`` claim file on disk (the release
      block ran despite the terminal-record failure).

    A regression would leave a claim file present, blocking future
    preallocates until an operator runs ``firecube chunks claims clear``.
    """
    target = tmp_path / "terminal-fails.zarr"
    source = _make_source_dir(tmp_path)
    runner = CliRunner()

    terminal_call_count = {"n": 0}

    def _failing_terminal(self: ChunkManager, **kwargs: Any) -> None:
        terminal_call_count["n"] += 1
        raise OSError("simulated terminal-record failure")

    monkeypatch.setattr(ChunkManager, "record_run_terminal", _failing_terminal)

    _, log_records, handler = _install_error_logger_capture()
    try:
        result = runner.invoke(cli, _preallocate_args(target, source))
    finally:
        logging.getLogger("firecube.cli.zarr").removeHandler(handler)

    assert terminal_call_count["n"] >= 1, (
        "test harness sanity: the monkey-patched record_run_terminal must "
        f"be exercised by the success-path cleanup; observed "
        f"{terminal_call_count['n']!r} calls, output={result.output!r}"
    )
    assert result.exit_code == 70, (
        "the injected OSError is unclassified and ends the command with the internal code; "
        f"got exit_code={result.exit_code!r}, output={result.output!r}"
    )
    assert "Error: OSError: simulated terminal-record failure" in result.stderr, (
        "the propagated exception must be the injected OSError, not an "
        f"unrelated failure; stderr={result.stderr!r}"
    )
    error_messages = [record.getMessage() for record in log_records]
    assert any(
        "failed to record terminal state for preallocate run" in msg for msg in error_messages
    ), (
        "existing logger.error line for terminal-record failure must fire; "
        f"captured error messages: {error_messages!r}"
    )
    leaked_claims = _coord_materialization_claims_on_disk(target)
    assert leaked_claims == [], (
        "Claim-leak regression: coord_materialization claim file must be released "
        "before the terminal-record exception propagates; found stale "
        f"claim domain(s): {leaked_claims!r}\n"
        f"output={result.output!r}"
    )


def test_preallocate_both_failures_propagate_terminal_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Terminal-record + release both fail: terminal exception wins.

    Injects failures into BOTH ``ChunkManager.record_run_terminal`` and
    ``ClaimHandle.release`` (only for the coord_materialization domain, so
    the short-lived resolved_index claim still releases cleanly). The
    terminal-record failure is the root cause and must be the exception
    that reaches the CLI runner. The release failure must be logged
    separately without shadowing the terminal-record exception.
    """
    target = tmp_path / "both-fail.zarr"
    source = _make_source_dir(tmp_path)
    runner = CliRunner()

    real_release = ClaimHandle.release
    release_failure_count = {"n": 0}
    terminal_failure_count = {"n": 0}

    def _failing_release(self: ClaimHandle) -> None:
        real_release(self)
        if ":coord_materialization:" in self.info.domain:
            release_failure_count["n"] += 1
            raise OSError("simulated release failure")

    def _failing_terminal(self: ChunkManager, **kwargs: Any) -> None:
        terminal_failure_count["n"] += 1
        raise RuntimeError("simulated terminal-record failure")

    monkeypatch.setattr(ChunkManager, "record_run_terminal", _failing_terminal)
    monkeypatch.setattr(ClaimHandle, "release", _failing_release)

    _, log_records, handler = _install_error_logger_capture()
    try:
        result = runner.invoke(cli, _preallocate_args(target, source))
    finally:
        logging.getLogger("firecube.cli.zarr").removeHandler(handler)

    assert terminal_failure_count["n"] >= 1, (
        f"test harness sanity: monkey-patched record_run_terminal must be "
        f"exercised; observed {terminal_failure_count['n']!r} calls, "
        f"output={result.output!r}"
    )
    assert release_failure_count["n"] >= 1, (
        f"test harness sanity: monkey-patched ClaimHandle.release must be "
        f"exercised for coord_materialization; observed "
        f"{release_failure_count['n']!r} calls, output={result.output!r}"
    )
    assert result.exit_code == 70, (
        f"the unclassified failure ends the command with the internal code; "
        f"got exit_code={result.exit_code!r}, output={result.output!r}"
    )
    assert "Error: RuntimeError: simulated terminal-record failure" in result.stderr, (
        "the terminal-record RuntimeError (root cause) must win over the "
        f"release OSError; stderr={result.stderr!r}"
    )
    assert "Error: OSError" not in result.stderr
    error_messages = [record.getMessage() for record in log_records]
    assert any(
        "failed to record terminal state for preallocate run" in msg for msg in error_messages
    ), f"terminal-record failure must be logged; captured error messages: {error_messages!r}"
    assert any(
        "failed to release materialization claim for run" in msg for msg in error_messages
    ), (
        "release failure must be logged separately even though it is not "
        "the propagated exception; "
        f"captured error messages: {error_messages!r}"
    )


def test_preallocate_failure_logs_runnable_recovery_commands(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_release, held = ClaimHandle.release, []

    def _failing_release(self: ClaimHandle) -> None:
        if ":coord_materialization:" not in self.info.domain:
            return real_release(self)
        held.append(self)
        raise OSError("simulated release failure")

    def _failing_terminal(self: ChunkManager, **kwargs: Any) -> None:
        raise RuntimeError("simulated terminal-record failure")

    monkeypatch.setattr(ChunkManager, "record_run_terminal", _failing_terminal)
    monkeypatch.setattr(ClaimHandle, "release", _failing_release)
    _, log_records, handler = _install_error_logger_capture()
    target = tmp_path / "t.zarr"
    try:
        CliRunner().invoke(cli, _preallocate_args(target, _make_source_dir(tmp_path)))
    finally:
        logging.getLogger("firecube.cli.zarr").removeHandler(handler)

    logs = {r.getMessage().split(" ")[2]: r.msg for r in log_records}  # the logged `Message`
    assert "ChunkManager.clear_claim" in logs["release"]
    assert "ChunkManager.abandon_run" in logs["record"]
    assert "firecube chunks" not in logs["release"] + logs["record"]
    run_id = logs["record"].split("preallocate run ")[1].split(": ")[0]

    def run_statuses() -> list[str]:
        metas = [json.loads(p.read_text()) for p in target.glob(".firecube/runs/*/run.json")]
        return [meta["status"] for meta in metas if meta["run_id"] == run_id]

    try:
        assert _coord_materialization_claims_on_disk(target) != []
        assert run_statuses() == ["started"]
        run_hint(render(logs["release"]), "firecube chunks claims clear", "--yes-i-really-mean-it")
        assert _coord_materialization_claims_on_disk(target) == []
        run_hint(render(logs["record"]), "firecube chunks runs abandon", "--yes-i-really-mean-it")
        assert run_statuses() == ["abandoned"]
    finally:
        for handle in held:
            real_release(handle)


def test_preallocate_abandoned_by_a_second_manager_fails_releases_the_claim_and_stays_abandoned(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run abandoned before its terminal record ends the command with exit 1.

    A second manager abandons the run just before preallocate records it complete. The
    terminal record must raise ``RunAlreadyTerminalError`` and that refusal is the error
    the command reports; the command exits 1 and the run stays abandoned. No
    ``coord_materialization`` claim is left, which the abandon itself already ensures.
    """
    target = tmp_path / "abandoned.zarr"
    real_terminal = ChunkManager.record_run_terminal
    run_ids: list[str] = []
    statuses_seen: list[str] = []
    refusals: list[RunAlreadyTerminalError] = []

    def _abandon_then_record(self: ChunkManager, **kwargs: Any) -> None:
        workspace = tmp_path / "second-workspace"
        workspace.mkdir(exist_ok=True)
        binding = make_test_binding(tmp_path, product=target.name, label=_STUB_PLUGIN_NAME)
        second = ChunkManager(binding=binding, workspace=workspace)
        try:
            second.abandon_run(
                product=kwargs["product"], run_id=kwargs["run_id"], reason="operator"
            )
        finally:
            second.close()
        run_ids.append(kwargs["run_id"])
        statuses_seen.append(kwargs["status"])
        try:
            real_terminal(self, **kwargs)
        except RunAlreadyTerminalError as exc:
            refusals.append(exc)
            raise

    monkeypatch.setattr(ChunkManager, "record_run_terminal", _abandon_then_record)

    result = CliRunner().invoke(cli, _preallocate_args(target, _make_source_dir(tmp_path)))

    assert len(run_ids) == 1, f"the success-path terminal record must run once: {result.output!r}"
    assert statuses_seen == ["complete"], "the command records the success boundary"
    assert len(refusals) == 1, f"the terminal record must raise the refusal: {result.output!r}"
    assert result.exit_code == 1, result.output
    assert result.exception is refusals[0] or str(refusals[0]) in result.output, (
        f"the command must report the terminal refusal; output={result.output!r}"
    )
    statuses = {
        meta["run_id"]: meta["status"]
        for meta in (json.loads(p.read_text()) for p in target.glob(".firecube/runs/*/run.json"))
    }
    assert statuses[run_ids[0]] == "abandoned", statuses
    assert _coord_materialization_claims_on_disk(target) == []
