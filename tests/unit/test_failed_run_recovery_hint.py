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

"""Tests that ResumeGuard decision messages reflect actual template semantics.

Verifies that the reason strings logged via _log_decision accurately describe
what the user's configured flags will do (overwrite vs skip), not just which
flag was set.
"""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core.controlplane.types import UnfinishedRuns
from firecube.ingestor.runtime.resume_guard import ResumeGuard
from firecube.ingestor.runtime.resume_types import ResumeDecision, ResumeVerdict
from tests.helpers.cli_hints import run_hint
from tests.helpers.runs import damage_run, unmark_store, write_intact_run


def _make_ctx(*, force_reingest: bool = False, **options):
    ctx = MagicMock()
    ctx.force_reingest = force_reingest
    ctx.option.side_effect = lambda name, default=None: options.get(name, default)
    return ctx


def _make_span(*, meta=None):
    span = MagicMock()
    span.meta = meta or {"plugin": "test_product"}
    span.record = {"span": {}}
    return span


def _make_guard(chunk_manager: MagicMock | None = None) -> ResumeGuard:
    return ResumeGuard(
        plugin_name="test_product",
        chunk_manager=chunk_manager or MagicMock(),
        log=MagicMock(),
        slice_meta_keys=(),
    )


@pytest.mark.unit
def test_append_force_reingest_message_says_overwrite():
    """With force_reingest=True on an append run, the decision reason must say 'overwrite'."""
    chunk_manager = MagicMock()
    chunk_manager.unfinished_runs.return_value = UnfinishedRuns(runs=(), unreadable=())
    chunk_manager.list_spans.return_value = [_make_span()]
    guard = _make_guard(chunk_manager)

    captured: list[ResumeDecision] = []

    original = ResumeGuard._log_decision

    def capturing(self: ResumeGuard, decision: ResumeDecision) -> None:
        captured.append(decision)
        original(self, decision)

    with patch.object(ResumeGuard, "_log_decision", capturing):
        guard.enforce(ctx=_make_ctx(force_reingest=True), product="P")

    assert captured, "Expected at least one ResumeDecision to be logged"
    proceed_decisions = [d for d in captured if d.verdict == ResumeVerdict.PROCEED_RESUME]
    assert proceed_decisions, "Expected a PROCEED_RESUME decision"
    reason = proceed_decisions[-1].reason
    assert "overwrite" in reason, (
        f"Expected 'overwrite' in reason for force_reingest=True, got: {reason!r}"
    )
    assert "append" in reason, (
        f"Expected 'append' in reason for force_reingest=True, got: {reason!r}"
    )


@pytest.mark.unit
def test_append_resume_existing_message_says_skip():
    """With resume_existing=True on an append run, the decision reason must say 'skip'."""
    chunk_manager = MagicMock()
    chunk_manager.unfinished_runs.return_value = UnfinishedRuns(runs=(), unreadable=())
    chunk_manager.list_spans.return_value = [_make_span()]
    guard = _make_guard(chunk_manager)

    captured: list[ResumeDecision] = []

    original = ResumeGuard._log_decision

    def capturing(self: ResumeGuard, decision: ResumeDecision) -> None:
        captured.append(decision)
        original(self, decision)

    with patch.object(ResumeGuard, "_log_decision", capturing):
        guard.enforce(ctx=_make_ctx(resume_existing=True), product="P")

    assert captured, "Expected at least one ResumeDecision to be logged"
    proceed_decisions = [d for d in captured if d.verdict == ResumeVerdict.PROCEED_RESUME]
    assert proceed_decisions, "Expected a PROCEED_RESUME decision"
    reason = proceed_decisions[-1].reason
    assert "skip" in reason, f"Expected 'skip' in reason for resume_existing=True, got: {reason!r}"
    assert "append" in reason, (
        f"Expected 'append' in reason for resume_existing=True, got: {reason!r}"
    )


@pytest.mark.integration
@pytest.mark.parametrize(
    ("command", "damage"),
    [
        pytest.param("ingest", None, id="symptom_p23_n2-ingest-started-run"),
        pytest.param(
            "ingest", "run_json_missing_with_segments", id="symptom_p23_n2-ingest-damaged-run"
        ),
        pytest.param("metadata_set", None, id="symptom_p23_n2-metadata-set-started-run"),
        pytest.param("release_create", None, id="symptom_p23_n2-release-create-started-run"),
    ],
)
def test_refusal_names_an_abandon_command_that_carries_the_confirmation_flag(
    tmp_path: Path, command: str, damage: str | None
) -> None:
    """A run with event segments needs `--yes-i-really-mean-it` to be abandoned without a terminal.

    The printed command is run as printed: without the flag it exits 2 and the recovery
    the refusal names is a dead end.
    """
    plugin, label = "direct_zarr_capable_test_plugin", "direct_zarr_capable_test_product"
    store = tmp_path / "t.zarr"
    ingest = [
        "ingest", plugin, "--input-data", tmp_path.as_uri(), "--write-mode", "direct",
        "--target", store.as_uri(), "--storage-type", "local", "--storage-driver", "fsspec",
        "--option", "no_progress=true",
    ]  # fmt: skip
    first = CliRunner().invoke(cli, ingest)
    assert first.exit_code == 0, first.output
    run_dir = write_intact_run(store, label=label, run_id="stuck-run", status="started")
    if damage is not None:
        damage_run(run_dir, damage)
        unmark_store(store)  # the full scan finds the damaged run; the markers cannot
    refusing = {
        "ingest": [*ingest, "--option", "resume_existing=true"],
        "metadata_set": [
            *("zarr", "metadata", "set", "title=x", "--target", store.as_uri()),
            "--yes-i-really-mean-it",
        ],
        "release_create": [
            *("release", "create", "1.0", "--output", (tmp_path / "r.zip").as_uri()),
            *("--target", store.as_uri(), "--yes-i-really-mean-it"),
        ],
    }[command]

    refused = CliRunner().invoke(cli, refusing)

    assert refused.exit_code == 1, refused.output
    (printed,) = [ln for ln in refused.output.splitlines() if "firecube chunks runs abandon" in ln]
    assert "stuck-run" in printed
    assert "--yes-i-really-mean-it" in printed, f"the printed abandon omits the flag: {printed!r}"
    run_hint(refused.output, "firecube chunks runs abandon")  # exits 0, not 2
