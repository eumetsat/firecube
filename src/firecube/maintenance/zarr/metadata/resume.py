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

"""Decide from journaled runs whether a revision is applied, resumes an interrupted run,
or starts a new one.
"""

from __future__ import annotations

from collections.abc import Callable, Container, Mapping, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from firecube.core.errors import Message, Operation, Placeholder
from firecube.maintenance.zarr.metadata.apply import (
    _AFTER,
    _BEFORE,
    _THIRD,
    _state,
    _third_state_error,
)
from firecube.maintenance.zarr.metadata.errors import (
    MetadataStateError,
    MigrationRefusedError,
    StepIdentityError,
)
from firecube.maintenance.zarr.metadata.journal import _JOURNALED, _Journal, _JournalEntry
from firecube.maintenance.zarr.metadata.types import ZarrMetadataRevisionResult

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.maintenance.zarr.upgrade import UpgradeMap


def _already_applied(
    applied: tuple[Any, _Journal],
    *,
    step_id: str,
    identity: tuple[str, str],
    report: Callable[[str], None],
) -> ZarrMetadataRevisionResult:
    run, journal = applied
    report(f"step {step_id} already applied by run {run.run_id}")
    return ZarrMetadataRevisionResult(
        outcome="already-applied",
        run_id=run.run_id,
        step_id=step_id,
        distribution=identity[0],
        version=identity[1],
        before_snapshot=journal.before_snapshot,
        documents=(),
        verdicts=(),
    )


def _classify_journal(live: Mapping[str, str], journal: _Journal) -> dict[str, list[str]]:
    states: dict[str, list[str]] = {_BEFORE: [], _AFTER: [], _THIRD: []}
    for entry in journal.entries:
        states[_state(live, entry.path, entry.before, entry.after)].append(entry.path)
    return states


def _carried(journal: _Journal, upgrades: Sequence[UpgradeMap]) -> _Journal:
    """Carry each journaled after state through the completed upgrades, oldest first.

    An entry an upgrade deleted at its after state becomes its node's `zarr.json` at the
    digest the upgrade wrote, with no before state left. Any other entry stays as journaled.
    """
    entries: dict[str, _JournalEntry] = {}
    for entry in journal.entries:
        path, after = entry.path, entry.after
        for upgrade in upgrades:
            target = upgrade.carry(path, after)
            if target is not None:
                path, after = target
        if path == entry.path:
            entries.setdefault(path, entry)
        else:
            entries.setdefault(
                path, _JournalEntry(path=path, before=after, after=after, image=entry.image)
            )
    return replace(journal, entries=tuple(entries.values()))


def _completed_upgrades(manager: ChunkManager, product: str) -> Callable[[], Sequence[UpgradeMap]]:
    """Return a reader of the product's completed upgrade runs, called only when needed."""

    def read() -> Sequence[UpgradeMap]:
        # Function-scope import: the upgrade module imports this one.
        from firecube.maintenance.zarr.upgrade import completed_upgrades

        return completed_upgrades(manager, product)

    return read


def _no_upgrades() -> Sequence[UpgradeMap]:
    return ()


def _resume_refusal(
    journal: _Journal, run: Any, paths: Sequence[str], product_uri: str
) -> Exception:
    recovery: str | Message = ""
    if not run.is_terminal and run.status != _JOURNALED:
        recovery = Message(
            " To give up the interrupted run, abandon it:\n  {abandon}",
            abandon=Operation(
                "abandon_run",
                target=product_uri,
                run_id=journal.run_id,
                reason=Placeholder('"<reason>"'),
            ),
        )
    return MetadataStateError(
        Message(
            "Run {run_id} of step {step_id} stopped part way, and {listed} now hold bytes "
            "that are neither its before nor its after state.{recovery}",
            run_id=journal.run_id,
            step_id=journal.step_id,
            listed=", ".join(paths),
            recovery=recovery,
        ),
        paths=tuple(paths),
        run_id=journal.run_id,
        step_id=journal.step_id,
    )


def _options_refusal(journal: _Journal, run: Any, product_uri: str) -> MigrationRefusedError:
    """Return the refusal of a run whose options differ from those of an unfinished or failed run."""
    return MigrationRefusedError(
        Message(
            "Run {run_id} of step {step_id} ({status}) stopped part way with other step "
            "options. Run the step with the options of that run to resume it, or abandon "
            "it:\n  {abandon}",
            run_id=journal.run_id,
            step_id=journal.step_id,
            status=run.status,
            abandon=Operation(
                "abandon_run",
                target=product_uri,
                run_id=journal.run_id,
                reason=Placeholder('"<reason>"'),
            ),
        ),
        step_id=journal.step_id,
    )


def _prior_runs(
    history: Sequence[tuple[Any, _Journal]],
    live: Mapping[str, str],
    step_id: str,
    identity: tuple[str, str],
    options_digest: str,
    product_uri: str,
    upgrades: Callable[[], Sequence[UpgradeMap]] = _no_upgrades,
    undone: Container[str] = (),
) -> tuple[tuple[Any, _Journal] | None, tuple[Any, _Journal] | None]:
    """Decide from the step's journaled runs: already applied, a run to resume, or neither.

    A run in `undone`, a snapshot restore rewrote its keys, counts as not applied, but the
    identity check still reads it. The runs after the latest completed run decide first: a started or failed one with
    other options refuses. Then the latest completed run, with the same options and its
    after state still in the store, means applied. A completed upgrade after that run
    carries its after state into v3 documents, read from `upgrades` only when the
    journaled documents are gone or changed. Otherwise the latest unfinished,
    failed or unrecorded run after it with the same options resumes from its journal. An
    unrecorded run with other options wrote nothing and is passed over. A legacy journal
    records no options and matches any. The current digests never decide whether a run
    wrote.

    Raises:
        StepIdentityError: A completed, unfinished or failed run used another
            distribution version.
        MetadataStateError: The store left the after state of the completed run, or a
            resumable run's documents hold a third state.
        MigrationRefusedError: An unfinished or failed run after the latest completed
            run used other step options.
    """
    own = [(run, journal) for run, journal in history if journal.step_id == step_id]
    for run, journal in own:
        recorded = (journal.distribution, journal.version)
        # An unrecorded run never started, so it wrote nothing.
        if recorded == identity or run.status in {"abandoned", _JOURNALED}:
            continue
        raise StepIdentityError(
            f"step {step_id!r} ran as {recorded[0]} {recorded[1]} in run {run.run_id} "
            f"({run.status}), and the installed step is {identity[0]} {identity[1]}",
            step_id=step_id,
            recorded=recorded,
            installed=identity,
        )
    same = [
        (run, journal)
        for run, journal in own
        if (journal.distribution, journal.version) == identity
        and run.status != "abandoned"
        and run.run_id not in undone
    ]
    last = max((i for i, item in enumerate(same) if item[0].status == "complete"), default=-1)
    # A run before the latest completed one was carried on or superseded by a later run.
    pending = [
        item for item in same[last + 1 :] if not item[0].is_terminal or item[0].status == "failed"
    ]
    # A legacy journal records no options digest: it matches any options and is never foreign.
    matching = (None, options_digest)
    foreign = [
        item
        for item in pending
        if item[1].options_digest not in matching and item[0].status != _JOURNALED
    ]
    if foreign:
        run, journal = foreign[-1]
        raise _options_refusal(journal, run, product_uri)
    if last >= 0 and same[last][1].options_digest in matching:
        run, journal = same[last]
        states = _classify_journal(live, journal)
        if states[_BEFORE] or states[_THIRD]:
            later = [item for item in upgrades() if item.started_at > run.started_at]
            if later:
                states = _classify_journal(live, _carried(journal, later))
        if states[_BEFORE] or states[_THIRD]:
            raise _third_state_error(
                states[_BEFORE] + states[_THIRD],
                run_id=run.run_id,
                step_id=step_id,
                what=f"step {step_id!r} was applied by run {run.run_id}, and since then",
            )
        return same[last], None
    mine = [item for item in pending if item[1].options_digest in matching]
    if not mine:
        return None, None
    run, journal = mine[-1]
    states = _classify_journal(live, journal)
    if states[_THIRD]:
        raise _resume_refusal(journal, run, states[_THIRD], product_uri)
    return None, (run, journal)
