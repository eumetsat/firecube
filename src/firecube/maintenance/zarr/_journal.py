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

"""The journals of the metadata, upgrade, rechunk and restore runs: path, envelope, write, history.

A run that holds a journal is judged by its run record. A run whose journal exists and
whose start was never recorded wrote nothing: it is an entry without a state.
"""

from __future__ import annotations

import json
import posixpath
from collections.abc import Callable, Collection, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Final

from firecube.core.controlplane._run_state import TERMINAL_STATES, RunState, describe_damage
from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    RUN_JOURNAL_FILENAME,
    RUNS_DIRNAME,
    canonical_json_bytes,
)
from firecube.core.errors import Message

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.types import RunInfo


JOURNAL_SCHEMA_VERSION: Final = "v1"
"""The schema version of every journal this version writes, and the only one it reads."""

_DIGEST_PREFIX: Final = "sha256:"


@dataclass(frozen=True, slots=True)
class JournaledRun:
    """One run that holds a journal.

    Attributes:
        run_id: The run id.
        started_at: When the run started; for an unrecorded run, a time its journal implies.
        state: The state its run record holds, or `None` when no start was recorded.
    """

    run_id: str
    started_at: float
    state: RunState | None

    @property
    def is_recorded(self) -> bool:
        """True when the run's start was recorded, so it may have written."""
        return self.state is not None

    @property
    def is_terminal(self) -> bool:
        """True when the run completed, failed or was abandoned."""
        return self.state in TERMINAL_STATES


def journaled_runs(
    runs: Iterable[RunInfo], journaled: Collection[str]
) -> tuple[dict[str, JournaledRun], list[tuple[str, str]]]:
    """Judge each recorded run whose id is in `journaled`.

    Returns:
        The runs by id, and `(run_id, why)` for each damaged one, whose record cannot be read.
    """
    recorded: dict[str, JournaledRun] = {}
    damaged: list[tuple[str, str]] = []
    for run in runs:
        if run.run_id not in journaled:
            continue
        if run.is_damaged:
            damaged.append((run.run_id, describe_damage(run.error)))
            continue
        recorded[run.run_id] = JournaledRun(
            run_id=run.run_id, started_at=run.started_at, state=RunState(run.status)
        )
    return recorded, sorted(damaged)


def _journal_path(run_id: str) -> str:
    """Return the store-relative path of the journal of run `run_id`."""
    return posixpath.join(CONTROL_DIRNAME, RUNS_DIRNAME, run_id, RUN_JOURNAL_FILENAME)


def _blob_id(digest: str) -> str:
    """Return the metadata blob id that a `sha256:` digest names."""
    return digest.removeprefix(_DIGEST_PREFIX)


@dataclass(frozen=True, kw_only=True)
class _Journal:
    """The fields every plan journal holds; a subclass adds its plan.

    A subclass sets `plan_kind` and returns its own fields from `body`.

    Attributes:
        run_id: The run the journal belongs to.
        resumed_from: The run whose plan this run carries on, or `None`.
    """

    plan_kind: ClassVar[str]

    run_id: str
    resumed_from: str | None

    def body(self) -> dict[str, Any]:
        """Return the fields of the plan, without the envelope `payload` adds."""
        raise NotImplementedError

    def payload(self) -> dict[str, Any]:
        """Return the JSON object the journal stores: the envelope, then the body."""
        return {
            "schema_version": JOURNAL_SCHEMA_VERSION,
            "plan_kind": self.plan_kind,
            "run_id": self.run_id,
            "resumed_from": self.resumed_from,
            **self.body(),
        }


def _unreleased(missing: str) -> ValueError:
    """Return the parse error for a journal without `missing`, which an unreleased version wrote.

    The caller's refusal names the run; no code reads such a journal.
    """
    return ValueError(f"it holds no {missing}, so an unreleased version of Firecube wrote it")


def _journal_content(run_id: str, data: bytes, *, plan_kind: str | None = None) -> dict[str, Any]:
    """Parse the bytes of a journal and check its envelope.

    With `plan_kind`, the journal must name that plan kind and run `run_id`. A restore
    journal names neither, so its reader passes `None`.

    Raises:
        ValueError: The bytes are no JSON, or the schema version, plan kind or run id is
            wrong; a journal without a schema version gets the unreleased-version text.
        TypeError: The JSON is not an object.
    """
    content = json.loads(data)
    if not isinstance(content, dict):
        raise TypeError("the journal is not a JSON object")
    version = content.get("schema_version")
    if version is None:
        raise _unreleased("schema_version")
    if version != JOURNAL_SCHEMA_VERSION:
        raise ValueError(f"its schema version {version!r} is not {JOURNAL_SCHEMA_VERSION!r}")
    if plan_kind is not None and (
        content.get("plan_kind") != plan_kind or content.get("run_id") != run_id
    ):
        raise ValueError("its plan kind or run id does not match")
    return content


def _write_journal(
    manager: ChunkManager,
    label: str,
    journal: _Journal,
    blobs: Iterable[tuple[str, str, bytes]],
    *,
    refuse: Callable[[Message], Exception],
) -> None:
    """Store each `(path, digest, data)` blob, read each back, then create the journal.

    Raises:
        Exception: The error `refuse` builds, when a stored blob's id differs from its digest.
    """
    for path, digest, data in blobs:
        blob_id = manager.write_metadata_blob(label, data)
        if f"{_DIGEST_PREFIX}{blob_id}" != digest:
            raise refuse(
                Message("The blob of {document} does not match its digest.", document=path)
            )
        # An existing blob is trusted on create; reading it back checks its bytes.
        manager.read_metadata_blob(label, blob_id)
    manager.write_run_journal(label, journal.run_id, canonical_json_bytes(journal.payload()))


def _history[J: _Journal](
    manager: ChunkManager,
    label: str,
    *,
    prefix: str,
    parse: Callable[[str, bytes], J],
    refuse: Callable[[Message], Exception],
    unrecorded_at: Callable[[J], float],
) -> list[tuple[JournaledRun, J]]:
    """Read every journaled run whose id starts with `prefix`, oldest first, by start then id.

    A run whose record is damaged, or that storage cannot read, refuses the whole history.
    `unrecorded_at` dates a journal whose start was never recorded.

    Raises:
        Exception: The error `refuse` builds, naming each run that cannot be read; or the
            error `parse` raises for a journal it cannot read.
    """
    runs, unreadable = manager._scan_runs(product=label)
    journaled = manager._list_run_journals(label, prefix=prefix)
    recorded, damaged = journaled_runs(runs, set(journaled))
    broken = [item for item in unreadable if item[0].startswith(prefix)] + damaged
    if broken:
        raise refuse(
            Message(
                "Journaled runs of product {product} cannot be read: {runs}",
                product=label,
                runs=", ".join(f"{run_id} ({why})" for run_id, why in sorted(broken)),
            )
        )
    history: list[tuple[JournaledRun, J]] = []
    for run_id in journaled:
        data = manager.find_run_journal(product=label, run_id=run_id)
        if data is None:
            continue
        journal = parse(run_id, data)
        run = recorded.get(run_id) or JournaledRun(
            run_id=run_id, started_at=unrecorded_at(journal), state=None
        )
        history.append((run, journal))
    return sorted(history, key=lambda item: (item[0].started_at, item[0].run_id))
