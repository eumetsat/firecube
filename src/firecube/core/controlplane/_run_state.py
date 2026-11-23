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

"""The one rule that turns a run record into a run state.

A run directory under `.firecube/runs/` holds `run.json` and event segments. Every reader
of the control plane judges them here and nowhere else. The functions are pure: the caller
reads the bytes and lists the directory, and passes what it found.

A record that cannot be read as a valid record is `damaged`. A damaged run blocks writers,
is abandoned only by its id, and is never stale, because its age cannot be trusted. The
functions raise for no content of a record.
"""

from __future__ import annotations

import json
import math
import time
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Final

from firecube.core.controlplane.repo_utils import deserialize_slot_group, deserialize_slot_range


class RunState(StrEnum):
    """The state of one recorded run."""

    COMPLETE = "complete"
    FAILED = "failed"
    ABANDONED = "abandoned"
    STARTED = "started"
    DAMAGED = "damaged"


TERMINAL_STATES: Final = frozenset({RunState.COMPLETE, RunState.FAILED, RunState.ABANDONED})
"""The states a run never leaves."""

_STATES: Final = frozenset(RunState)


def pending_run_meta_s() -> int:
    """Return the seconds a zero-byte `run.json` without segments counts as a write in progress.

    The value is the claim stale threshold. Only writers older than v0.1.5 leave such a file.
    """
    # Imported here: `claims` imports `types`, which imports this module.
    from firecube.core.controlplane.claims import DEFAULT_STALE_THRESHOLD_S

    return DEFAULT_STALE_THRESHOLD_S


# Why a run is damaged. A run entry records the reason in its `error` field.
MISSING_RUN_META: Final = "missing_run_meta"
UNREADABLE_RUN_META: Final = "unreadable_run_meta"
EMPTY_RUN_META: Final = "empty_run_meta"
RUN_META_NOT_AN_OBJECT: Final = "run_meta_not_an_object"
RUN_META_STATUS_MISSING: Final = "run_meta_status_missing"
RUN_META_STATUS_UNKNOWN: Final = "run_meta_status_unknown"
RUN_META_RUN_ID_MISMATCH: Final = "run_meta_run_id_mismatch"
INVALID_RUN_META_FIELD: Final = "invalid_run_meta_field"
UNREADABLE_RUN_SEGMENT: Final = "unreadable_run_segment"
RUN_ENTRY_NOT_A_DIRECTORY: Final = "run_entry_not_a_directory"

_DAMAGE_TEXT: Final[Mapping[str, str]] = {
    MISSING_RUN_META: "run.json is missing beside the run's event segments",
    UNREADABLE_RUN_META: "run.json is not JSON",
    EMPTY_RUN_META: "run.json is empty",
    RUN_META_NOT_AN_OBJECT: "run.json is not a JSON object",
    RUN_META_STATUS_MISSING: "run.json records no status",
    RUN_META_STATUS_UNKNOWN: "run.json records an unknown status",
    RUN_META_RUN_ID_MISMATCH: "run.json records another run id, or none",
    INVALID_RUN_META_FIELD: "a field of run.json has the wrong type",
    UNREADABLE_RUN_SEGMENT: "an event segment of the run does not parse",
    RUN_ENTRY_NOT_A_DIRECTORY: "the run's entry under runs/ is a file, not a directory",
}

# Exceptions a field conversion raises for a value of the wrong type or range.
_FIELD_ERRORS: Final = (TypeError, ValueError, OverflowError)


@dataclass(frozen=True, slots=True, kw_only=True)
class RunRecord:
    """One run record, judged, with its fields converted.

    Attributes:
        state: The run state.
        reason: Why the run is damaged, one of the reason constants; None otherwise.
        payload: The parsed `run.json` object, or None when there is none.
        started_at: Start time, epoch seconds; 0.0 when unknown.
        updated_at: Last update time, epoch seconds; 0.0 when unknown.
        completed_at: Completion time, epoch seconds, or None.
        events: Number of recorded events.
        parts: Number of event segments.
        stale_threshold_s: The run's own stale threshold, or None when it records none.
        timestamps_skipped: Timestamps the run skipped as already present.
        size: The recorded size.
        slot_range: The half-open slot range of a parallel pod, or None.
        slot_group: The slot group of a parallel pod, or None.
    """

    state: RunState
    reason: str | None = None
    payload: Mapping[str, Any] | None = field(default=None, compare=False, repr=False)
    started_at: float = 0.0
    updated_at: float = 0.0
    completed_at: float | None = None
    events: int = 0
    parts: int = 0
    stale_threshold_s: int | None = None
    timestamps_skipped: int = 0
    size: int = 0
    slot_range: tuple[int, int] | None = None
    slot_group: str | None = None

    @property
    def is_terminal(self) -> bool:
        """True when the state is complete, failed or abandoned."""
        return self.state in TERMINAL_STATES

    @property
    def is_damaged(self) -> bool:
        """True when the record cannot be read as a valid record."""
        return self.state is RunState.DAMAGED

    @property
    def is_complete(self) -> bool:
        """True when the run completed."""
        return self.state is RunState.COMPLETE


def is_terminal_status(status: object) -> bool:
    """Tell whether a status string names a terminal state."""
    return isinstance(status, str) and status in TERMINAL_STATES


def is_damaged_status(status: object) -> bool:
    """Tell whether a status string names the damaged state."""
    return status == RunState.DAMAGED


def describe_damage(reason: object) -> str:
    """Return the sentence that says why a run is damaged, for a reason code."""
    if isinstance(reason, str) and reason in _DAMAGE_TEXT:
        return _DAMAGE_TEXT[reason]
    return "the run record is damaged"


def classify_run_json(
    raw: bytes | None,
    *,
    run_id: str,
    has_segments: bool,
    run_json_mtime: Callable[[], float | None],
    entry_is_file: bool = False,
) -> RunRecord | None:
    """Judge the bytes of a run's `run.json` beside the facts of its directory listing.

    Returns None when the directory holds no run yet: neither `run.json` nor segments, or a
    zero-byte `run.json` without segments younger than `pending_run_meta_s()`. The age is
    `time.time()` minus `run_json_mtime()`, called only for that file; an unknown mtime is
    old. A record whose `run_id` is not the directory's name is damaged.

    Args:
        raw: The bytes of `run.json`, or None when it is absent.
        run_id: The name of the run's directory under `runs/`.
        has_segments: Whether the run directory lists an event segment.
        run_json_mtime: Returns the mtime of `run.json` in epoch seconds, or None.
        entry_is_file: Whether the run's entry under `runs/` is a file, not a directory.

    Returns:
        The judged record, or None when there is no run yet.
    """
    if entry_is_file:
        return _damaged(RUN_ENTRY_NOT_A_DIRECTORY)
    if raw is None:
        return _damaged(MISSING_RUN_META) if has_segments else None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return _damaged(UNREADABLE_RUN_META)
    if not text.strip():
        if has_segments:
            return _damaged(UNREADABLE_RUN_META)
        mtime = run_json_mtime()
        if mtime is not None and time.time() - mtime < pending_run_meta_s():
            return None
        known = mtime if mtime is not None else 0.0
        return RunRecord(
            state=RunState.DAMAGED, reason=EMPTY_RUN_META, started_at=known, updated_at=known
        )
    try:
        payload = json.loads(text)
    except (ValueError, RecursionError):
        return _damaged(UNREADABLE_RUN_META)
    if not isinstance(payload, dict):
        return _damaged(RUN_META_NOT_AN_OBJECT)
    record = classify_entry(payload)
    if not record.is_damaged and payload.get("run_id") != run_id:
        return _damaged_with_times(payload, RUN_META_RUN_ID_MISMATCH)
    return record


def classify_entry(entry: Mapping[str, Any]) -> RunRecord:
    """Judge a parsed run record or a run entry a reader built from one.

    The status must be one of the run states, and each field must convert as the readers
    always converted it. An entry that records `damaged` keeps its `error` as the reason.
    """
    if "status" not in entry:
        return _damaged_with_times(entry, RUN_META_STATUS_MISSING)
    status = entry.get("status")
    if not isinstance(status, str) or status not in _STATES:
        return _damaged_with_times(entry, RUN_META_STATUS_UNKNOWN)
    state = RunState(status)
    if state is RunState.DAMAGED:
        error = entry.get("error")
        reason = error if isinstance(error, str) and error else RUN_META_STATUS_UNKNOWN
        return _damaged_with_times(entry, reason)
    try:
        return _converted(entry, state)
    except _FIELD_ERRORS:
        return _damaged_with_times(entry, INVALID_RUN_META_FIELD)


def run_record_label(raw: bytes) -> str | None:
    """Return the product label the bytes of a `run.json` name, or None when they name none."""
    try:
        payload = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    label = payload.get("product") if isinstance(payload, dict) else None
    return label if isinstance(label, str) and label else None


@dataclass(frozen=True, slots=True)
class SegmentParse:
    """The events of one event segment, and what stopped the parse.

    Attributes:
        events: The events parsed before the first line that does not parse.
        torn_tail: True when the last line, without a newline, did not parse.
        damage: The message for a line that does not parse; None otherwise.
    """

    events: list[dict[str, Any]]
    torn_tail: bool = False
    damage: str | None = None


def run_json_needs_segment_listing(raw: bytes | None) -> bool:
    """Tell whether the state `classify_run_json` gives these `run.json` bytes depends on segments.

    Only an absent `run.json` and one that decodes to blank text are judged by whether the
    run directory lists a segment.
    """
    if raw is None:
        return True
    try:
        return not raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        return False


def parse_run_segment(
    data: bytes, *, location: str, allow_torn_tail: bool, schema_versions: Collection[str]
) -> SegmentParse:
    """Parse the bytes of one event segment, one JSON event per line.

    With `allow_torn_tail`, a last line without a newline that does not parse is a write
    cut short and ends the parse. Bytes that are not UTF-8, or any other line that does not
    parse, is not a JSON object, or records a `schema_version` outside `schema_versions`,
    are damage. `location` names the segment in the message.
    """
    try:
        decoded = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        return SegmentParse([], damage=f"Corrupt WAL event in {location}: not UTF-8 text ({exc})")
    # Line endings as a text-mode read gives them.
    text = decoded.replace("\r\n", "\n").replace("\r", "\n")
    lines = text.splitlines(keepends=True)
    events: list[dict[str, Any]] = []
    for index, raw_line in enumerate(lines):
        line = raw_line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except (ValueError, RecursionError) as exc:
            if allow_torn_tail and index == len(lines) - 1 and not text.endswith("\n"):
                return SegmentParse(events, torn_tail=True)
            return SegmentParse(
                events, damage=f"Corrupt WAL event in {location} at line {index + 1}: {exc}"
            )
        if not isinstance(event, dict):
            return SegmentParse(
                events,
                damage=f"Corrupt WAL event in {location} at line {index + 1}: not a JSON object",
            )
        found = event.get("schema_version")
        if not isinstance(found, str) or found not in schema_versions:
            return SegmentParse(
                events, damage=f"Unsupported event schema version in {location}: {found}"
            )
        events.append(event)
    return SegmentParse(events)


class RunSegmentJudge:
    """Judge a run's event segments, given in order, by where a torn tail sits.

    A run may hold one torn tail: in its last segment while the run is not terminal, or in an
    earlier segment when every later event is terminal. Anything else is damage.
    """

    __slots__ = ("_after_torn", "_count", "_run_id", "_terminal", "_terminal_events", "_torn")

    def __init__(self, *, run_id: str, terminal: bool, terminal_event_types: Collection[str]):
        self._run_id = run_id
        self._terminal = terminal
        self._terminal_events = terminal_event_types
        self._count = 0
        self._torn: int | None = None
        self._after_torn: list[dict[str, Any]] = []

    def add(self, parsed: SegmentParse) -> str | None:
        """Take the next segment; return the damage message when the run is damaged by now."""
        if parsed.damage is not None:
            return parsed.damage
        index = self._count
        self._count += 1
        if parsed.torn_tail:
            if self._torn is not None:
                return (
                    f"Multiple torn WAL tails detected for run {self._run_id}; "
                    "manual repair required."
                )
            self._torn = index
        elif self._torn is not None:
            self._after_torn.extend(parsed.events)
        return None

    def finish(self) -> str | None:
        """Return the damage message for the torn tail's position after the last segment."""
        if self._torn is None:
            return None
        last = self._count - 1
        if self._torn == last and not self._terminal:
            return None
        if (
            self._torn < last
            and self._after_torn
            and all(event.get("event_type") in self._terminal_events for event in self._after_torn)
        ):
            return None
        return f"Run {self._run_id} has a torn WAL tail in a non-recoverable position."


def _damaged(reason: str) -> RunRecord:
    return RunRecord(state=RunState.DAMAGED, reason=reason)


def _damaged_with_times(entry: Mapping[str, Any], reason: str) -> RunRecord:
    """A damaged record that keeps each count and time of `entry` that converts, for a listing."""
    completed_at = entry.get("completed_at")
    return RunRecord(
        state=RunState.DAMAGED,
        reason=reason,
        payload=entry,
        started_at=_or_zero(float, entry.get("started_at")),
        updated_at=_or_zero(float, entry.get("updated_at")),
        completed_at=None if completed_at is None else _or_zero(float, completed_at),
        events=_or_zero(int, entry.get("events")),
        parts=_or_zero(int, entry.get("parts")),
    )


def _or_zero[N: (int, float)](convert: Callable[[Any], N], value: Any) -> N:
    """Convert `value`, or return zero when it is empty, a bool, of the wrong type or not finite.

    An integer stays an integer, so a count above the float range never raises.
    """
    if isinstance(value, bool):
        return convert(0)
    try:
        converted = convert(value or 0)
    except _FIELD_ERRORS:
        return convert(0)
    if isinstance(converted, float) and not math.isfinite(converted):
        return convert(0)
    return converted


def _number(entry: Mapping[str, Any], key: str) -> Any:
    """Return field `key` when it is absent, null, a number or a non-empty string; else raise.

    The conversions that follow keep their historical form, so a container or an empty
    string, which those conversions would read as zero, is refused here.
    """
    value = entry.get(key)
    if value is None or isinstance(value, int | float) or (isinstance(value, str) and value):
        return value
    raise TypeError(f"run.json field {key!r} holds {type(value).__name__} {value!r}")


def _slots(entry: Mapping[str, Any]) -> tuple[tuple[int, int] | None, str | None]:
    """Return the slot range and group; a supplied value of the wrong shape raises."""
    slot_range, slot_group = entry.get("slot_range"), entry.get("slot_group")
    if slot_range is not None and not (
        isinstance(slot_range, list | tuple) and len(slot_range) == 2
    ):
        raise TypeError(f"run.json field 'slot_range' holds {slot_range!r}")
    if slot_group is not None and not isinstance(slot_group, str):
        raise TypeError(f"run.json field 'slot_group' holds {slot_group!r}")
    return deserialize_slot_range(slot_range), deserialize_slot_group(slot_group)


def _positive(entry: Mapping[str, Any], key: str, convert: Callable[[Any], float]) -> float | None:
    """Return field `key` converted, or None when it is absent or null.

    Raises:
        TypeError: The field holds a bool, a container or an empty string.
        ValueError: The converted value is not a positive finite number.
        OverflowError: The value lies above the float range.
    """
    value = _number(entry, key)
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError(f"run.json field {key!r} holds bool {value!r}")
    converted = convert(value)
    # A run's age is computed in floats, so an integer above the float range is refused here.
    magnitude = float(converted)
    if not (math.isfinite(magnitude) and magnitude > 0):
        raise ValueError(f"run.json field {key!r} holds {value!r}, not a positive finite number")
    return converted


def _converted(entry: Mapping[str, Any], state: RunState) -> RunRecord:
    """Convert the fields of a record with a valid status; a wrong type or range raises.

    `updated_at` and `run_stale_threshold_s` decide a run's age, so each must be absent or a
    positive finite number.
    """
    completed_at = _number(entry, "completed_at")
    threshold = _positive(entry, "run_stale_threshold_s", int)
    slot_range, slot_group = _slots(entry)
    return RunRecord(
        state=state,
        payload=entry,
        started_at=float(_number(entry, "started_at") or 0.0),
        updated_at=_positive(entry, "updated_at", float) or 0.0,
        completed_at=float(completed_at or 0.0) if completed_at is not None else None,
        events=int(_number(entry, "events") or 0),
        parts=int(_number(entry, "parts") or 0),
        stale_threshold_s=None if threshold is None else int(threshold),
        timestamps_skipped=int(_number(entry, "timestamps_skipped") or 0),
        size=int(_number(entry, "size") or 0),
        slot_range=slot_range,
        slot_group=slot_group,
    )
