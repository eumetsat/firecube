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

"""Active-run markers, the store mark, and the one question "is any run unfinished or damaged?".

A marker `.firecube/active/<name>`, its name from `active_marker_name`, names a run that may
not be terminal. `RunEventWriter`
writes it before the run's first record and removes it after the run's terminal record. A
crash therefore leaves a marker without a run record, or a marker beside a terminal run, and
never a non-terminal run without a marker. Only the run's own writer removes its marker: a
run id may be started again, so a reader that removed a terminal run's marker could race a
restart of that run.

The store mark `.firecube/active/_mark.json` records that every run directory of the store
that is not terminal has a marker, one that holds no run yet included. It is create-only and
lives inside the marker prefix, apart from `product.json`, which an archive restore copies and
`clear_target` keeps. No marker name equals it, since `active_marker_name` escapes a leading
`_`. A restore removes the mark, since the runs it copies carry no markers.

One listing of `.firecube/active/` answers both "is the store marked?" and "which runs are
marked?". A listing that holds the mark answers from the markers: one fresh read of each
marked run's `run.json`, and nothing under `runs/` when no marker is listed. A listing
without the mark is an unmarked store, and so is an absent or emptied prefix, whether the
driver raises `FileNotFoundError` or lists nothing. A listing that fails otherwise, or a
marked run that cannot be read, gets the full scan of `runs/`.

Two limits. A marker deleted by hand from a marked store is not detected: its run is missing
from the answer until a full scan runs. A marker that stays beside a terminal run, because
its writer died between the terminal record and the removal, has no remover: every later
question pays one read of that run's `run.json`.

The upgrade. The first writer of this version on an unmarked store scans `runs/` once,
writes a marker for every non-terminal or damaged run it finds, then creates the mark. A
crash before the mark leaves markers without the mark, an unmarked store that the next
writer scans and upgrades again.

It also marks each directory that holds no run yet. A zero-byte `run.json` is no run for
`PENDING_RUN_META_S`, then damaged. The question reads that marker through the classifier,
so its answer changes when the full scan's answer does.

Why two writers that upgrade one store at the same time lose no run. A run that a writer of
this version starts has its marker from before its first record until after its terminal
record, whatever any upgrader does. Every other run was written by an older writer, and every
older writer stops before the first new one starts, so those runs exist before either scan
lists `runs/`. Each upgrader therefore writes their markers before it tries to create the
mark, and whichever upgrader creates it has already written them. A marker an upgrader
writes for a run that finished meanwhile is a marker beside a terminal run, which the
question judges and skips. No interleaving changes more than which upgrader creates the mark.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any, cast

from firecube.core.controlplane._run_state import classify_entry
from firecube.core.controlplane._wal_reader import RunReadError
from firecube.core.controlplane.types import (
    ACTIVE_DIRNAME,
    ACTIVE_MARK_FILENAME,
    active_marker_name,
    run_id_of_active_marker,
)
from firecube.core.filesystem import StorageFilesystemFull
from firecube.core.storage.uri import StorageUri

_log = logging.getLogger(__name__)

_MARK_SCHEMA_VERSION = "v2"


@dataclass(frozen=True, slots=True)
class UnfinishedRuns:
    """The answer to "is any run unfinished or damaged?".

    Attributes:
        entries: The run entry of each run that is started or damaged.
        unreadable: `(run_id, error)` for each run that storage could not read.
        scanned: True when the answer came from the full scan of `runs/`.
        pending: Run ids whose directory holds no run yet; only the full scan fills it.
        marked: True when a writer may skip the next upgrade: the mark was listed or written.
            A failed listing, with `upgrade` and no unreadable run, also sets it.
    """

    entries: list[dict[str, Any]] = field(default_factory=list)
    unreadable: list[tuple[str, str]] = field(default_factory=list)
    scanned: bool = False
    pending: list[str] = field(default_factory=list)
    marked: bool = False


RunScan = Callable[[], tuple[list[dict[str, Any]], list[tuple[str, str]], list[str]]]
"""The full scan, as `WalReader.scan_run_entries` returns it."""


def active_dir(control_path: StorageUri) -> StorageUri:
    """Return the `.firecube/active/` directory below the control root `control_path`."""
    return control_path.join(ACTIVE_DIRNAME)


def mark_uri(control_path: StorageUri) -> StorageUri:
    """Return the store mark `.firecube/active/_mark.json` below the control root `control_path`."""
    return active_dir(control_path).join(ACTIVE_MARK_FILENAME)


def write_marker(fs: StorageFilesystemFull, control_path: StorageUri, run_id: str) -> None:
    """Write the marker of `run_id`, replacing one that exists; storage errors raise."""
    directory = active_dir(control_path)
    uri = directory.join(active_marker_name(run_id))
    data = json.dumps({"run_id": run_id}, separators=(",", ":")).encode("utf-8")
    try:
        fs.atomic_writer.replace_atomic(uri, data)
    except FileNotFoundError:
        # A local store needs the directory; an object store has none to make.
        fs.makedirs(directory, exist_ok=True)
        fs.atomic_writer.replace_atomic(uri, data)


def remove_marker(fs: StorageFilesystemFull, control_path: StorageUri, run_id: str) -> None:
    """Remove the marker of `run_id` after its terminal record; a failure only logs.

    A marker that stays beside a terminal run costs the question one read, and is never
    taken for an unfinished run.
    """
    uri = active_dir(control_path).join(active_marker_name(run_id))
    try:
        fs.rm(uri, recursive=False)
    except FileNotFoundError:
        return
    except Exception:
        _log.warning("Marker %s of a terminal run not removed", uri.to_str(), exc_info=True)


def is_marked(fs: StorageFilesystemFull, control_path: StorageUri) -> bool:
    """Tell whether `.firecube/active/` lists the mark; an absent prefix is unmarked, other errors raise."""
    return ACTIVE_MARK_FILENAME in _listed_names(fs, control_path)


def upgrade_store(
    fs: StorageFilesystemFull,
    control_path: StorageUri,
    *,
    scan: RunScan,
) -> UnfinishedRuns | None:
    """Mark an unmarked store after one full scan; return that scan, or None when already marked.

    Writes a marker for each started or damaged run and each directory that holds no run
    yet, then creates the mark. A run that storage cannot read leaves the store unmarked,
    so a later writer scans again.

    Args:
        fs: The store's driver.
        control_path: The `.firecube/` directory, as the driver addresses it.
        scan: The full scan, as `WalReader.scan_run_entries` returns it.
    """
    if is_marked(fs, control_path):
        return None
    answer = _full_scan(scan)
    _mark(fs, control_path, answer)
    return answer


def unfinished_runs(
    fs: StorageFilesystemFull,
    control_path: StorageUri,
    *,
    read_run: Callable[[str], dict[str, Any] | None],
    scan: RunScan,
    upgrade: bool,
) -> UnfinishedRuns:
    """Answer "is any run unfinished or damaged?" for one store.

    It lists `.firecube/active/` once. A listing that holds the mark reads each marked run.
    A listing without the mark, an absent prefix included, runs the full scan. So does a
    failed listing, a marker name that is no run id and a marked run that cannot be read.
    An absent `.firecube/` answers empty and writes nothing; the first writer marks the store.
    With `upgrade`, the full scan of an unmarked store marks it as `upgrade_store` does, and
    any other full scan writes the markers it finds missing.

    Args:
        fs: The store's driver.
        control_path: The `.firecube/` directory, as the driver addresses it.
        read_run: Reads one run's entry fresh, None when it holds no run yet; raises
            `RunReadError` when it cannot, a marker name that is no run id included.
        scan: The full scan, as `WalReader.scan_run_entries` returns it.
        upgrade: Whether the asker writes; a dry run or a read-only command passes False.
    """
    directory = active_dir(control_path)
    try:
        names = _listed_names(fs, control_path)
    except Exception:
        # A failed listing tells neither whether the store is marked nor which runs are.
        _log.warning(
            "Markers in %s not listed; scanning every run", directory.to_str(), exc_info=True
        )
        names = None
    if names is not None and ACTIVE_MARK_FILENAME not in names:
        # A non-empty listing proves the directory exists; only an empty one asks, so a
        # stale negative answer cannot hide a run a peer just started.
        if not names and not fs.exists(control_path):
            # A fresh target holds no run; the first writer marks it (`upgrade_store`).
            return UnfinishedRuns()
        answer = _full_scan(scan)
        if upgrade:
            answer = replace(answer, marked=_mark(fs, control_path, answer))
        return answer
    if names is not None:
        markers = [name for name in names if name != ACTIVE_MARK_FILENAME]
        answer = _from_markers(markers, read_run)
        if answer is not None:
            return replace(answer, marked=True)
    answer = _full_scan(scan)
    # A failed listing leaves the mark unknown; a writer that scanned and marked the runs
    # goes on, as it did before, and does not list again.
    answer = replace(answer, marked=names is not None or (upgrade and not answer.unreadable))
    if upgrade:
        _write_markers(fs, control_path, answer)
    return answer


def _full_scan(scan: RunScan) -> UnfinishedRuns:
    entries, unreadable, pending = scan()
    unfinished = [entry for entry in entries if not classify_entry(entry).is_terminal]
    return UnfinishedRuns(
        entries=unfinished, unreadable=list(unreadable), scanned=True, pending=list(pending)
    )


def _listed_names(fs: StorageFilesystemFull, control_path: StorageUri) -> list[str]:
    """List the names in `.firecube/active/`; an absent prefix lists empty, other errors raise.

    Local fsspec raises `FileNotFoundError` for a prefix never written and lists an emptied
    one empty; S3 through fsspec raises for both; obstore lists both empty.
    """
    try:
        # `ls` is not part of the driver Protocol; both drivers provide it.
        listed = cast(Any, fs).ls(active_dir(control_path), detail=False, refresh=True)
    except FileNotFoundError:
        return []
    return [_listed_name(item) for item in listed]


def _from_markers(
    names: list[str],
    read_run: Callable[[str], dict[str, Any] | None],
) -> UnfinishedRuns | None:
    """Judge each marked run; return None when the full scan must answer instead."""
    entries: list[dict[str, Any]] = []
    for name in names:
        try:
            entry = read_run(run_id_of_active_marker(name))
        except RunReadError:
            _log.warning("Marked run %s not read; scanning every run", name, exc_info=True)
            return None
        if entry is not None and not classify_entry(entry).is_terminal:
            entries.append(entry)
    return UnfinishedRuns(entries=entries)


def _listed_name(item: Any) -> str:
    """Return the last path segment of one listing entry."""
    name = item.get("name") if isinstance(item, dict) else item
    raw = name.path if isinstance(name, StorageUri) else str(name or "")
    return raw.rstrip("/").rsplit("/", 1)[-1]


def _write_markers(
    fs: StorageFilesystemFull, control_path: StorageUri, answer: UnfinishedRuns
) -> None:
    """Write a marker for each unfinished run and each pending directory of a full scan."""
    for run_id in [str(entry["run_id"]) for entry in answer.entries] + answer.pending:
        write_marker(fs, control_path, run_id)


def _mark(fs: StorageFilesystemFull, control_path: StorageUri, answer: UnfinishedRuns) -> bool:
    """Write the markers of `answer`, then create the mark unless a run was unreadable.

    The mark comes last and create-only: a crash before it leaves an unmarked store, and of
    two upgraders the one that creates it has written its markers first. Return whether the
    store holds the mark afterwards.
    """
    _write_markers(fs, control_path, answer)
    if answer.unreadable:
        _log.warning(
            "Store %s left unmarked: %d run(s) not read",
            control_path.to_str(),
            len(answer.unreadable),
        )
        return False
    data = json.dumps({"schema_version": _MARK_SCHEMA_VERSION}, separators=(",", ":")).encode()
    try:
        try:
            fs.atomic_writer.write_atomic(mark_uri(control_path), data)
        except FileNotFoundError:
            # A local store needs the directory; an object store has none to make.
            fs.makedirs(active_dir(control_path), exist_ok=True)
            fs.atomic_writer.write_atomic(mark_uri(control_path), data)
    except FileExistsError:
        return True  # another writer created it; both wrote their markers first
    _log.info("Store %s marked: %d unfinished run(s)", control_path.to_str(), len(answer.entries))
    return True
