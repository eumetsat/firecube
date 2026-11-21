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

"""WAL (Write-Ahead Log) reader for the control plane.

Reads and parses WAL event segments stored under .firecube/runs/<run_id>/.
Each run directory contains:
  - run.json: run metadata (status, timestamps, configuration)
  - events-<timestamp>.jsonl: append-only event segments

Segment structure:
  - One JSON object per line (newline-delimited JSON)
  - Each object has schema_version, event_type, record, timestamp, meta

Torn tail recovery:
  - If the last line of a segment is incomplete (no trailing newline),
    it's treated as a torn write from a crash. The partial line is discarded.
  - Multiple torn tails in a single run are treated as corruption (manual repair).
  - A torn tail in a non-terminal segment with valid later segments is acceptable
    only if all later events are terminal (run_completed/failed/abandoned).

Thread safety:
  - All read operations are safe for concurrent use (no mutable state modified).
  - Multiple WalReader instances can read the same product simultaneously.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Final

from firecube.core.controlplane._run_state import (
    EMPTY_RUN_META,
    RunRecord,
    RunSegmentJudge,
    RunState,
    SegmentParse,
    classify_run_json,
    is_terminal_status,
    parse_run_segment,
)
from firecube.core.controlplane.metrics import record_wal_corruption, record_wal_torn_tail_recovery
from firecube.core.controlplane.types import (
    EVENT_RUN_ABANDONED,
    EVENT_RUN_COMPLETED,
    EVENT_RUN_FAILED,
    RUNS_DIRNAME,
    SCHEMA_VERSION,
)
from firecube.core.errors import ControlPlaneCorruptionError
from firecube.core.storage.uri import StorageUri

_TERMINAL_EVENT_TYPES: Final = frozenset(
    {EVENT_RUN_COMPLETED, EVENT_RUN_FAILED, EVENT_RUN_ABANDONED}
)


class WalReader:
    """Reads WAL segments and run metadata from the control-plane filesystem.

    Constructed with already-bound filesystem and resolver from ManifestRepository.
    All methods are read-only and thread-safe.
    """

    def __init__(
        self,
        *,
        fs: Any,
        resolver: Any,
        log: logging.Logger,
        run_stale_threshold_s: int,
    ) -> None:
        self._fs = fs
        self._resolver = resolver
        self.log = log
        self.run_stale_threshold_s = run_stale_threshold_s

    @staticmethod
    def _entry_to_uri(entry: Any, base_uri: StorageUri) -> StorageUri:
        name = entry.get("name") if isinstance(entry, dict) else entry
        if isinstance(name, StorageUri):
            return name
        raw = str(name or "")
        if "://" in raw:
            return StorageUri.parse(raw)
        if base_uri.protocol == "file" and raw.startswith("/"):
            return StorageUri.from_local_path(raw)
        path = raw
        if base_uri.authority and path.startswith(f"{base_uri.authority}/"):
            path = path[len(base_uri.authority) + 1 :]
        return StorageUri(protocol=base_uri.protocol, authority=base_uri.authority, path=path)

    def list_run_segment_paths(self, run_dir: StorageUri) -> list[StorageUri]:
        """List all .jsonl event segment paths in a run directory, sorted.

        A missing directory lists as no segments; any other listing error propagates.
        """
        try:
            entries = self._fs.ls(run_dir, detail=False)
        except FileNotFoundError:
            return []
        paths = [self._entry_to_uri(item, run_dir) for item in entries]
        return sorted(
            (path for path in paths if path.path.endswith(".jsonl")),
            key=lambda p: p.to_str(),
        )

    @staticmethod
    def _run_id_from_dir(run_dir: StorageUri, runs_dir: StorageUri) -> str:
        """Return the full run-id subpath beneath the runs directory."""
        runs_path = runs_dir.path.rstrip("/")
        run_path = run_dir.path.rstrip("/")
        prefix = f"{runs_path}/"
        if run_path.startswith(prefix):
            return run_path[len(prefix) :]
        return run_path.lstrip("/")

    @staticmethod
    def _run_id_from_parent(run_dir: StorageUri) -> str:
        """Return a run-id relative to the directory's immediate parent."""
        parent_path = run_dir.parent().path.rstrip("/")
        run_path = run_dir.path.rstrip("/")
        return run_path.removeprefix(f"{parent_path}/").lstrip("/")

    def path_timestamp(self, path: StorageUri) -> float:
        """Extract filesystem modification timestamp for a path."""
        try:
            info = self._fs.info(path)
        except Exception:
            return 0.0
        for key in ("mtime", "LastModified", "updated", "created"):
            value = info.get(key)
            timestamp = self._coerce_timestamp(value)
            if timestamp is not None:
                return timestamp
        return 0.0

    def _coerce_timestamp(self, value: Any) -> float | None:
        """Convert various timestamp representations to float epoch seconds."""
        if value is None:
            return None
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, datetime):
            return value.timestamp()
        if isinstance(value, str):
            raw = value.strip()
            if not raw:
                return None
            try:
                return float(raw)
            except ValueError:
                pass
            try:
                if raw.endswith("Z"):
                    raw = raw[:-1] + "+00:00"
                return datetime.fromisoformat(raw).timestamp()
            except ValueError:
                return None
        return None

    def _mtime(self, uri: StorageUri) -> float | None:
        """Return the mtime of `uri` in epoch seconds, or None when it is gone or reports none."""
        try:
            info = self._fs.info(uri)
        except FileNotFoundError:
            return None
        for key in ("mtime", "LastModified", "updated", "created"):
            timestamp = self._coerce_timestamp(info.get(key))
            if timestamp is not None:
                return timestamp
        return None

    def _read_run_json(self, meta_uri: StorageUri) -> bytes | None:
        """Return the bytes of `meta_uri`, or None when it is gone; other storage errors raise."""
        try:
            with self._fs.open(meta_uri, "rb") as handle:
                return bytes(handle.read())
        except FileNotFoundError:
            return None

    def _damaged_entry(
        self,
        *,
        product: str,
        run_id: str,
        run_dir: StorageUri,
        run_uri: str,
        segment_paths: list[StorageUri],
        record: RunRecord,
    ) -> dict[str, Any]:
        """Build the run entry of a damaged run, with `error` naming why it is damaged.

        Without a parsed record or a known mtime, the times come from the segments' mtimes,
        else from the run directory's.
        """
        started_at, updated_at = record.started_at, record.updated_at
        if record.payload is None and record.reason != EMPTY_RUN_META:
            timestamps = [
                ts for ts in [self.path_timestamp(path) for path in segment_paths] if ts > 0.0
            ]
            if not timestamps:
                run_ts = self.path_timestamp(run_dir)
                if run_ts > 0.0:
                    timestamps = [run_ts]
            started_at = min(timestamps) if timestamps else 0.0
            updated_at = max(timestamps) if timestamps else 0.0
        return {
            "schema_version": SCHEMA_VERSION,
            "product": product,
            "run_id": run_id,
            "status": RunState.DAMAGED.value,
            "parts": len(segment_paths),
            "events": 0,
            "started_at": started_at,
            "updated_at": updated_at,
            "run_uri": run_uri,
            "run_stale_threshold_s": self.run_stale_threshold_s,
            "error": record.reason,
            "run_dir": run_dir.to_str(),
        }

    def _entry_for(
        self,
        *,
        product: str,
        run_id: str,
        run_dir: StorageUri,
        run_uri: str,
        raw: bytes | None,
        segment_paths: list[StorageUri],
        keep_recorded_run_id: bool,
    ) -> dict[str, Any] | None:
        """Turn what a run directory holds into its run entry, or None when it holds no run yet.

        The classifier decides; this adds the directory facts. A damaged run gets an entry
        whose `status` is `damaged`. With `keep_recorded_run_id`, an intact record keeps the
        `run_id` it records.
        """
        meta_uri = run_dir.join("run.json")
        record = classify_run_json(
            raw, has_segments=bool(segment_paths), run_json_mtime=lambda: self._mtime(meta_uri)
        )
        if record is None:
            return None
        if record.is_damaged or record.payload is None:
            return self._damaged_entry(
                product=product,
                run_id=run_id,
                run_dir=run_dir,
                run_uri=run_uri,
                segment_paths=segment_paths,
                record=record,
            )
        entry = dict(record.payload)
        entry["run_dir"] = run_dir.to_str()
        entry["run_uri"] = str(entry.get("run_uri") or run_uri)
        entry["product"] = product
        if not keep_recorded_run_id:
            entry["run_id"] = run_id
        return entry

    def read_run_entry(
        self,
        *,
        product: str,
        run_dir: StorageUri,
        run_uri: str,
        run_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Read one run's entry from its run.json and its segment listing.

        Returns None when the directory holds no run yet (see `classify_run_json`). A damaged
        run returns an entry whose `status` is `damaged` and whose `error` says why. Only a
        storage error raises.
        """
        run_id = run_id or self._run_id_from_parent(run_dir)
        meta_uri = run_dir.join("run.json")
        segment_paths = self.list_run_segment_paths(run_dir)
        raw = self._read_run_json(meta_uri) if self._fs.exists(meta_uri) else None
        return self._entry_for(
            product=product,
            run_id=run_id,
            run_dir=run_dir,
            run_uri=run_uri,
            raw=raw,
            segment_paths=segment_paths,
            keep_recorded_run_id=True,
        )

    def list_run_entries(self, product: str) -> list[dict[str, Any]]:
        """Discover all run entries for a product by scanning the runs/ directory.

        A missing runs/ lists as no runs. A listing or read error raises
        ControlPlaneCorruptionError, so it never reads as "no runs".
        """
        control_path, control_uri = self._resolver(product)
        runs_dir = control_path.join(RUNS_DIRNAME)
        if not self._fs.exists(runs_dir):
            return []
        try:
            entries = self._fs.ls(runs_dir, detail=False)
        except FileNotFoundError:
            return []
        except Exception as exc:
            record_wal_corruption()
            msg = f"Failed to list run entries at {runs_dir.to_str()}: {exc}"
            self.log.error(msg)
            raise ControlPlaneCorruptionError(msg) from exc
        run_entries: list[dict[str, Any]] = []
        for entry in entries:
            run_dir = self._entry_to_uri(entry, runs_dir)
            run_id = self._run_id_from_dir(run_dir, runs_dir)
            run_uri = control_uri.join(
                RUNS_DIRNAME,
                run_id,
            ).to_str()
            try:
                payload = self.read_run_entry(
                    product=product,
                    run_dir=run_dir,
                    run_uri=run_uri,
                    run_id=run_id,
                )
            except Exception as exc:
                record_wal_corruption()
                msg = f"Failed to read run metadata for {run_dir.to_str()}: {exc}"
                self.log.error(msg)
                raise ControlPlaneCorruptionError(msg) from exc
            if payload is not None:
                run_entries.append(payload)
        return run_entries

    def scan_run_entries(self, product: str) -> tuple[list[dict[str, Any]], list[tuple[str, str]]]:
        """Read every run entry from fresh listings, for an admission that must fail closed.

        Lists runs/ and each run directory with the driver's listing cache bypassed. A failed
        runs/ listing raises; an absent runs/ lists as no runs. A run directory that cannot
        be listed, or whose run.json cannot be fetched, is returned as `(run_id, error)`.
        Each run is judged as `read_run_entry` judges it, so a damaged run is an entry.

        Returns:
            The run entries, and the runs that storage could not read.
        """
        control_path, control_uri = self._resolver(product)
        runs_dir = control_path.join(RUNS_DIRNAME)
        try:
            listed = self._fs.ls(runs_dir, detail=False, refresh=True)
        except FileNotFoundError:
            return [], []
        entries: list[dict[str, Any]] = []
        unreadable: list[tuple[str, str]] = []
        for item in listed:
            run_dir = self._entry_to_uri(item, runs_dir)
            run_id = self._run_id_from_dir(run_dir, runs_dir)
            run_uri = control_uri.join(RUNS_DIRNAME, run_id).to_str()
            try:
                names = [
                    self._entry_to_uri(child, run_dir)
                    for child in self._fs.ls(run_dir, detail=False, refresh=True)
                ]
            except Exception as exc:
                unreadable.append((run_id, f"run directory not listed: {exc}"))
                continue
            segment_paths = sorted(
                (path for path in names if path.path.endswith(".jsonl")), key=lambda p: p.to_str()
            )
            raw: bytes | None = None
            if any(path.path.rstrip("/").rsplit("/", 1)[-1] == "run.json" for path in names):
                try:
                    raw = self._read_run_json(run_dir.join("run.json"))
                except Exception as exc:
                    unreadable.append((run_id, f"run.json not read: {exc}"))
                    continue
            entry = self._entry_for(
                product=product,
                run_id=run_id,
                run_dir=run_dir,
                run_uri=run_uri,
                raw=raw,
                segment_paths=segment_paths,
                keep_recorded_run_id=False,
            )
            if entry is not None:
                entries.append(entry)
        return entries, unreadable

    def read_run_segment(
        self,
        *,
        path: StorageUri,
        product: str,
        run_id: str,
        allow_torn_tail: bool,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Parse a single WAL segment file, returning (events, recovered_tail).

        If allow_torn_tail is True and the last line is incomplete (no trailing
        newline), it's silently discarded as a torn write. recovered_tail=True
        indicates this happened. Any other line that does not parse raises
        ControlPlaneCorruptionError.
        """
        parsed = self._parse_segment(
            path=path, product=product, run_id=run_id, allow_torn_tail=allow_torn_tail
        )
        if parsed.damage is not None:
            raise ControlPlaneCorruptionError(self._corruption(parsed.damage))
        return parsed.events, parsed.torn_tail

    def _parse_segment(
        self, *, path: StorageUri, product: str, run_id: str, allow_torn_tail: bool
    ) -> SegmentParse:
        """Read one segment's bytes and parse them; a read error raises ControlPlaneCorruptionError.

        Bytes that do not decode are segment damage, judged by `parse_run_segment`.
        """
        try:
            with self._fs.open(path, "rb") as handle:
                payload = handle.read()
        except Exception as exc:
            msg = self._corruption(f"Failed to read WAL segment {path.to_str()}: {exc}")
            raise ControlPlaneCorruptionError(msg) from exc
        parsed = parse_run_segment(
            bytes(payload),
            location=path.to_str(),
            allow_torn_tail=allow_torn_tail,
            schema_version=SCHEMA_VERSION,
        )
        if parsed.torn_tail:
            self.log.warning(
                "Recovered torn WAL tail for product=%s run=%s segment=%s",
                product,
                run_id,
                path.to_str(),
            )
            record_wal_torn_tail_recovery()
        return parsed

    def _corruption(self, msg: str) -> str:
        """Count and log one corruption finding; return its message."""
        record_wal_corruption()
        self.log.error(msg)
        return msg

    def read_run_events(self, product: str, run_entry: dict[str, Any]) -> list[dict[str, Any]]:
        """Read all events for a run across all segments, handling torn tails.

        Segments are read in sorted order; `RunSegmentJudge` holds the torn-tail rules.
        Damage and storage errors raise ControlPlaneCorruptionError.
        """
        events, damage = self._replay_run(product, run_entry)
        if damage is not None:
            raise ControlPlaneCorruptionError(damage)
        return events

    def segment_damage(self, product: str, run_entry: dict[str, Any]) -> str | None:
        """Read every segment of a run; return the damage message, or None when they parse.

        Raises:
            ControlPlaneCorruptionError: A segment cannot be listed or read.
        """
        return self._replay_run(product, run_entry)[1]

    def _replay_run(
        self, product: str, run_entry: dict[str, Any]
    ) -> tuple[list[dict[str, Any]], str | None]:
        """Return a run's events and the damage message of its segments, or None."""
        run_dir = StorageUri.parse(str(run_entry["run_dir"]))
        run_id = str(run_entry.get("run_id", "unknown"))
        try:
            entries = self._fs.ls(run_dir, detail=False)
        except Exception as exc:
            msg = self._corruption(f"Failed to list WAL segments for run {run_id}: {exc}")
            raise ControlPlaneCorruptionError(msg) from exc

        segment_paths = [self._entry_to_uri(item, run_dir) for item in entries]
        event_paths = sorted(
            (path for path in segment_paths if path.path.endswith(".jsonl")),
            key=lambda p: p.to_str(),
        )
        judge = RunSegmentJudge(
            run_id=run_id,
            terminal=is_terminal_status(run_entry.get("status")),
            terminal_event_types=_TERMINAL_EVENT_TYPES,
        )
        events: list[dict[str, Any]] = []
        for path in event_paths:
            parsed = self._parse_segment(
                path=path, product=product, run_id=run_id, allow_torn_tail=True
            )
            damage = judge.add(parsed)
            if damage is not None:
                return events, self._corruption(damage)
            events.extend(parsed.events)
        damage = judge.finish()
        return events, (self._corruption(damage) if damage is not None else None)
