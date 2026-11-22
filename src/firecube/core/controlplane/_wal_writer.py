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

"""WAL write collaborator for `ManifestRepository`."""

from __future__ import annotations

import time
import uuid
from collections.abc import Mapping
from typing import Any, Final

from firecube.core.controlplane import types
from firecube.core.controlplane._run_state import (
    RunState,
    classify_entry,
    describe_damage,
    is_terminal_status,
)
from firecube.core.controlplane.events import ConsolidatedTimeCoord, RunEventWriter
from firecube.core.controlplane.repo_utils import parse_pod_run_id_slot
from firecube.core.controlplane.types import (
    EVENT_INDEX_ENSURED,
    EVENT_SLOT_INDEX_MODEL_RECORDED,
    EVENT_SLOT_INDEX_MODEL_VERIFIED,
    MAINTENANCE_KIND,
    MAINTENANCE_OPS,
    SCHEMA_VERSION,
    STATE_DELETED_BY_FIRECUBE,
    IndexEnsuredEvent,
    RunAlreadyTerminalError,
    SpanCoverage,
    build_span_entry,
)
from firecube.core.errors import ControlPlaneCorruptionError, ManifestError, Message
from firecube.core.storage.uri import StorageUri

# The run event that records each terminal state.
_TERMINAL_EVENTS: Final[Mapping[RunState, str]] = {
    RunState.COMPLETE: types.EVENT_RUN_COMPLETED,
    RunState.FAILED: types.EVENT_RUN_FAILED,
    RunState.ABANDONED: types.EVENT_RUN_ABANDONED,
}


class ManifestWalWriter:
    """Append run, span, maintenance, and replacement events to the WAL."""

    def __init__(self, repo: Any) -> None:
        self._repo = repo
        # The terminal status this writer last recorded per (product, run id).
        self._ended: dict[tuple[str, str], str] = {}

    def record_run_started(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        size: int,
        meta: dict[str, Any],
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> None:
        record = self._build_run_record(
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            status="started",
            size=size,
            meta=meta,
            slot_range=slot_range,
            slot_group=slot_group,
        )
        self._writer(product, run_id, slot_range=slot_range, slot_group=slot_group).append(
            types.EVENT_RUN_STARTED,
            record,
            meta=record.get("meta") or {},
            flush=True,
        )

    def record_run_terminal(
        self,
        *,
        product: str,
        run_id: str,
        output_path: str,
        output_format: str,
        size: int,
        meta: dict[str, Any],
        status: str,
        error: str | None = None,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
        refuse_ended: bool = True,
    ) -> None:
        """Record a terminal run state and finalize the run's writer.

        With `refuse_ended`, it reads run.json again first and raises RunAlreadyTerminalError
        when another process ended the run; nothing is written. See `_refuse_terminal_run`.
        """
        if not is_terminal_status(status):
            raise ManifestError(f"Unsupported terminal run status: {status}")
        if refuse_ended:
            self._refuse_terminal_run(product=product, run_id=run_id)
        record = self._build_run_record(
            run_id=run_id,
            output_path=output_path,
            output_format=output_format,
            status=status,
            size=size,
            meta=meta,
            error=error,
            slot_range=slot_range,
            slot_group=slot_group,
        )
        event_type = _TERMINAL_EVENTS[RunState(status)]
        writer = self._writer(
            product,
            run_id,
            resume_existing=True,
            slot_range=slot_range,
            slot_group=slot_group,
        )
        writer.append(event_type, record, meta=record.get("meta") or {}, flush=True)
        writer.finalize(
            status=status,
            error=error,
            timestamps_skipped=int(meta.get("timestamps_skipped", 0) or 0),
        )
        self._repo._writers.pop((product, run_id), None)
        self._ended[(product, run_id)] = status

    def record_run_started_with_replacement(
        self,
        *,
        product: str,
        run_id: str,
        replaces: list[str],
    ) -> None:
        record = {
            "replaces": list(replaces),
            "schema_version": SCHEMA_VERSION,
        }
        self._writer(product, run_id, resume_existing=True).append(
            types.EVENT_RUN_STARTED_WITH_REPLACEMENT,
            record,
            meta={},
            flush=True,
        )

    def record_maintenance_started(
        self,
        *,
        product: str,
        run_id: str,
        op: str,
        scope_meta: dict[str, Any] | None = None,
    ) -> None:
        self._validate_maintenance_op(op)
        record = self._build_maintenance_record(
            run_id=run_id,
            op=op,
            status="started",
            scope_meta=scope_meta or {},
        )
        self._writer(product, run_id).append(
            types.EVENT_MAINTENANCE_STARTED,
            record,
            meta=record.get("meta") or {},
            flush=True,
        )

    def record_maintenance_completed(
        self,
        *,
        product: str,
        run_id: str,
        op: str,
        scope_meta: dict[str, Any] | None = None,
    ) -> None:
        self._validate_maintenance_op(op)
        self._refuse_terminal_run(product=product, run_id=run_id)
        record = self._build_maintenance_record(
            run_id=run_id,
            op=op,
            status="complete",
            scope_meta=scope_meta or {},
        )
        writer = self._writer(product, run_id, resume_existing=True)
        writer.append(
            types.EVENT_MAINTENANCE_COMPLETED,
            record,
            meta=record.get("meta") or {},
            flush=True,
        )
        writer.finalize(status="complete")
        self._repo._writers.pop((product, run_id), None)
        self._ended[(product, run_id)] = "complete"

    def record_maintenance_failed(
        self,
        *,
        product: str,
        run_id: str,
        op: str,
        scope_meta: dict[str, Any] | None = None,
        error: str,
    ) -> None:
        self._validate_maintenance_op(op)
        self._refuse_terminal_run(product=product, run_id=run_id)
        record = self._build_maintenance_record(
            run_id=run_id,
            op=op,
            status="failed",
            scope_meta=scope_meta or {},
            error=error,
        )
        writer = self._writer(product, run_id, resume_existing=True)
        writer.append(
            types.EVENT_MAINTENANCE_FAILED,
            record,
            meta=record.get("meta") or {},
            flush=True,
        )
        writer.finalize(status="failed", error=error)
        self._repo._writers.pop((product, run_id), None)
        self._ended[(product, run_id)] = "failed"

    def record_replacement_committed(
        self,
        *,
        product: str,
        run_id: str,
        replacing_run_id: str,
        replaced_span_keys: list[str],
    ) -> None:
        try:
            run_entry = self._repo._get_run_entry(product=product, run_id=run_id)
        except ControlPlaneCorruptionError:
            raise  # storage could not read the run: the commit cannot be checked for a repeat
        except ManifestError:
            run_entry = None  # no run recorded yet

        if run_entry is not None:
            for event in self._repo._read_run_events(product, run_entry):
                if str(event.get("event_type", "")) != types.EVENT_REPLACEMENT_COMMITTED:
                    continue
                record = dict(event.get("record") or {})
                if str(record.get("replacing_run_id", "") or "") == replacing_run_id:
                    return

        record = {
            "replacing_run_id": replacing_run_id,
            "replaced_span_keys": list(replaced_span_keys),
            "schema_version": SCHEMA_VERSION,
        }
        self._writer(product, run_id, resume_existing=True).append(
            types.EVENT_REPLACEMENT_COMMITTED,
            record,
            meta={},
            flush=True,
        )

    def record_span_event(
        self,
        *,
        product: str,
        run_id: str,
        batch_id: str,
        group: str,
        status: str,
        reason: str | None = None,
        coverage: SpanCoverage | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        arrays = coverage.arrays if coverage else []
        ranges = coverage.time_index_ranges if coverage and coverage.time_index_ranges else []
        aligned = coverage.aligned if coverage else True
        state_array = coverage.state_array if coverage else None
        state_deleted_value = (
            coverage.state_deleted_value if coverage else STATE_DELETED_BY_FIRECUBE
        )
        region_spec = coverage.region_spec if coverage else None
        write_strategy = coverage.write_strategy if coverage else None
        time_dim_name = coverage.time_dim_name if coverage else None
        chunk_len_used = coverage.chunk_len_used if coverage else None
        record = build_span_entry(
            run_id=run_id,
            batch_id=batch_id,
            group=group,
            meta=meta or {},
            arrays=arrays,
            time_index_ranges=ranges,
            status=status,
            reason=reason,
            aligned=aligned,
            state_array=state_array,
            state_deleted_value=state_deleted_value,
            region_spec=region_spec,
            write_strategy=write_strategy,
            time_dim_name=time_dim_name,
            chunk_len_used=chunk_len_used,
        )
        event_type = {
            "active": types.EVENT_SPAN_COMMITTED,
            "failed": types.EVENT_SPAN_FAILED,
            "skipped": types.EVENT_SPAN_NOOP,
            "noop": types.EVENT_SPAN_NOOP,
            "replaced": types.EVENT_RECORD_REPLACED,
        }.get(status, types.EVENT_RECORD_UPSERT)
        self._writer(product, run_id, resume_existing=True).append(
            event_type,
            record,
            meta=record.get("meta") or {},
            flush=False,
        )

    def record_schema_verification_event(
        self,
        *,
        product: str,
        run_id: str,
        group: str,
        plugin: str,
        schema_hash: str,
        verified_at: str,
        expected_time_count: int,
        meta: dict[str, Any] | None = None,
    ) -> None:
        event_meta = meta or {}
        record = {
            "key": f"{run_id}:schema_verification:{group}",
            "type": types.EVENT_SCHEMA_VERIFICATION,
            "run_id": run_id,
            "group": group,
            "plugin": plugin,
            "schema_hash": schema_hash,
            "verified_at": verified_at,
            "expected_time_count": expected_time_count,
            "meta": event_meta,
        }
        self._writer(product, run_id, resume_existing=True).append(
            types.EVENT_SCHEMA_VERIFICATION,
            record,
            meta=event_meta,
            flush=False,
        )

    def record_index_ensured_event(self, event: IndexEnsuredEvent) -> None:
        record = event.to_dict()
        self._writer(event.product, event.run_id, resume_existing=True).append(
            EVENT_INDEX_ENSURED,
            record,
            meta={},
            flush=False,
        )

    def record_time_coord_consolidation(
        self, *, product: str, event: ConsolidatedTimeCoord
    ) -> None:
        self._writer(product, event.run_id, resume_existing=True).append(
            types.EVENT_CONSOLIDATED_TIME_COORD,
            event.to_dict(),
            meta={"kind": event.kind},
            flush=True,
        )
        self._writer(product, event.run_id, resume_existing=True).finalize(status="complete")
        self._repo._writers.pop((product, event.run_id), None)
        self._ended[(product, event.run_id)] = "complete"

    def record_slot_index_model_event(
        self,
        *,
        product: str,
        run_id: str,
        event_type: str,
        identity_hash: str,
        model_name: str,
        group: str | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        if event_type not in (
            EVENT_SLOT_INDEX_MODEL_RECORDED,
            EVENT_SLOT_INDEX_MODEL_VERIFIED,
        ):
            raise ValueError(
                f"event_type must be one of {EVENT_SLOT_INDEX_MODEL_RECORDED!r} or "
                f"{EVENT_SLOT_INDEX_MODEL_VERIFIED!r}, got {event_type!r}"
            )
        record: dict[str, Any] = {
            "identity_hash": identity_hash,
            "model_name": model_name,
        }
        if group is not None:
            record["group"] = group
        self._writer(product, run_id, resume_existing=True).append(
            event_type,
            record,
            meta=meta or {},
            flush=False,
        )

    def abandon_run(
        self,
        *,
        product: str,
        run_id: str,
        reason: str,
        meta: dict[str, Any] | None = None,
        refuse_damaged: bool = True,
    ) -> dict[str, Any]:
        """Record a started or damaged run as abandoned; a terminal run keeps its status.

        A run whose run.json records a terminal status is damaged, and abandoned, when its
        segments do not parse. A damaged run gets a fresh run.json recording `abandoned`.
        With `refuse_damaged`, a damaged run keeps its bytes and returns status `damaged`.
        """
        info, run_entry = self._repo._read_run(product=product, run_id=run_id)
        if info.is_terminal or (refuse_damaged and info.is_damaged):
            self._repo.log.debug(
                "run %s for %s is terminal or refused as damaged (status=%s), skipping abandon",
                run_id,
                product,
                info.status,
            )
            return {"product": product, "run_id": run_id, "status": info.status, "abandoned": False}

        terminal_meta = dict(meta or {})
        terminal_meta.setdefault("operation", "abandon_run")
        terminal_meta.setdefault("reason", reason)
        # The abandon read the run above and a damaged run must be abandonable, so its own
        # write does not read the record again.
        self.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=str(
                run_entry.get("output_path")
                or run_entry.get("run_uri")
                or self._repo.get_product_root_uri(product)
            ),
            output_format=str(run_entry.get("output_format") or "control"),
            size=classify_entry(run_entry).size,
            meta=terminal_meta,
            status=RunState.ABANDONED.value,
            error=reason,
            refuse_ended=False,
        )
        return {
            "product": product,
            "run_id": run_id,
            "status": RunState.ABANDONED.value,
            "abandoned": True,
        }

    def mark_chunks_replaced(
        self,
        chunk_keys: list[str],
        product: str,
        replacement_timestamp: float,
        *,
        meta_updates_by_key: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        active_by_key = {
            chunk.key: chunk
            for chunk in self._repo.list_chunks(product=product, include_replaced=False)
            if chunk.is_active
        }
        if not active_by_key:
            return {"marked_count": 0}
        run_id = f"maintenance-{uuid.uuid4().hex}"
        self._repo.record_run_started(
            product=product,
            run_id=run_id,
            output_path=self._repo.get_product_root_uri(product),
            output_format="control",
            size=0,
            meta={"plugin": "firecube.chunks", "operation": "replace"},
        )
        count = 0
        for key in set(chunk_keys):
            chunk = active_by_key.get(key)
            if not chunk:
                continue
            record = dict(chunk.record or {})
            record["status"] = "replaced"
            record["replaced_at"] = float(replacement_timestamp)
            record["timestamp"] = float(replacement_timestamp)
            meta_update = (meta_updates_by_key or {}).get(key)
            if meta_update:
                raw_meta = record.get("meta")
                merged_meta = dict(raw_meta) if isinstance(raw_meta, dict) else {}
                merged_meta.update(meta_update)
                record["meta"] = merged_meta
            self._writer(product, run_id).append(
                types.EVENT_RECORD_REPLACED,
                record,
                meta=record.get("meta") or {},
                flush=False,
            )
            count += 1
        self._repo.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=self._repo.get_product_root_uri(product),
            output_format="control",
            size=0,
            meta={"plugin": "firecube.chunks", "operation": "replace"},
            status="complete",
        )
        return {"marked_count": count}

    def remove_from_manifest(self, chunks_to_remove: list[Any]) -> tuple[int, int]:
        if not chunks_to_remove:
            return 0, 0
        product = chunks_to_remove[0].product
        marker_timestamp = time.time()
        chunk_keys = [chunk.key for chunk in chunks_to_remove]
        result = self.mark_chunks_replaced(chunk_keys, product, marker_timestamp)
        removed_size = sum(int(chunk.size or 0) for chunk in chunks_to_remove)
        return result.get("marked_count", 0), removed_size

    def _writer(
        self,
        product: str,
        run_id: str,
        *,
        resume_existing: bool = False,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> RunEventWriter:
        self._repo._ensure_product_control_root(product)
        key = (product, run_id)
        writer = self._repo._writers.get(key)
        if writer is not None:
            return writer

        if self._repo._resolver is None:
            raise ManifestError("Repository not bound — call bind() first")
        if self._repo._fs is None:
            raise ManifestError("Repository not bound — call bind() first")
        control_path_uri, control_uri = self._repo._resolver(product)
        resume_meta = None
        if resume_existing:
            resume_meta = self._resume_meta_for_run(
                product=product,
                run_id=run_id,
                control_path=control_path_uri,
                control_uri=control_uri,
            )
        writer = RunEventWriter(
            fs=self._repo._fs,
            control_uri=control_path_uri,
            product=product,
            run_id=run_id,
            resume_meta=resume_meta,
            run_stale_threshold_s=self._repo.run_stale_threshold_s,
            slot_range=slot_range,
            slot_group=slot_group,
            # The one start path: a store this version has not marked is upgraded first.
            before_start=lambda: self._repo.ensure_store_marked(product),
        )
        self._repo._writers[key] = writer
        return writer

    def _resume_meta_for_run(
        self,
        *,
        product: str,
        run_id: str,
        control_path: StorageUri,
        control_uri: StorageUri,
    ) -> dict[str, Any] | None:
        run_dir = control_path.join(types.RUNS_DIRNAME, run_id)
        run_uri = control_uri.join(types.RUNS_DIRNAME, run_id).to_str()
        self._repo._ensure_bound()
        assert self._repo._wal_reader is not None
        resume_meta = self._repo._wal_reader.read_run_entry(
            product=product, run_dir=run_dir, run_uri=run_uri
        )
        if resume_meta is not None:
            slot_range = resume_meta.get("slot_range")
            slot_group = resume_meta.get("slot_group")
            if slot_range is None or slot_group is None:
                parsed_range, parsed_group = parse_pod_run_id_slot(run_id)
                if slot_range is None and parsed_range is not None:
                    resume_meta["slot_range"] = [parsed_range[0], parsed_range[1]]
                if slot_group is None and parsed_group is not None:
                    resume_meta["slot_group"] = parsed_group
        return resume_meta

    def _refuse_terminal_run(self, *, product: str, run_id: str) -> None:
        """Raise RunAlreadyTerminalError when run.json, read again, records a terminal status.

        The cached writer never sees another process's record, and its flush rewrites run.json.
        A terminal status this writer recorded itself passes, as does a run with no record at all.
        A refusal drops the cached writer and writes nothing.
        Raises ControlPlaneCorruptionError when the run is damaged, such as a run.json that is
        missing beside the run's event segments or that holds a non-numeric `updated_at`:
        its status cannot be trusted, so its cached writer must not flush.
        """
        try:
            entry = self._repo._get_run_entry(product=product, run_id=run_id)
        except ControlPlaneCorruptionError:
            self._repo._writers.pop((product, run_id), None)
            raise
        except ManifestError:
            return  # no run.json and no segments: no other process has ended this run
        record = classify_entry(entry)
        if record.is_damaged:
            self._repo._writers.pop((product, run_id), None)
            raise ControlPlaneCorruptionError(
                Message(
                    "The record of run {run_id} of {product} is damaged: {damage}, so this "
                    "process records no outcome for it.",
                    run_id=run_id,
                    product=product,
                    damage=describe_damage(record.reason),
                )
            )
        if not record.is_terminal or self._ended.get((product, run_id)) == record.state:
            return
        self._repo._writers.pop((product, run_id), None)
        if record.state is RunState.ABANDONED:
            message = Message(
                "Run {run_id} of {product} was abandoned by another process, so this process "
                "records no outcome for it.",
                run_id=run_id,
                product=product,
            )
        else:
            message = Message(
                "Run {run_id} of {product} was finished by another process and is recorded "
                "{status}, so this process records no outcome for it.",
                run_id=run_id,
                product=product,
                status=record.state.value,
            )
        raise RunAlreadyTerminalError(message)

    @staticmethod
    def _validate_maintenance_op(op: str) -> None:
        if op not in MAINTENANCE_OPS:
            raise ManifestError(
                f"Unsupported maintenance op: {op!r}. Allowed: {sorted(MAINTENANCE_OPS)}"
            )

    @staticmethod
    def _build_maintenance_record(
        *,
        run_id: str,
        op: str,
        status: str,
        scope_meta: dict[str, Any],
        error: str | None = None,
    ) -> dict[str, Any]:
        scope_payload = dict(scope_meta or {})
        meta_payload = {
            **scope_payload,
            "run_id": run_id,
            "kind": MAINTENANCE_KIND,
            "op": op,
        }
        maintenance_payload: dict[str, Any] = {
            "op": op,
            "kind": MAINTENANCE_KIND,
            "scope": scope_payload,
        }
        if error:
            maintenance_payload["error"] = error
        return {
            "key": f"run_{run_id}",
            "type": "run",
            "size": 0,
            "timestamp": time.time(),
            "status": status,
            "meta": meta_payload,
            "maintenance": maintenance_payload,
            "schema_version": SCHEMA_VERSION,
        }

    @staticmethod
    def _build_run_record(
        *,
        run_id: str,
        output_path: str,
        output_format: str,
        status: str,
        size: int,
        meta: dict[str, Any],
        error: str | None = None,
        slot_range: tuple[int, int] | None = None,
        slot_group: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "key": f"run_{run_id}",
            "type": "run",
            "size": int(size),
            "timestamp": time.time(),
            "status": status,
            "meta": {**dict(meta), "run_id": run_id},
            "run": {
                "output_path": output_path,
                "output_format": output_format,
            },
            "schema_version": SCHEMA_VERSION,
        }
        if error:
            payload["run"]["error"] = error
        if slot_range is not None:
            payload["slot_range"] = [int(slot_range[0]), int(slot_range[1])]
        if slot_group is not None:
            payload["slot_group"] = slot_group
        return payload
