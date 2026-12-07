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

"""Control-plane serialization codec for Firecube .tgm archives.

Serializes .firecube/ state into a numpy uint8 array for embedding in .tgm
archives, and deserializes/restores it on the restore path.
"""

from __future__ import annotations

import contextlib
import json
import logging
from collections import defaultdict
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import numpy as np

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager

_log = logging.getLogger(__name__)


def serialize_controlplane(
    manager: ChunkManager,
    product: str,
    *,
    group: str | None = None,
) -> tuple[dict[str, Any], np.ndarray]:
    """Serialize control-plane state for a product into a uint8 numpy array.

    When *group* is specified only spans for that group are included.
    Claims (write locks) are always included in full — they have no group field.
    Released claims are left out. Run records are included only for runs referenced
    by the result set, ordered by `ledger_number`, then by `completed_at` and run id.

    Returns:
        ``(descriptor_dict, uint8_array)`` suitable for ``TensogramFile.append()``.

    Raises:
        OSError: The claims directory cannot be listed.
        ControlPlaneCorruptionError: A claim record cannot be read or parsed.
    """
    spans = manager.list_spans(product=product, chunk_type="span", group=group)

    span_records: list[dict[str, Any]] = []
    run_ids_seen: set[str] = set()
    for chunk in spans:
        span_meta = chunk.meta or {}
        run_id = span_meta.get("run_id")
        if run_id:
            run_ids_seen.add(run_id)
        span_records.append(
            {
                "key": chunk.key,
                "type": chunk.chunk_type,
                "status": chunk.status,
                "meta": span_meta,
                "record": chunk.record or {},
            }
        )

    # The restore replays in this order: ledger number, then the order the upgrade numbers runs.
    runs = sorted(
        manager.list_runs(product=product),
        key=lambda run: (
            run.ledger_number is None,
            run.ledger_number or 0,
            run.completed_at is None,
            run.completed_at or 0.0,
            run.run_id,
        ),
    )
    run_records: list[dict[str, Any]] = []
    for run in runs:
        if run_ids_seen and run.run_id not in run_ids_seen:
            continue
        run_records.append(
            {
                "run_id": run.run_id,
                "status": run.status,
                "started_at": run.started_at,
                "updated_at": run.updated_at,
                "completed_at": run.completed_at,
                "events": run.events,
                "parts": run.parts,
                "product": run.product,
                "ledger_number": run.ledger_number,
            }
        )

    # A listing error propagates: an archive must not record "no claims" for a failed read.
    claim_records: list[dict[str, Any]] = [
        {
            "domain": claim.domain,
            "owner_id": claim.owner_id,
            "acquired_at": claim.acquired_at,
        }
        for claim in manager.held_claims(product=product)
    ]

    state: dict[str, Any] = {
        "schema_version": "v1",
        "product": product,
        "group_filter": group,
        "spans": span_records,
        "runs": run_records,
        "claims": claim_records,
    }

    data_bytes = json.dumps(state).encode("utf-8")
    arr = np.frombuffer(data_bytes, dtype=np.uint8).copy()
    descriptor: dict[str, Any] = {
        "type": "ntensor",
        "shape": [len(arr)],
        "dtype": "uint8",
        "compression": "none",
    }
    return descriptor, arr


def deserialize_controlplane(data: np.ndarray) -> dict[str, Any]:
    """Deserialize a control-plane uint8 array back into a state dict."""
    data_bytes = data.astype(np.uint8).tobytes()
    return json.loads(data_bytes.decode("utf-8"))


def replay_order(
    spans_by_run: Mapping[str, object], runs_by_id: Mapping[str, Mapping[str, Any]]
) -> list[str]:
    """Return the ids of the runs with spans in the order a restore replays them.

    A run the archive records with an integer `ledger_number` sorts by it, before every
    other run. The others sort by `completed_at`, unknown last, then by run id.
    """

    def key(run_id: str) -> tuple[int, float, str]:
        info = runs_by_id.get(run_id, {})
        number = info.get("ledger_number")
        if isinstance(number, int) and not isinstance(number, bool):
            return 0, float(number), run_id
        completed = info.get("completed_at")
        if isinstance(completed, int | float) and not isinstance(completed, bool):
            return 1, float(completed), run_id
        return 2, 0.0, run_id

    return sorted(spans_by_run, key=key)


_ARCHIVED_TIMES = ("started_at", "updated_at", "completed_at")


def _keep_archived_times(
    fs: Any, control_uri: Any, run_id: str, attempt: str, run_info: Mapping[str, Any]
) -> None:
    """Give the replayed attempt's `run.json` the times the archive records for the run.

    The record is rewritten by compare-and-swap while it names `attempt`; the ledger entry
    decides the run, so a rewrite that does not land only warns. A storage error propagates.
    """
    from firecube.core.controlplane._ledger import rewrite_attempt_record

    times = {
        name: float(value)
        for name in _ARCHIVED_TIMES
        if isinstance(value := run_info.get(name), int | float) and not isinstance(value, bool)
    }
    if not times:
        return
    run_meta = control_uri.join("runs", run_id, "run.json")
    if not rewrite_attempt_record(
        fs, run_meta, run_id=run_id, attempt=attempt, change=lambda payload: {**payload, **times}
    ):
        _log.warning("The run record of %s keeps the time of its replay", run_id)


def restore_controlplane(
    state: dict[str, Any],
    target_path: str,
    *,
    storage_config: Any | None = None,
) -> None:
    """Write .firecube/ control-plane state to a target path.

    Replays run and span records as WAL events under ``<target_path>/.firecube/``, one run
    after another, in `replay_order`. On a store of layout ``ledger-v1``, or a fresh one,
    which then gets it, each run is a new attempt that numbers its ledger entry: a run the
    archive records complete, failed or abandoned ends so, any other ends abandoned. Its
    `run.json` then takes the archived `started_at`, `updated_at` and `completed_at`. On a
    store written before the ledger, ``RunEventWriter`` writes runs of that layout.

    This is best-effort: individual run failures are logged as warnings
    and do not prevent other runs from being restored.

    Args:
        state: Deserialized control-plane state dict from
            ``deserialize_controlplane()``.
        target_path: Root path of the zarr store to restore ``.firecube/`` into.
        storage_config: Optional ``StorageConfig`` used to wire the underlying
            filesystem with the configured endpoint and credentials. When
            ``None``, ambient defaults apply — required for remote
            ``target_path`` values such as ``s3://...``.

    Raises:
        ValueError: The target's ``schema.json`` names a layout this release does not write.
    """
    from firecube.core.controlplane._ledger import (
        LayoutMode,
        LedgerRunWriter,
        open_layout_for_writing,
    )
    from firecube.core.controlplane._run_state import RunState, classify_entry
    from firecube.core.controlplane.events import RunEventWriter
    from firecube.core.filesystem import StorageFilesystemFull, create_filesystem
    from firecube.core.product.identity import ProductIdentity
    from firecube.core.storage.binding import StorageBinding
    from firecube.core.storage.driver_config import StorageDriverConfig
    from firecube.core.storage.uri import StorageUri

    target_uri = (
        StorageUri.parse(target_path)
        if "://" in target_path
        else StorageUri.from_local_path(Path(target_path).resolve())
    )
    control_uri = target_uri.join(".firecube")
    driver = StorageDriverConfig.from_storage_config_or_default(storage_config)
    fs = cast(
        StorageFilesystemFull,
        create_filesystem(
            StorageBinding(
                identity=ProductIdentity.from_uri(target_uri, "zarr", product_name=target_path),
                driver=driver,
            )
        ),
    )

    product = state.get("product", "unknown")
    spans = state.get("spans", [])
    runs = state.get("runs", [])

    if not spans and not runs:
        _log.info("No control-plane records to restore for %s", product)
        return

    mode = open_layout_for_writing(fs, control_uri)
    if mode is LayoutMode.UNKNOWN:
        raise ValueError(
            f"The control plane of {target_path} names a layout this release does not write, "
            "so no run of the archive is restored into it"
        )
    spans_by_run: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for span in spans:
        run_id = span.get("meta", {}).get("run_id", "unknown")
        spans_by_run[run_id].append(span)

    runs_by_id = {r["run_id"]: r for r in runs}

    for run_id in replay_order(spans_by_run, runs_by_id):
        run_info = runs_by_id.get(run_id, {})
        # The classifier reads the archived status; a run without a valid one stays damaged.
        record = classify_entry(run_info)
        writer: RunEventWriter | None = None
        ended: str | None = None
        try:
            if mode is LayoutMode.LEDGER:
                writer = LedgerRunWriter(
                    fs=fs, control_uri=control_uri, product=product, run_id=run_id
                )
            else:
                writer = RunEventWriter(
                    fs=fs,
                    control_uri=control_uri,
                    product=product,
                    run_id=run_id,
                    resume_meta=run_info if run_info else None,
                )
            for span in spans_by_run[run_id]:
                writer.append(
                    event_type="span_recorded",
                    record=span.get("record", {}),
                    meta=span.get("meta", {}),
                )
            status = record.state.value
            if mode is LayoutMode.LEDGER and not record.is_terminal:
                # No process runs the archived attempt: it ends, so no marker outlives the replay.
                status = RunState.ABANDONED.value
            writer.finalize(status=status, error=record.reason if record.is_damaged else None)
            if isinstance(writer, LedgerRunWriter):
                ended = writer.attempt
        except Exception as exc:
            _log.warning(
                "Could not restore WAL events for run %s in %s: %s",
                run_id,
                product,
                exc,
            )
        finally:
            if writer is not None:
                with contextlib.suppress(Exception):
                    writer.close()
        if ended is not None:
            _keep_archived_times(fs, control_uri, run_id, ended, run_info)

    _log.info(
        "Restored .firecube/ state for %s: %d spans across %d runs",
        product,
        len(spans),
        len(runs_by_id),
    )
