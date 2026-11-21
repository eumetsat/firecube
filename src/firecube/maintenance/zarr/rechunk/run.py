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

"""Copy a Zarr product into a new Zarr product in another layout, as one recorded run.

`rechunk_product` reads a pinned source under its exclusive maintenance claim and
writes a fresh target: the payload first, then every metadata document, the root last.
The target is Zarr v3, or a Zarr v2 export whose documents `rechunk_v2` plans.
It then compares the whole target with the source bit for bit, checks the source
against its pin, and writes a completeness record last. The source is never
written. A journal in the target, written before the first payload write, lets an
interrupted run resume.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Final, Literal

from firecube.core.controlplane.types import MAINTENANCE_OP_ZARR_RECHUNK
from firecube.core.errors import ConfigurationError, Message, Param, ProductLabelMissingError
from firecube.core.storage.uri import StorageUri
from firecube.core.zarr.layout import LayoutProfile
from firecube.maintenance.zarr.rechunk.errors import RechunkRefusedError, RechunkResult, _text
from firecube.maintenance.zarr.rechunk.guarantee import (
    _guarantee,
    _require_complete_source,
    _require_pinned_documents,
)
from firecube.maintenance.zarr.rechunk.journal import (
    RECHUNK_RUN_PREFIX,
    _Journal,
    _journal_path,
    _recorded_pin,
    _target_state,
    _verified_record,
    _with_data,
    _write_journal,
)
from firecube.maintenance.zarr.rechunk.places import SCRATCH_SUFFIX, _refuse_places, _refuse_scratch
from firecube.maintenance.zarr.rechunk.plan import _plan, _report_plan
from firecube.maintenance.zarr.rechunk.publish import _apply
from firecube.maintenance.zarr.rechunk.workers import _Guard

if TYPE_CHECKING:
    from firecube.core.controlplane.claims import ClaimHandle
    from firecube.core.product.open import Product
    from firecube.ingestor.types.context import ExecutionParams
    from firecube.maintenance.zarr._journal import JournaledRun
    from firecube.maintenance.zarr.rechunk.guarantee import _Guarantee
    from firecube.maintenance.zarr.rechunk.journal import _TargetState
    from firecube.maintenance.zarr.rechunk.plan import _Planned

__all__ = [
    "rechunk_product",
]

_RUN_KIND: Final = MAINTENANCE_OP_ZARR_RECHUNK


def _ignore_line(line: str) -> None:
    """Discard a progress or warning line."""


def _refuse_execution(write_mode: str | None, execution: ExecutionParams | None) -> None:
    given = [
        Message("{name}", name=Param(name))
        for name, value in (("write_mode", write_mode), ("execution", execution))
        if value is not None
    ]
    if given:
        raise ConfigurationError(
            Message(
                "A Zarr rechunk takes no {given}: it writes through its own journaled run, "
                "not through an ingest write strategy.",
                given=Message.join(" and ", given),
            )
        )


def rechunk_product(
    product: Product,
    *,
    target: StorageUri | str,
    profile: LayoutProfile,
    memory_budget: int,
    workers: int = 4,
    product_name: str | None = None,
    scratch: StorageUri | str | None = None,
    dry_run: bool = False,
    write_mode: str | None = None,
    execution: ExecutionParams | None = None,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
) -> RechunkResult:
    """Copy a pinned Zarr product into a new Zarr product in the layout of *profile*.

    The run holds the exclusive maintenance claim of the source and of the target. It
    plans every target array and document, journals the plan in the target, then writes
    the payload, each unit by the one worker that owns it. It then writes every array
    document, every group document and the root, each consolidated image included. It
    compares the whole target with the source bit for bit, with the plan as the expected
    layout, and checks the source against its pin. It takes a snapshot of the
    target and writes the completeness record last. A failed check
    writes no record. An interrupted run resumes from its journal. Before the documents,
    the run deletes the write temporaries and staging files of planned keys that an
    interruption left in a local target.

    A profile in Zarr format 2 writes a v2 export: v2 documents only, a root
    ``.zmetadata``, and every chunk of an array whose v2 fill is null. Its
    completeness record holds ``zarr_format`` 2.

    Args:
        product: The source, from `open_product`. It must record its label and be pinned
            by its newest metadata snapshot with an inventory or by a pinned release; the
            pin whose snapshot was taken last wins.
        target: The URI of the new product; it must not exist, unless it holds an
            unfinished rechunk of the same source and layout, which the run resumes.
        profile: The target layout. Its format, 3 or 2, is the target's.
        memory_budget: Bytes the plan lets an array's copy hold: its target encode buffers
            and one decoded source chunk per worker. It is a plan figure, not a memory
            ceiling; source-side read buffers of the store library are not included.
        workers: Writer threads; target unit ``k`` of an array is written by worker ``k % workers``.
        product_name: The target's label; `None` keeps the source's label.
        scratch: Where a two-stage copy keeps its scratch arrays, outside every product
            and on the source's storage. `None` names the target URI followed by
            `SCRATCH_SUFFIX`. Each scratch array's objects are removed after its copy. The
            obstore driver removes no directory, so a local scratch keeps empty directories.
        dry_run: Plan and report; write nothing, take no claim, create no target.
        write_mode: Refuses any value: the rechunk takes no write mode.
        execution: Refuses any value: the rechunk builds no `ExecutionParams`.
        report: Receives progress and plan lines.
        warn: Receives each bookkeeping warning line, "Warning: " included.

    Returns:
        The outcome, the run, the source pin and the plan.

    Raises:
        ConfigurationError: `write_mode` or `execution` is given, the target lies inside
            the source or another product, holds the source, or uses other storage, or the
            scratch lies inside the source, the target or a product, holds the source, or
            is on other storage, or the source has no snapshot with an inventory and no
            pinned release. A local path is compared by its real path. A resume checks
            the scratch its journal names.
        LayoutRefusedError: The profile cannot be resolved or planned; a configuration error.
        CrosswalkRefusedError: A node of a v2 export cannot cross into v2, such as a
            NaN-payload or hex fill; a configuration error.
        ProductLabelMissingError: The source records no product label.
        RechunkRefusedError: The source changed since its pin, is an unverified rechunk
            target, or the target exists with another content.
        RechunkVerificationError: The target differs from the source, the source left
            its pin, or the target holds a write temporary or staging file that no
            planned unit or document owns.
            No completeness record is written.
        ClaimConflictError: Another owner holds an exclusive maintenance claim.
        ProductUnderMaintenanceError: The run lost a claim; its writers stopped.
    """
    from firecube.core.product.open import open_product

    _refuse_execution(write_mode, execution)
    if not isinstance(workers, int) or isinstance(workers, bool) or workers < 1:
        raise ConfigurationError(
            Message(
                "{workers} must be at least 1, got {value!r}.",
                workers=Param("workers"),
                value=workers,
            )
        )
    manager, label = product.manager, product.label
    source_uri = product.identity.product_uri
    target_uri = target if isinstance(target, StorageUri) else StorageUri.parse(target)
    driver = product.session.driver
    _refuse_places(source_uri, target_uri, driver)
    if manager.recorded_product_label() is None:
        raise ProductLabelMissingError(source_uri.to_str())
    scratch_uri = (
        StorageUri.parse(f"{target_uri.to_str().rstrip('/')}{SCRATCH_SUFFIX}")
        if scratch is None
        else scratch
        if isinstance(scratch, StorageUri)
        else StorageUri.parse(scratch)
    )
    _refuse_scratch(scratch_uri, source_uri, target_uri, driver)
    _require_complete_source(product)
    planned = _plan(
        product,
        manager.enumerate_metadata_documents(label),
        profile,
        memory_budget=memory_budget,
        workers=workers,
    )
    target_label = product_name or label
    with open_product(
        target_uri,
        format="zarr",
        driver=product.session.driver,
        product_name=target_label,
        require_label=False,
    ) as target_product:
        # A run that already copies this source resumes under the pin it recorded; a fresh copy takes the newest.
        guarantee = _guarantee(product, _recorded_pin(target_product, product, planned))
        report(
            f"source {source_uri.to_str()} at {guarantee.pin}"
            f"{f' (snapshot {guarantee.snapshot})' if guarantee.release else ''}, held by its "
            f"{guarantee.kind}; {len(planned.layout.arrays)} "
            f"arrays, layout {planned.layout.digest}; {workers} workers"
        )
        state = _target_state(target_product, product, guarantee, planned, warn)
        if dry_run:
            _report_plan(report, planned.plan)
            report(f"{state.describe()}; nothing is written")
            return _result("dry-run", None, target_product, guarantee, planned, state)
        return _run(
            product,
            target_product,
            guarantee=guarantee,
            planned=planned,
            scratch_uri=scratch_uri,
            report=report,
            warn=warn,
        )


def _result(
    outcome: Literal["rechunked", "already-complete", "dry-run"],
    run_id: str | None,
    target: Product,
    guarantee: _Guarantee,
    planned: _Planned,
    state: _TargetState | None = None,
    *,
    resumed_from: str | None = None,
    after_snapshot: str | None = None,
    record: str | None = None,
) -> RechunkResult:
    if outcome == "dry-run" and state is not None and state.pending is not None:
        resumed_from = state.pending[1].run_id
    return RechunkResult(
        outcome=outcome,
        run_id=run_id,
        target_uri=target.identity.product_uri.to_str(),
        product=target.label,
        source_release=guarantee.release,
        source_snapshot=guarantee.snapshot,
        guarantee=guarantee.kind,
        layout_digest=planned.layout.digest,
        plan=planned.plan,
        resumed_from=resumed_from,
        after_snapshot=after_snapshot,
        completeness_record=record,
    )


def _release_all(handles: Sequence[ClaimHandle], warn: Callable[[str], None]) -> None:
    for handle in reversed(handles):
        try:
            handle.release()
        except Exception as exc:
            warn(
                Message(
                    "Warning: claim {claim_domain} not released: {error}",
                    claim_domain=handle.info.domain,
                    error=_text(exc),
                )
            )


def _run(
    source: Product,
    target: Product,
    *,
    guarantee: _Guarantee,
    planned: _Planned,
    scratch_uri: StorageUri,
    report: Callable[[str], None],
    warn: Callable[[str], None],
) -> RechunkResult:
    """Admit both claims, journal, copy, publish, verify, record and complete one run."""
    first = _target_state(target, source, guarantee, planned, warn)
    pending = first.pending
    interrupted = pending is not None and first.kind == "resume" and _resumable_in_place(pending[0])
    if first.kind == "complete" or interrupted:
        assert pending is not None
        run_id = pending[1].run_id
    else:
        run_id = f"{RECHUNK_RUN_PREFIX}{uuid.uuid4()}"
    handles: list[ClaimHandle] = []
    try:
        handles.append(
            source.manager.acquire_exclusive_maintenance(product=source.label, run_id=run_id)
        )
        handles.append(
            target.manager.acquire_exclusive_maintenance(product=target.label, run_id=run_id)
        )
        # Another process may have written the target since the first read: decide again.
        again = _target_state(target, source, guarantee, planned, warn)
        before = None if pending is None else pending[1].run_id
        after = None if again.pending is None else again.pending[1].run_id
        if (again.kind, after) != (first.kind, before) and not (
            first.kind == "fresh" and again.kind == "fresh"
        ):
            raise RechunkRefusedError(
                Message(
                    "The output {target} changed while run {run_id} waited for its claims; "
                    "run the rechunk again.",
                    target=target.identity.product_uri.to_str(),
                    run_id=run_id,
                )
            )
        # The source may have changed while the claim was free.
        _require_pinned_documents(
            source.manager, source.label, guarantee, source.identity.product_uri.to_str()
        )
        guard = _Guard(
            (source.manager, source.label, handles[0]),
            (target.manager, target.label, handles[1]),
            run_id,
        )
        return _execute(
            source,
            target,
            guard=guard,
            run_id=run_id,
            state=again,
            interrupted=interrupted,
            guarantee=guarantee,
            planned=planned,
            scratch_uri=scratch_uri,
            report=report,
            warn=warn,
        )
    finally:
        _release_all(handles, warn)


def _resumable_in_place(run: JournaledRun) -> bool:
    """Whether the run is unfinished, so it resumes under its own id."""
    return not run.is_terminal


def _execute(
    source: Product,
    target: Product,
    *,
    guard: _Guard,
    run_id: str,
    state: _TargetState,
    interrupted: bool,
    guarantee: _Guarantee,
    planned: _Planned,
    scratch_uri: StorageUri,
    report: Callable[[str], None],
    warn: Callable[[str], None],
) -> RechunkResult:
    manager, label = target.manager, target.label
    pending = state.pending
    started = interrupted and pending is not None and pending[0].is_recorded
    scope_meta: dict[str, Any] = {
        "run_kind": _RUN_KIND,
        "journal": _journal_path(run_id),
        "source_uri": source.identity.product_uri.to_str(),
        "source_label": source.label,
        "source_release": guarantee.release,
        "source_snapshot": guarantee.snapshot,
        "guarantee": guarantee.kind,
        "layout_digest": planned.layout.digest,
    }

    def record_failure(error: str) -> None:
        nonlocal started
        try:
            if not started:
                manager.record_maintenance_started(
                    product=label,
                    run_id=run_id,
                    op=MAINTENANCE_OP_ZARR_RECHUNK,
                    scope_meta=scope_meta,
                )
                started = True
            manager.record_maintenance_failed(
                product=label,
                run_id=run_id,
                op=MAINTENANCE_OP_ZARR_RECHUNK,
                scope_meta=scope_meta,
                error=error,
            )
        except Exception as exc:
            warn(Message("Warning: rechunk failure not recorded: {error}", error=_text(exc)))

    if state.kind == "complete":
        assert pending is not None
        found = _verified_record(manager, label, planned.layout.digest)
        if found is not None:
            report(f"output {target.identity.product_uri.to_str()} already holds this copy")
            return _result(
                "already-complete",
                run_id,
                target,
                guarantee,
                planned,
                after_snapshot=found[1].get("after_snapshot"),
                record=_journal_path(found[0]),
            )
        raise RechunkRefusedError(
            Message(
                "The output {target} records rechunk run {run_id} complete, and its documents "
                "no longer match its completeness record.",
                target=target.identity.product_uri.to_str(),
                run_id=run_id,
            )
        )
    try:
        if pending is not None:
            journal = _with_data(manager, label, pending[1])
            if not interrupted:
                journal = replace(journal, run_id=run_id, resumed_from=pending[1].run_id)
                _write_journal(manager, label, journal)
            report(f"resuming the plan of rechunk run {pending[1].run_id}")
        else:
            journal = _Journal(
                run_id=run_id,
                resumed_from=None,
                source_uri=source.identity.product_uri.to_str(),
                source_label=source.label,
                source_format=planned.source.zarr_format,
                release=guarantee.release,
                snapshot=guarantee.snapshot,
                guarantee=guarantee.kind,
                inventory=guarantee.inventory_id,
                target_uri=target.identity.product_uri.to_str(),
                target_label=label,
                layout=planned.layout.to_json(),
                layout_digest=planned.layout.digest,
                plan=planned.plan.to_json(),
                workers=planned.plan.workers,
                memory_budget=planned.plan.memory_budget,
                scratch_uri=scratch_uri.to_str(),
                documents=planned.documents,
            )
            _report_plan(report, planned.plan)
            _write_journal(manager, label, journal)
        scope_meta.update(resumed_from=journal.resumed_from)
        if not started:
            manager.record_maintenance_started(
                product=label, run_id=run_id, op=MAINTENANCE_OP_ZARR_RECHUNK, scope_meta=scope_meta
            )
            started = True
        after_snapshot, record_path = _apply(
            source,
            target,
            guard=guard,
            journal=journal,
            guarantee=guarantee,
            planned=planned,
            scratch_uri=StorageUri.parse(journal.scratch_uri),
            report=report,
        )
        scope_meta.update(after_snapshot=after_snapshot, completeness_record=record_path)
        manager.record_maintenance_completed(
            product=label, run_id=run_id, op=MAINTENANCE_OP_ZARR_RECHUNK, scope_meta=scope_meta
        )
    except BaseException as exc:
        record_failure(str(exc) or type(exc).__name__)
        raise
    report(f"rechunked {source.label} into {target.identity.product_uri.to_str()} in run {run_id}")
    return _result(
        "rechunked",
        run_id,
        target,
        guarantee,
        planned,
        resumed_from=journal.resumed_from,
        after_snapshot=after_snapshot,
        record=record_path,
    )
