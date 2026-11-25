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

"""Apply one Zarr metadata revision to a product as a recorded maintenance run, or report
what a dry run would do.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from firecube.core.controlplane.types import MAINTENANCE_OP_ZARR_METADATA_REVISION
from firecube.core.errors import Message
from firecube.core.zarr.migration import (
    InstalledZarrMetadataRevision,
    StoreView,
    ZarrMetadataPlan,
    ZarrMetadataRevision,
)
from firecube.maintenance._run import MaintenanceRun
from firecube.maintenance.zarr._journal import _journal_path, _write_journal
from firecube.maintenance.zarr.metadata.apply import (
    _digests,
    _plan_states,
    apply_metadata_plan,
    open_metadata_target,
)
from firecube.maintenance.zarr.metadata.attributes import (
    ALLOWABLE_CLASSES,
    _refuse_classes,
    _report_classes,
    _verdicts,
)
from firecube.maintenance.zarr.metadata.documents import (
    OUTCOME_ADOPTED,
    _compose,
    _report_documents,
    _report_plan,
    node_views,
)
from firecube.maintenance.zarr.metadata.errors import (
    _ADOPT_COMMAND,
    MigrationPlanError,
    MigrationRefusedError,
)
from firecube.maintenance.zarr.metadata.installed import (
    _built_step,
    _check_preconditions,
    _current_release,
    _installed_step,
    _options_digest,
    _step_plan,
)
from firecube.maintenance.zarr.metadata.journal import (
    _RUN_PREFIX,
    _baseline,
    _history,
    _Journal,
    _journal_blobs,
    _journal_entries,
    _JournalEntry,
    _snapshot_documents,
)
from firecube.maintenance.zarr.metadata.resume import (
    _already_applied,
    _completed_upgrades,
    _prior_runs,
    _stamp_agreement,
)
from firecube.maintenance.zarr.metadata.revision_history import undone_revisions, written_digests
from firecube.maintenance.zarr.metadata.types import (
    AttributeVerdict,
    ZarrMetadataRevisionResult,
    _ignore_line,
)

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.product.open import Product
    from firecube.core.storage.session import StorageSession
    from firecube.maintenance.zarr._journal import JournaledRun


def _classified(
    step: ZarrMetadataRevision, view: StoreView, allow: Collection[str]
) -> tuple[ZarrMetadataPlan, tuple[AttributeVerdict, ...]]:
    """Plan the step and classify every attribute it sets or removes."""
    patches = _step_plan(step, view)
    descriptive = frozenset(step.descriptive_keys)
    return patches, _verdicts(patches, descriptive_keys=descriptive, allow=allow)


def apply_zarr_metadata_revision(
    product: Product,
    *,
    step_id: str,
    load_steps: Callable[[], Iterable[InstalledZarrMetadataRevision]],
    step_options: Mapping[str, Any] | None = None,
    allow: Collection[str] = (),
    dry_run: bool = False,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
) -> ZarrMetadataRevisionResult:
    """Apply one Zarr metadata revision to the product as a recorded maintenance run.

    The run holds the product's exclusive maintenance claim. It records its start, takes
    a coherent snapshot, plans against it and journals every planned document before the
    first write; a refused plan records the run failed. It then writes the documents, the root consolidated image last, and verifies
    the store. It takes no second snapshot: the journal holds the after bytes. It never
    creates a release. A real run refuses a store without a control
    plane and writes nothing; `adopt_product` gives it one first. A metadata revision
    whose latest completed run used the same distribution version and options, or
    recorded no options, is not applied again, also after a completed Zarr upgrade, unless
    a completed snapshot restore rewrote a key of that run to another value. An
    interrupted, unrecorded or failed run of it with the same options, or with none
    recorded, resumes from its journal.

    Args:
        product: The open product, from `open_product`.
        step_id: The id of the metadata revision to apply.
        load_steps: Returns the installed metadata revisions with their distributions
            and versions.
        step_options: The options the metadata revision is built with.
        allow: Attribute classes the run may change beyond descriptive ones:
            `"interpretation"`, `"unknown"`, or both.
        dry_run: Report the plan and the classes, and write nothing: no claim. On a store
            without a control plane, report first that a real run needs adoption.
        report: Receives progress and plan lines.
        warn: Receives each bookkeeping warning line, "Warning: " included.

    Returns:
        The outcome, the run, the before snapshot and the documents written.

    Raises:
        ValueError: `allow` names a class other than interpretation and unknown.
        StepIdentityError: The metadata revision is not installed, has no distribution,
            or ran before at another distribution version.
        StepPreconditionError: A metadata revision it depends on is not applied.
        AttributeClassError: The plan changes an attribute its class refuses.
        MetadataStateError: Planned documents hold a third state.
        MigrationPlanError: The metadata revision refuses its options, JSON cannot encode
            them, it fails to plan, or it plans a change the store cannot take.
        ExclusiveMaintenanceRefusedError: Another claim, or an unfinished or damaged run,
            blocks the run, also under a dry run; another owner took the claim during the run.
        ProductUnderMaintenanceError: The run lost its exclusive maintenance claim before
            a document write; later documents are not written.
        MigrationRefusedError: A real run finds the store without a control plane, and
            nothing is written; its runs changed while the run waited for its claim; or an
            unfinished or failed run of it used other options.
    """
    unknown = sorted(set(allow) - ALLOWABLE_CLASSES)
    if unknown:
        raise ValueError(f"allow takes 'interpretation' and 'unknown', not {unknown}")
    installed, distribution, version = _installed_step(load_steps, step_id)
    return _apply_step(
        product,
        step=_built_step(installed, step_options or {}),
        identity=(distribution, version),
        options_digest=_options_digest(step_id, step_options or {}),
        allow=frozenset(allow),
        dry_run=dry_run,
        ad_hoc=False,
        note=None,
        report=report,
        warn=warn,
    )


def _apply_step(
    product: Product,
    *,
    step: ZarrMetadataRevision,
    identity: tuple[str, str],
    options_digest: str,
    allow: Collection[str],
    dry_run: bool,
    ad_hoc: bool,
    note: str | None,
    report: Callable[[str], None],
    warn: Callable[[str], None],
) -> ZarrMetadataRevisionResult:
    """Decide from the product's runs whether the built step is applied, resumes or runs.

    An ad-hoc step has a generated id no earlier run carries, so it always starts a new run.
    """
    step_id = step.id
    label = product.label
    product_uri = product.identity.product_uri.to_str()
    manager = product.manager
    is_product = manager.has_control_plane(label)
    # A store without a control plane holds no run, so it has no history to read.
    history = _history(manager, label) if is_product else []
    applied, resume = None, None
    if is_product:
        applied, resume = _prior_runs(
            history,
            _digests(manager.enumerate_metadata_documents(label)),
            step_id,
            identity,
            options_digest,
            product_uri,
            upgrades=_completed_upgrades(manager, label),
            stamp_agreement=_stamp_agreement(manager, label),
            undone=() if ad_hoc else undone_revisions(manager, label, history),
        )
    # An interrupted run resumes under its own id, which admission never counts as blocking.
    # An unrecorded run resumes under its own id too, and its start is recorded then.
    interrupted = resume is not None and not resume[0].is_terminal
    run_id = (
        resume[1].run_id if interrupted and resume is not None else f"{_RUN_PREFIX}{uuid.uuid4()}"
    )
    run = MaintenanceRun(
        manager,
        product=label,
        op=MAINTENANCE_OP_ZARR_METADATA_REVISION,
        run_id=run_id,
        scope_meta=_scope_meta(
            run_id=run_id,
            step_id=step_id,
            identity=identity,
            options_digest=options_digest,
            resume=resume,
            allow=allow,
            ad_hoc=ad_hoc,
            note=note,
        ),
        warn=warn,
    )
    # A claim held on a store that has no control plane yet, such as an adoption's, blocks too.
    run.admit(upgrade=not dry_run)
    if not is_product:
        if not dry_run:
            raise MigrationRefusedError(
                Message(
                    "the store of product {product} has no control plane; adopt it with "
                    "{adopt} before running a migration",
                    product=label,
                    adopt=_ADOPT_COMMAND,
                ),
                step_id=step_id,
            )
        report(
            Message(
                "the store of product {product} has no control plane; a real run needs "
                "{adopt} first",
                product=label,
                adopt=_ADOPT_COMMAND,
            )
        )
    if applied is not None:
        run.nothing_to_do()
        return _already_applied(applied, step_id=step_id, identity=identity, report=report)
    if dry_run:
        return _dry_run(
            manager=manager,
            product=label,
            step=step,
            identity=identity,
            history=history,
            resume=resume,
            allow=allow,
            report=report,
        )
    return _run(
        run,
        session=product.session,
        manager=manager,
        product=label,
        product_uri=product_uri,
        step=step,
        identity=identity,
        options_digest=options_digest,
        resume=resume,
        interrupted=interrupted,
        allow=allow,
        ad_hoc=ad_hoc,
        note=note,
        report=report,
    )


def _dry_run(
    *,
    manager: ChunkManager,
    product: str,
    step: ZarrMetadataRevision,
    identity: tuple[str, str],
    history: Sequence[tuple[JournaledRun, _Journal]],
    resume: tuple[JournaledRun, _Journal] | None,
    allow: Collection[str],
    report: Callable[[str], None],
) -> ZarrMetadataRevisionResult:
    """Report what a run would do, from live reads only."""
    distribution, version = identity
    if resume is not None:
        run, journal = resume
        live = _digests(manager.enumerate_metadata_documents(product))
        _plan_states(
            live,
            _journal_entries(journal, manager, product, with_data=False),
            _baseline(manager, product, journal),
            owner_id=run.run_id,
        )
        paths = tuple(entry.path for entry in journal.entries)
        report(f"would resume run {run.run_id} of step {step.id}: {len(paths)} planned documents")
        return ZarrMetadataRevisionResult(
            outcome="dry-run",
            run_id=None,
            step_id=step.id,
            distribution=distribution,
            version=version,
            before_snapshot=journal.before_snapshot,
            documents=paths,
            verdicts=(),
            resumed_from=run.run_id,
        )
    _check_preconditions(step, history)
    documents = manager.enumerate_metadata_documents(product)
    now = datetime.now(UTC)
    view = StoreView(node_views(documents), release=_current_release(manager, product), now=now)
    stamp = _stamp(run_id="<dry-run>", step=step, identity=identity, now=now)
    patches, verdicts = _classified(step, view, allow)
    _report_classes(report, patches, verdicts)
    refused = any(not verdict.allowed for verdict in verdicts)
    try:
        prepared = _compose(documents=documents, patches=patches, verdicts=verdicts, stamp=stamp)
    except MigrationPlanError:
        # A class refusal comes first, as in a run; the documents are then not reported.
        if not refused:
            raise
        prepared = None
    if prepared is not None:
        _report_documents(report, prepared, outcome_label="planned outcome")
    _refuse_classes(step.id, verdicts)
    assert prepared is not None
    return ZarrMetadataRevisionResult(
        outcome="dry-run",
        run_id=None,
        step_id=step.id,
        distribution=distribution,
        version=version,
        before_snapshot=None,
        documents=tuple(item.path for item in prepared.documents),
        verdicts=prepared.verdicts,
    )


def _stamp(
    *, run_id: str, step: ZarrMetadataRevision, identity: tuple[str, str], now: datetime
) -> dict[str, Any]:
    return {
        "operation": MAINTENANCE_OP_ZARR_METADATA_REVISION,
        "run_id": run_id,
        "step_id": step.id,
        "distribution": identity[0],
        "version": identity[1],
        "at": now.isoformat(),
    }


def _scope_meta(
    *,
    run_id: str,
    step_id: str,
    identity: tuple[str, str],
    options_digest: str,
    resume: tuple[JournaledRun, _Journal] | None,
    allow: Collection[str],
    ad_hoc: bool,
    note: str | None,
) -> dict[str, Any]:
    """Return the scope meta a run records before its journal adds the plan's fields.

    A resumed run records the `ad_hoc`, `note` and options digest of the journal it carries
    on; the digest is `None` for a legacy journal.
    """
    return {
        "run_kind": MAINTENANCE_OP_ZARR_METADATA_REVISION,
        "step_id": step_id,
        "distribution": identity[0],
        "version": identity[1],
        "ad_hoc": ad_hoc if resume is None else resume[1].ad_hoc,
        "note": note if resume is None else resume[1].note,
        "options_digest": options_digest if resume is None else resume[1].options_digest,
        "journal": _journal_path(run_id),
        "allow": sorted(allow),
    }


def _run(
    run: MaintenanceRun,
    *,
    session: StorageSession,
    manager: ChunkManager,
    product: str,
    product_uri: str,
    step: ZarrMetadataRevision,
    identity: tuple[str, str],
    options_digest: str,
    resume: tuple[JournaledRun, _Journal] | None,
    interrupted: bool,
    allow: Collection[str],
    ad_hoc: bool,
    note: str | None,
    report: Callable[[str], None],
) -> ZarrMetadataRevisionResult:
    """Plan, record the start, journal, apply and verify one metadata revision run, once admitted.

    An unfinished or unrecorded run resumes under its own id; a failed one under a new id.
    A resumed run records the `ad_hoc`, `note` and changed keys of the journal it carries on.
    The start record comes before the journal, so no journaled run lacks its record. A new
    plan records the start before its before snapshot, so a refusal of the plan fails the run.
    """
    distribution, version = identity
    run_id = run.run_id
    resumed_key = None if resume is None else resume[1].run_id
    with run.claimed():
        # Another process may have run the step since the first read: decide again under the claim.
        history = _history(manager, product)
        live = _digests(manager.enumerate_metadata_documents(product))
        applied, current = _prior_runs(
            history,
            live,
            step.id,
            identity,
            options_digest,
            product_uri,
            upgrades=_completed_upgrades(manager, product),
            stamp_agreement=_stamp_agreement(manager, product),
            undone=() if ad_hoc else undone_revisions(manager, product, history),
        )
        if applied is not None:
            run.nothing_to_do()
            return _already_applied(applied, step_id=step.id, identity=identity, report=report)
        if (None if current is None else current[1].run_id) != resumed_key:
            raise MigrationRefusedError(
                f"the migration runs of product {product} changed while run {run_id} "
                f"waited for its claim; run step {step.id!r} again",
                step_id=step.id,
            )
        verdicts: tuple[AttributeVerdict, ...] = ()
        if resume is not None:
            journal = resume[1]
            if not interrupted:
                # A failed run is terminal: a new run carries its plan on.
                journal = replace(journal, run_id=run_id, resumed_from=journal.run_id)
            planned = _journal_entries(journal, manager, product)
            report(f"resuming the plan of run {resume[1].run_id}")
        else:
            _check_preconditions(step, history)
            # The start record precedes the before snapshot, so the snapshot names a run.
            run.start()
            before = manager.take_snapshot(
                product,
                run_id=run_id,
                trigger="zarr-metadata-revision-before",
                consistency="coherent",
            )
            documents = _snapshot_documents(manager, product, before.snapshot_id)
            now = datetime.now(UTC)
            view = StoreView(
                node_views(documents), release=_current_release(manager, product), now=now
            )
            stamp = _stamp(run_id=run_id, step=step, identity=identity, now=now)
            patches, verdicts = _classified(step, view, allow)
            _refuse_classes(step.id, verdicts)
            prepared = _compose(
                documents=documents, patches=patches, verdicts=verdicts, stamp=stamp
            )
            _report_plan(report, prepared)
            verdicts = prepared.verdicts
            planned = list(prepared.documents)
            digests = written_digests(prepared.patches)
            journal = _Journal(
                run_id=run_id,
                step_id=step.id,
                distribution=distribution,
                version=version,
                options_digest=options_digest,
                outcome=prepared.outcome,
                before_snapshot=before.snapshot_id,
                ad_hoc=ad_hoc,
                note=note,
                changed_keys=tuple(
                    (v.node_path, v.key, digests[(v.node_path, v.key)]) for v in prepared.verdicts
                ),
                resumed_from=None,
                overrides=tuple(
                    {"node_path": v.node_path, "key": v.key, "class": v.attribute_class}
                    for v in prepared.verdicts
                    if v.attribute_class in ALLOWABLE_CLASSES
                ),
                entries=tuple(
                    _JournalEntry(item.path, item.before, item.after, item.image)
                    for item in planned
                ),
            )
            report(f"before snapshot {before.snapshot_id}")
        run.scope_meta.update(
            journal.record(),
            outcome=journal.outcome,
            before_snapshot=journal.before_snapshot,
            overrides=list(journal.overrides),
            resumed_from=journal.resumed_from,
        )
        if resume is not None:
            # A resumed run that already recorded its start writes none; its journal exists.
            run.start(recorded=interrupted and resume[0].is_recorded)
        if resume is None or not interrupted:
            _write_journal(
                manager, product, journal, _journal_blobs(planned), refuse=MigrationRefusedError
            )
        written = apply_metadata_plan(
            target=open_metadata_target(session=session, manager=manager),
            owner_id=run_id,
            documents=planned,
            baseline=_baseline(manager, product, journal),
        )
        report(f"wrote {len(written)} of {len(planned)} planned documents")
        run.scope_meta.update(documents_written=len(written))
        run.complete()
    report(f"step {step.id} {journal.outcome} in run {run_id}")
    return ZarrMetadataRevisionResult(
        outcome="adopted" if journal.outcome == OUTCOME_ADOPTED else "executed",
        run_id=run_id,
        step_id=step.id,
        distribution=distribution,
        version=version,
        before_snapshot=journal.before_snapshot,
        documents=tuple(item.path for item in planned),
        verdicts=verdicts,
        resumed_from=resume[1].run_id if resume is not None else None,
    )
