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

"""Apply planned metadata documents to a product under its exclusive maintenance claim,
inside a caller's run or a consolidation run.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal

from firecube.core.controlplane.types import (
    MAINTENANCE_OP_ZARR_METADATA_CONSOLIDATE,
    exclusive_maintenance_domain,
)
from firecube.core.errors import Message
from firecube.core.zarr.metadata_documents import ABSENT, MetadataDocument
from firecube.maintenance.zarr._refusal import MetadataStateError
from firecube.maintenance.zarr._target import MetadataTarget, open_metadata_target
from firecube.maintenance.zarr.metadata.documents import _refreshed_image
from firecube.maintenance.zarr.metadata.errors import (
    _ADOPT_COMMAND,
    MetadataConsolidationRefusedError,
    _error_text,
)
from firecube.maintenance.zarr.metadata.types import (
    MetadataConsolidationResult,
    PlannedDocument,
    _ignore_line,
)

if TYPE_CHECKING:
    from firecube.core.product.open import Product


_BEFORE, _AFTER, _THIRD = "before", "after", "third"


def _digests(documents: Iterable[MetadataDocument]) -> dict[str, str]:
    return {document.path: document.digest for document in documents}


def _state(live: Mapping[str, str], path: str, before: str | None, after: str | None) -> str:
    """Classify one document; `None` marks an absent document, before or after."""
    found = live.get(path)
    if found == after:
        return _AFTER
    if found == before:
        return _BEFORE
    return _THIRD


def _third_state_error(
    paths: Sequence[str], *, run_id: str | None, step_id: str | None, what: str
) -> MetadataStateError:
    return MetadataStateError(
        f"{what}: {', '.join(paths)} hold bytes that are neither the planned before nor "
        "after state; restore them or stop the writer that changed them",
        paths=tuple(paths),
        run_id=run_id,
        step_id=step_id,
    )


def _plan_states(
    live: Mapping[str, str],
    documents: Sequence[PlannedDocument],
    baseline: Mapping[str, str],
    *,
    owner_id: str,
    removed: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Classify each planned document and removal; refuse unplanned drift and third states.

    `removed` maps the path of each document to delete to its digest; deleted is its after state.
    """
    removed = removed or {}
    planned = {item.path for item in documents} | removed.keys()
    unplanned = (live.keys() | baseline.keys()) - planned
    drifted = sorted(path for path in unplanned if live.get(path) != baseline.get(path))
    if drifted:
        raise _third_state_error(
            drifted, run_id=owner_id, step_id=None, what="documents changed since the plan"
        )
    states = {item.path: _state(live, item.path, item.before, item.after) for item in documents}
    states.update({path: _state(live, path, digest, None) for path, digest in removed.items()})
    third = [path for path, state in states.items() if state == _THIRD]
    if third:
        raise _third_state_error(
            third, run_id=owner_id, step_id=None, what="planned documents changed"
        )
    return states


def apply_metadata_plan(
    *,
    target: MetadataTarget,
    owner_id: str,
    documents: Sequence[PlannedDocument],
    baseline: Mapping[str, str] | None = None,
    remove: Sequence[tuple[str, str]] = (),
) -> tuple[str, ...]:
    """Write planned documents in order under the exclusive maintenance claim, then verify the store.

    Each document is classified first: still in its before state, already in its
    after state, or neither. A document already after is skipped, so a rerun
    resumes. Each write follows a check that `owner_id` holds the exclusive claim, and
    replaces the document only while it holds its before bytes. Removals go first, each
    only while the document holds its digest; an absent one is skipped.

    Args:
        target: The product and the store the documents are written to.
        owner_id: The run that holds the product's exclusive maintenance claim.
        documents: The planned documents, the root consolidated image last.
        baseline: Path to digest of every document before the plan. Without it, the
            unplanned documents the call reads first are the baseline.
        remove: `(path, digest)` of each document to delete; none is also in `documents`.

    Returns:
        The paths removed, then the paths written, in order.

    Raises:
        ValueError: A path is both removed and written.
        MetadataStateError: A planned document is in neither state, an unplanned one
            differs from the baseline, or the store does not verify after the writes.
        ProductUnderMaintenanceError: The claim is absent, unreadable or another
            owner's; later documents are not written.
    """
    from firecube.core.zarr.guard import metadata_authority

    manager, product = target.manager, target.product
    removed = dict(remove)
    both = sorted(removed.keys() & {item.path for item in documents})
    if both:
        raise ValueError(f"documents both removed and written: {', '.join(both)}")
    live = _digests(manager.enumerate_metadata_documents(product))
    planned = {item.path for item in documents} | removed.keys()
    if baseline is None:
        baseline = {path: digest for path, digest in live.items() if path not in planned}
    states = _plan_states(live, documents, baseline, owner_id=owner_id, removed=removed)

    written: list[str] = []
    held = metadata_authority.HeldClaim(
        domain_id=exclusive_maintenance_domain(product).identifier, owner_id=owner_id
    )
    with metadata_authority.adopt_held_claim(target.scope, held) as authority:
        for path, digest in removed.items():
            if states[path] != _BEFORE:
                continue
            manager.require_exclusive_maintenance(product=product, owner_id=owner_id)
            try:
                metadata_authority.delete_raw(authority, target.store, path, expect=digest)
            except metadata_authority.DocumentPreconditionError as exc:
                raise _third_state_error(
                    [path], run_id=owner_id, step_id=None, what="a planned removal changed"
                ) from exc
            written.append(path)
        for item in documents:
            if states[item.path] != _BEFORE:
                continue
            if item.data is None:
                raise ValueError(f"planned document {item.path} has no bytes to write")
            manager.require_exclusive_maintenance(product=product, owner_id=owner_id)
            try:
                metadata_authority.publish_raw(
                    authority,
                    target.store,
                    item.path,
                    item.data,
                    expect=ABSENT if item.before is None else item.before,
                )
            except metadata_authority.DocumentPreconditionError as exc:
                raise _third_state_error(
                    [item.path], run_id=owner_id, step_id=None, what="a planned document changed"
                ) from exc
            written.append(item.path)

    after = _digests(manager.enumerate_metadata_documents(product))
    wrong = sorted(
        [item.path for item in documents if after.get(item.path) != item.after]
        + [path for path in removed if path in after]
        + [
            path
            for path in (after.keys() | baseline.keys()) - planned
            if after.get(path) != baseline.get(path)
        ]
    )
    if wrong:
        raise _third_state_error(
            wrong, run_id=owner_id, step_id=None, what="the store does not verify after the plan"
        )
    return tuple(written)


_CONSOLIDATE_RUN_PREFIX: Final = "zarr-metadata-consolidate-"


def consolidate_zarr_metadata(
    product: Product,
    *,
    dry_run: bool = False,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
) -> MetadataConsolidationResult:
    """Rebuild every consolidated metadata image of the product from the live documents, as one run.

    Each group that carries an image gets it rebuilt from its own subtree; a group without
    one gets none. The run holds the exclusive maintenance claim and plans again under it.
    It writes child images before the root image, each only while it holds the bytes the
    plan read, and writes no other document.

    Args:
        product: The open product, from `open_product`.
        dry_run: Report the documents a run would write; take no claim and write nothing.
        report: Receives progress and plan lines.
        warn: Receives each bookkeeping warning line, "Warning: " included.

    Returns:
        The outcome, the run and the documents written. A store without an image, or with
        a current one, returns before any claim and records no run.

    Raises:
        MetadataConsolidationRefusedError: The store holds both Zarr formats, or a real
            run finds no control plane. No metadata document is written.
        MigrationPlanError: The store has no root group, or an image cannot be built.
        ClaimConflictError: Another owner holds the exclusive maintenance claim.
        ExclusiveMaintenanceRefusedError: Other claims or unfinished runs exist.
        MetadataStateError: A document changed after the plan read it.
        ProductUnderMaintenanceError: The run lost its claim before the write.
    """
    label, manager = product.label, product.manager
    planned = _refreshed_image(label, manager.enumerate_metadata_documents(label))
    if planned is None:
        report(f"product {label} carries no consolidated metadata image; nothing is written")
        return MetadataConsolidationResult(outcome="no-image", run_id=None, documents=())
    if not planned:
        report(
            f"every consolidated metadata image of product {label} is current; nothing is written"
        )
        return MetadataConsolidationResult(outcome="current", run_id=None, documents=())
    if not manager.has_control_plane(label):
        if not dry_run:
            raise MetadataConsolidationRefusedError(
                Message(
                    "the store of product {product} has no control plane; adopt it with "
                    "{adopt} before refreshing its consolidated metadata",
                    product=label,
                    adopt=_ADOPT_COMMAND,
                )
            )
        report(
            Message(
                "the store of product {product} has no control plane; a real run needs "
                "{adopt} first",
                product=label,
                adopt=_ADOPT_COMMAND,
            )
        )
    paths = tuple(item.path for item in planned)
    if dry_run:
        for path in paths:
            report(f"would write {path}")
        return MetadataConsolidationResult(outcome="dry-run", run_id=None, documents=paths)
    return _consolidate_run(product, report=report, warn=warn)


def _consolidate_run(
    product: Product, *, report: Callable[[str], None], warn: Callable[[str], None]
) -> MetadataConsolidationResult:
    """Claim, plan again, record the start, write the images, then record the outcome."""
    label, manager = product.label, product.manager
    op = MAINTENANCE_OP_ZARR_METADATA_CONSOLIDATE
    run_id = f"{_CONSOLIDATE_RUN_PREFIX}{uuid.uuid4()}"
    scope_meta: dict[str, Any] = {"run_kind": op}
    started = False

    def record_failure(error: str) -> None:
        try:
            if not started:
                manager.record_maintenance_started(
                    product=label, run_id=run_id, op=op, scope_meta=scope_meta
                )
            manager.record_maintenance_failed(
                product=label, run_id=run_id, op=op, scope_meta=scope_meta, error=error
            )
        except Exception as exc:
            warn(
                Message(
                    "Warning: consolidation failure not recorded: {error}", error=_error_text(exc)
                )
            )

    handle = manager.acquire_exclusive_maintenance(product=label, run_id=run_id)
    try:
        try:
            # Another process may have written since the first read: plan again under the claim.
            documents = manager.enumerate_metadata_documents(label)
            planned = _refreshed_image(label, documents)
            items = planned or ()
            scope_meta.update(documents=[item.path for item in items])
            manager.record_maintenance_started(
                product=label, run_id=run_id, op=op, scope_meta=scope_meta
            )
            started = True
            written: tuple[str, ...] = ()
            if items:
                paths = {item.path for item in items}
                written = apply_metadata_plan(
                    target=open_metadata_target(session=product.session, manager=manager),
                    owner_id=run_id,
                    documents=items,
                    baseline={d.path: d.digest for d in documents if d.path not in paths},
                )
            scope_meta.update(documents_written=len(written))
            manager.record_maintenance_completed(
                product=label, run_id=run_id, op=op, scope_meta=scope_meta
            )
        except Exception as exc:
            record_failure(str(exc))
            raise
    finally:
        try:
            handle.release()
        except Exception as exc:
            warn(
                Message(
                    "Warning: claim {claim_domain} not released: {error}",
                    claim_domain=handle.info.domain,
                    error=_error_text(exc),
                )
            )
    outcome: Literal["consolidated", "current", "no-image"] = (
        "no-image" if planned is None else "consolidated" if written else "current"
    )
    report(f"wrote {', '.join(written) or 'no documents'} in run {run_id}")
    return MetadataConsolidationResult(outcome=outcome, run_id=run_id, documents=written)
