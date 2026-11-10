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

"""Admit, acquire and release the maintenance claim an archive run holds."""

from __future__ import annotations

import contextlib
from collections.abc import Callable
from typing import Any

from firecube.core.controlplane.types import WriteDomain
from firecube.core.errors import ClaimConflictError, Message, ProductUnderMaintenanceError
from firecube.maintenance.archive.errors import ArchiveClaimError, _error_text


def _admit_maintenance_claim(
    *, manager, product: str, operation: str, holder_run_id: str | None = None
) -> None:
    """Refuse the maintenance claim when the product's held claims refuse it; read only.

    With `holder_run_id`, the product's exclusive maintenance claim must exist, and it is
    the one claim the listing lets through when that run owns it.

    Raises:
        ArchiveClaimError: The product has an active claim, or `holder_run_id` names a
            product without claims.
    """
    # Function-scope import: keeps the control-plane manager out of module import.
    from firecube.core.controlplane.manager import (
        holder_absent_message,
        is_exclusive_maintenance_holder,
        maintenance_refusal_message,
    )

    active_claims = manager.list_claims(product=product)
    blocking_claims = [
        claim
        for claim in active_claims
        if not is_exclusive_maintenance_holder(claim, product=product, holder_run_id=holder_run_id)
    ]
    if blocking_claims:
        details = ", ".join(f"{claim.domain} (owner={claim.owner_id})" for claim in blocking_claims)
        raise ArchiveClaimError(
            maintenance_refusal_message(
                repo=manager.repo,
                product=product,
                operation=operation,
                detail=f"active write claim(s) exist: {details}",
                claims=blocking_claims,
            ),
            product=product,
            operation=operation,
        )
    if holder_run_id is not None and not active_claims:
        raise ArchiveClaimError(
            holder_absent_message(
                product=product, operation=operation, holder_run_id=holder_run_id
            ),
            product=product,
            operation=operation,
        )


def _acquire_maintenance_claim(
    *,
    manager,
    product: str,
    operation: str,
    owner_id: str,
    warn: Callable[[str], None],
    holder_run_id: str | None = None,
) -> tuple[WriteDomain, Any]:
    """Acquire the maintenance claim, then check the exclusive maintenance claim under it.

    The held claims are listed first, as `_admit_maintenance_claim` lists them. With
    `holder_run_id`, the product's exclusive maintenance claim must be owned by it. A
    failed release of the acquired claim goes to `warn`.

    Returns:
        The claim's domain and the handle whose release stops the heartbeat.

    Raises:
        ArchiveClaimError: The product has an active claim, the acquisition conflicts, the
            product is under exclusive maintenance, or `holder_run_id` does not own its
            exclusive maintenance claim; the acquired claim is released first.
    """
    # Function-scope import: keeps the control-plane manager out of module import.
    from firecube.core.controlplane.manager import (
        exclusive_maintenance_holder_refusal,
        maintenance_refusal_message,
    )

    _admit_maintenance_claim(
        manager=manager, product=product, operation=operation, holder_run_id=holder_run_id
    )
    domain = WriteDomain(product=product, category="maintenance", name=operation)
    try:
        # The refusal below names the owner and the commands, so the conflict detail stays off.
        handle = manager.acquire_claim(
            product=product, domain=domain, owner_id=owner_id, describe_conflict=False
        )
    except ClaimConflictError as exc:
        blocking: list[Any] = []
        with contextlib.suppress(Exception):
            blocking = manager.list_claims(product=product)
        raise ArchiveClaimError(
            maintenance_refusal_message(
                repo=manager.repo,
                product=product,
                operation=operation,
                detail=_error_text(exc) or "write claim acquisition failed",
                claims=blocking,
            ),
            product=product,
            operation=operation,
        ) from exc
    # An exclusive claim taken, released or changed between the listing and the acquire
    # refuses here.
    try:
        if holder_run_id is None:
            manager.check_exclusive_maintenance(product=product, owner_id=owner_id)
            return domain, handle
        refusal = exclusive_maintenance_holder_refusal(
            repo=manager.repo, product=product, operation=operation, holder_run_id=holder_run_id
        )
    except ProductUnderMaintenanceError as exc:
        _release_claim(handle, warn=warn)
        raise ArchiveClaimError(
            exc.message or str(exc), product=product, operation=operation
        ) from exc
    except BaseException:
        _release_claim(handle, warn=warn)
        raise
    if refusal is not None:
        _release_claim(handle, warn=warn)
        raise ArchiveClaimError(refusal, product=product, operation=operation)
    return domain, handle


def _release_claim(claim_handle: Any, *, warn: Callable[[str], None]) -> None:
    """Release a held claim, or do nothing without one.

    A failed release goes to `warn` as a warning, so it never replaces a pending error.
    """
    # Release stops the heartbeat and retires only the record generation this handle wrote.
    if claim_handle is not None:
        try:
            claim_handle.release()
        except Exception as exc:
            # Warn, never raise: a raise here replaces the archive or record error.
            warn(
                Message(
                    "Warning: claim {claim_domain} at {claim_path} not released: {error}",
                    claim_domain=claim_handle.info.domain,
                    claim_path=claim_handle.claim_path.to_str(),
                    error=_error_text(exc),
                )
            )
