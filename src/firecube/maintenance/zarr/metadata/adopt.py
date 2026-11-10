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

"""Give a Zarr store that Firecube did not write a control plane, as one recorded adopt run."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, cast

from firecube.core.controlplane.product_label import check_product_label, stamp_product_label
from firecube.core.controlplane.types import MAINTENANCE_OP_ADOPT
from firecube.core.errors import Message, ProductUnderMaintenanceError
from firecube.core.filesystem import StorageFilesystemFull
from firecube.core.zarr.metadata_documents import MetadataDocument
from firecube.maintenance.zarr.metadata.documents import _zarr_format
from firecube.maintenance.zarr.metadata.errors import _UPGRADE_COMMAND, _error_text
from firecube.maintenance.zarr.metadata.types import AdoptionResult, _ignore_line

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.product.open import Product


def _adopt(
    manager: ChunkManager,
    product: str,
    documents: Sequence[MetadataDocument],
    report: Callable[[str], None],
    warn: Callable[[str], None],
) -> tuple[str, int]:
    """Record the `adopt` run that gives a foreign store its control plane; return its id and format."""
    zarr_format = _zarr_format({document.path: document for document in documents})
    run_id = f"adopt-{uuid.uuid4()}"
    scope_meta = {
        "run_kind": MAINTENANCE_OP_ADOPT,
        "imported": True,
        "chunks": "unverified",
        "zarr_format": zarr_format,
    }
    started = False
    try:
        manager.record_maintenance_started(
            product=product, run_id=run_id, op=MAINTENANCE_OP_ADOPT, scope_meta=scope_meta
        )
        started = True
        manager.record_maintenance_completed(
            product=product, run_id=run_id, op=MAINTENANCE_OP_ADOPT, scope_meta=scope_meta
        )
    except Exception as exc:
        # A refused start is recorded failed by the control plane already.
        if started or not isinstance(exc, ProductUnderMaintenanceError):
            try:
                manager.record_maintenance_failed(
                    product=product,
                    run_id=run_id,
                    op=MAINTENANCE_OP_ADOPT,
                    scope_meta=scope_meta,
                    error=str(exc),
                )
            except Exception as record_exc:
                warn(
                    Message(
                        "Warning: adoption failure not recorded: {error}",
                        error=_error_text(record_exc),
                    )
                )
        raise
    report(f"adopted the store as product {product} (run {run_id}, Zarr format {zarr_format})")
    if zarr_format == 2:
        warn(
            Message(
                "Warning: the store of product {product} is Zarr format 2. Firecube cannot "
                "append to it, so ingest and preallocate do not support this store. Upgrade "
                "it to Zarr format 3 with {upgrade} before you ingest into it.",
                product=product,
                upgrade=_UPGRADE_COMMAND,
            )
        )
    return run_id, zarr_format


def adopt_product(
    product: Product,
    *,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
    dry_run: bool = False,
) -> AdoptionResult:
    """Give a Zarr store that Firecube did not write a control plane, as one recorded `adopt` run.

    The store gets the handle's label. A store that records another label is refused
    before anything is written. A store with `.firecube/schema.json` or recorded runs
    is already a product and stays as it is; it gets the label if it records none.
    The run records the store as imported, with chunks unverified, and invents no
    span history. It writes no Zarr document. Adopting a Zarr format 2 store succeeds
    and warns that Firecube cannot append to it.

    Args:
        product: The open product, from `open_product`; its label is the one to record.
        report: Receives the line that names the run, and the line about the label.
        warn: Receives each warning line, "Warning: " included. A Zarr format 2 store gets one.
        dry_run: Read the store and report the run and the label it would record; write nothing.

    Returns:
        The outcome, the run id, the store's Zarr format and whether the label is recorded.

    Raises:
        ProductLabelMismatchError: The store records another label; nothing is written.
        ProductLabelConflictError: The records of an unstamped store name several labels.
        ManifestError: The label stamp or a control-plane record cannot be read.
        MigrationPlanError: The store has no root group document.
    """
    label = product.label
    manager = product.manager
    fs = cast(StorageFilesystemFull, product.session.fs())
    control_root = product.identity.control_root_uri
    label_recorded = check_product_label(fs, control_root, label) is not None
    if manager.has_control_plane(label):
        report(f"product {label} already has a control plane; nothing to adopt")
        if not label_recorded and not dry_run:
            # Such a store, for example a lone schema.json, is not adopted again; stamp it here.
            stamp_product_label(fs, control_root, label)
            report(f"recorded product label {label}")
            label_recorded = True
        result = AdoptionResult(
            outcome="already-product", run_id=None, zarr_format=None, label_recorded=label_recorded
        )
    elif dry_run:
        documents = manager.enumerate_metadata_documents(label)
        zarr_format = _zarr_format({document.path: document for document in documents})
        report(
            f"would adopt the store as product {label} in one adopt run "
            f"(Zarr format {zarr_format}); nothing is written"
        )
        result = AdoptionResult(
            outcome="dry-run", run_id=None, zarr_format=zarr_format, label_recorded=label_recorded
        )
    else:
        documents = manager.enumerate_metadata_documents(label)
        # The run's event writer stamps the label before its first record.
        run_id, zarr_format = _adopt(manager, label, documents, report, warn)
        return AdoptionResult(
            outcome="adopted", run_id=run_id, zarr_format=zarr_format, label_recorded=True
        )
    if dry_run:
        state = "is recorded" if label_recorded else "would be recorded"
        report(f"product label {label} {state}")
    return result
