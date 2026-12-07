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
from collections.abc import Callable
from typing import TYPE_CHECKING, cast

from firecube.core.controlplane._run_state import RunState
from firecube.core.controlplane.product_label import (
    check_product_label,
    settlement_preview,
    stamp_product_label,
)
from firecube.core.controlplane.types import MAINTENANCE_OP_ADOPT
from firecube.core.errors import Message, ProductLabelConflictError
from firecube.core.filesystem import StorageFilesystemFull
from firecube.maintenance._run import MaintenanceRun
from firecube.maintenance.zarr.metadata.documents import _imaged_groups, _zarr_format
from firecube.maintenance.zarr.metadata.errors import _UPGRADE_COMMAND
from firecube.maintenance.zarr.metadata.types import AdoptionResult, _ignore_line

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.controlplane.types import RunInfo
    from firecube.core.product.open import Product
    from firecube.core.storage.uri import StorageUri

_RUN_PREFIX = "adopt-"

# The states of an adopt run that leave the store not adopted, so a later adopt runs again.
_ENDED_ADOPTION = frozenset({RunState.FAILED, RunState.ABANDONED})


def adopt_product(
    product: Product,
    *,
    report: Callable[[str], None] = _ignore_line,
    warn: Callable[[str], None] = _ignore_line,
    dry_run: bool = False,
) -> AdoptionResult:
    """Give a Zarr store that Firecube did not write a control plane, as one recorded `adopt` run.

    The store gets the handle's label. A store that records another label is refused
    before anything is written. An unstamped store whose records name several labels is
    refused, unless the handle settles its label, the records name it and no held claim
    names another. Such a store is admitted under that label first, then stamped; no run
    is rewritten. A store with `.firecube/schema.json` or
    recorded runs is already a product and stays as it is; it gets the label if it
    records none. A store whose only runs are failed or abandoned adopt runs is not, and
    is adopted.
    The run records the store as imported, with chunks unverified, and invents no
    span history. It writes no Zarr document. Adopting a Zarr format 2 store succeeds
    and warns that Firecube cannot append to it.

    Args:
        product: The open product, from `open_product`; its label is the one to record.
        report: Receives the line that names the run, and the line about the label.
        warn: Receives each warning line, "Warning: " included. A Zarr format 2 store gets one.
        dry_run: Read the store and report the run and the label it would record; write nothing.

    Returns:
        The outcome, the run id, the store's Zarr format, whether the label is recorded,
        and the groups below the root that keep their own consolidated image.

    Raises:
        ProductLabelMismatchError: The store records another label; nothing is written.
        ProductLabelConflictError: The records of an unstamped store name several labels,
            and the handle does not settle one of them, or a held claim names another.
        ManifestError: The label stamp or a control-plane record cannot be read.
        MigrationPlanError: The store has no root group document.
        ExclusiveMaintenanceRefusedError: Another claim, an unfinished run or a damaged run
            blocks the adoption; a dry run refuses the same way.
    """
    label = product.label
    manager = product.manager
    fs = cast(StorageFilesystemFull, product.session.fs())
    control_root = product.identity.control_root_uri
    named: tuple[str, ...] = ()
    try:
        label_recorded = check_product_label(fs, control_root, label) is not None
    except ProductLabelConflictError as exc:
        # Settle only a label the records name, and only on a handle opened to settle it.
        if not product.settles_label or label not in exc.labels:
            raise
        label_recorded, named = False, exc.labels
    run = MaintenanceRun(
        manager,
        product=label,
        op=MAINTENANCE_OP_ADOPT,
        run_id=f"{_RUN_PREFIX}{uuid.uuid4()}",
        scope_meta={"run_kind": MAINTENANCE_OP_ADOPT, "imported": True, "chunks": "unverified"},
        warn=warn,
    )
    if not named:
        run.admit(upgrade=not dry_run)
    else:
        labels = ", ".join(repr(name) for name in named)
        report(f"the runs and claims of the store name the labels {labels}; none is recorded")
        # Admission reads under the label to settle, so a dry run refuses as a real run does
        # and a refused real run writes nothing; the preview refuses another label's claim.
        # No recovery command runs on this store, so a refusal names the records to remove.
        with settlement_preview(fs, control_root, label):
            run.admit(several_labels=True)
        if not dry_run:
            stamp_product_label(fs, control_root, label, settle=True)
            report(f"recorded product label {label}; every run is read under it, none rewritten")
            label_recorded = True
            # The upgrade reads the stamp, which settles the label for every writer.
            run.admit(upgrade=True)
    if _is_product(manager, label):
        return _already_product(run, fs, control_root, label, label_recorded, report, dry_run)
    documents = {
        document.path: document for document in manager.enumerate_metadata_documents(label)
    }
    zarr_format = _zarr_format(documents)
    group_images = tuple(sorted(node for node in _imaged_groups(documents, zarr_format) if node))
    if dry_run:
        report(
            f"would adopt the store as product {label} in one adopt run "
            f"(Zarr format {zarr_format}); nothing is written"
        )
        state = "is recorded" if label_recorded else "would be recorded"
        report(f"product label {label} {state}")
        return AdoptionResult(
            outcome="dry-run",
            run_id=None,
            zarr_format=zarr_format,
            label_recorded=label_recorded,
            group_images=group_images,
        )
    with run.claimed():
        if _is_product(manager, label):
            return _already_product(run, fs, control_root, label, label_recorded, report, dry_run)
        run.scope_meta["zarr_format"] = zarr_format
        # The run's event writer stamps the label before its first record.
        run.start()
        run.complete()
    report(f"adopted the store as product {label} (run {run.run_id}, Zarr format {zarr_format})")
    if zarr_format == 2:
        warn(
            Message(
                "Warning: the store of product {product} is Zarr format 2. Firecube cannot "
                "append to it, so ingest and preallocate do not support this store. Upgrade "
                "it to Zarr format 3 with {upgrade} before you ingest into it.",
                product=label,
                upgrade=_UPGRADE_COMMAND,
            )
        )
    return AdoptionResult(
        outcome="adopted",
        run_id=run.run_id,
        zarr_format=zarr_format,
        label_recorded=True,
        group_images=group_images,
    )


def _is_product(manager: ChunkManager, label: str) -> bool:
    """Tell whether the store is a product; failed or abandoned adopt runs alone make none.

    A run record that cannot be read makes the store a product. A store without runs is
    one when it holds `.firecube/schema.json`.
    """
    runs, unreadable = manager._scan_runs(product=label)
    if unreadable or any(not _is_ended_adoption(run) for run in runs):
        return True
    return not runs and manager.has_control_plane(label)


def _is_ended_adoption(run: RunInfo) -> bool:
    """Tell whether `run` is an adopt run that failed or was abandoned."""
    return run.run_id.startswith(_RUN_PREFIX) and run.status in _ENDED_ADOPTION


def _already_product(
    run: MaintenanceRun,
    fs: StorageFilesystemFull,
    control_root: StorageUri,
    label: str,
    label_recorded: bool,
    report: Callable[[str], None],
    dry_run: bool,
) -> AdoptionResult:
    """Report a store that is a product already; record its label when it records none."""
    run.nothing_to_do()
    report(f"product {label} already has a control plane; nothing to adopt")
    if not label_recorded and not dry_run:
        # Such a store, for example a lone schema.json, is not adopted again; stamp it here.
        stamp_product_label(fs, control_root, label)
        report(f"recorded product label {label}")
        label_recorded = True
    if dry_run:
        state = "is recorded" if label_recorded else "would be recorded"
        report(f"product label {label} {state}")
    return AdoptionResult(
        outcome="already-product", run_id=None, zarr_format=None, label_recorded=label_recorded
    )
