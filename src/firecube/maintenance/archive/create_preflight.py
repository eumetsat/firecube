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

"""Make the read-only refusals of `create_archive` and build its plan."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from firecube.core.controlplane.types import (
    CONTROL_DIRNAME,
    MAINTENANCE_OP_ARCHIVE_CREATE,
    SCHEMA_FILENAME,
)
from firecube.core.errors import ConfigurationError, Message, Param
from firecube.maintenance.archive.claims import _claim_refusals_as_archive_errors
from firecube.maintenance.archive.create_paths import _admit_create_paths
from firecube.maintenance.archive.errors import (
    _ARCHIVE_FORMATS,
    ArchiveClaimError,
    ArchiveConversionError,
    ArchiveRefusedError,
    _error_text,
)
from firecube.maintenance.archive.incremental import _ArchiveBase, _resolve_base

if TYPE_CHECKING:
    from firecube.core.controlplane.manager import ChunkManager
    from firecube.core.product.open import Product
    from firecube.maintenance._run import MaintenanceRun


@dataclass(frozen=True)
class ArchiveCreatePlan:
    """What `create_archive` would write, as its dry run reads it.

    Attributes:
        archive_format: `"zip"` or `"tensogram"`.
        source: The URI of the store to archive.
        archive_path: The absolute local path the archive would be written to.
        is_product: The store has a control plane, so the run would take its claim and record a run.
        group: The one product group to archive, or `None`.
        variables: The variable names to archive, or `None` for every variable.
        start_date: The ISO 8601 start of the time range, or `None`.
        end_date: The ISO 8601 end of the time range, or `None`.
        compression: The tensogram codec. A zip archive ignores it.
        overwrite: The run would replace an existing archive at `archive_path`.
        since: The release version or snapshot id an incremental zip archive is
            scoped against, or `None` for a full archive.
        predecessor: The URI of the archive the incremental archive chains to, or `None`.
    """

    archive_format: str
    source: str
    archive_path: str
    is_product: bool
    group: str | None
    variables: tuple[str, ...] | None
    start_date: str | None
    end_date: str | None
    compression: str
    overwrite: bool
    since: str | None = None
    predecessor: str | None = None


def _preflight_create(
    product: Product,
    *,
    archive: str,
    archive_path: str,
    archive_format: str,
    overwrite: bool,
    group: str | None,
    variables: list[str] | None,
    start_date: str | None,
    end_date: str | None,
    compression: str,
    holder_run_id: str | None,
    since: str | None,
    new_run: Callable[[ChunkManager], MaintenanceRun],
    upgrade: bool,
) -> tuple[ArchiveCreatePlan, _ArchiveBase | None, MaintenanceRun | None]:
    """Make each refusal of `create_archive` that reads can make, and return its plan.

    The call takes no claim. It writes nothing, except that with `upgrade` the admission
    first upgrades a product written before the ledger; a real run passes it. The order is
    the run's: the options, the admission, the product's label, the archive path and the
    source, then the base `since` names. A product's run is built by `new_run` on a control
    plane the call opens.

    Returns:
        The plan, the base of an incremental archive or `None`, and the admitted run or
        `None` for a plain store. The caller closes the run's manager.

    Raises:
        ValueError: `archive_format` is unknown.
        ConfigurationError: A zip archive gets a group, a variable list or a date, or a
            tensogram archive gets `since`.
        ArchiveClaimError: `holder_run_id` names a store that is not a product, or the
            admission refuses the product: a held claim, an unfinished or damaged run.
        ProductLabelMismatchError: The product's store records another label than `product`.
        ProductLabelConflictError: An unstamped product's records name several labels.
        ArchiveConversionError: The archive path or the source fails the writer's first checks.
        ArchiveRefusedError: `since` names no base of a product with a recorded archive.
    """
    if archive_format not in _ARCHIVE_FORMATS:
        raise ValueError(f"archive_format must be 'zip' or 'tensogram', not {archive_format!r}")
    if since is not None and archive_format == "tensogram":
        raise ConfigurationError(
            Message(
                "{since} writes an incremental zip archive, and a tensogram archive is never "
                "incremental. Pass {archive_format}, or drop {since} for a full archive.",
                since=Param("since"),
                archive_format=Param("archive_format", "zip"),
            )
        )
    if archive_format == "zip" and (group or start_date or end_date or variables):
        raise ConfigurationError(
            Message(
                "Zip archive does not support {group}, {start_date}, {end_date}, or {variables}",
                group=Param("group"),
                start_date=Param("start_date"),
                end_date=Param("end_date"),
                variables=Param("variables"),
            )
        )
    source_uri = product.identity.product_uri
    is_product = product.session.exists(source_uri.join(CONTROL_DIRNAME, SCHEMA_FILENAME))
    if not is_product and holder_run_id is not None:
        # A store without a control plane is never admitted, so no claim can admit a holder.
        raise ArchiveClaimError(
            Message(
                "Cannot run {operation} for store {product} as holder {holder_run_id}: the "
                "store is not a product, so no exclusive maintenance claim admits the holder.",
                operation="archive_create",
                product=product.label,
                holder_run_id=holder_run_id,
            ),
            product=product.label,
            operation="archive_create",
        )
    run: MaintenanceRun | None = None
    try:
        if is_product:
            # Call-time import, as everywhere in this module: no archive module loads at import.
            from firecube.core.archive._common import refuse_other_product_label

            run = new_run(product.session.control_plane())
            with _claim_refusals_as_archive_errors(
                product=product.label, operation=MAINTENANCE_OP_ARCHIVE_CREATE
            ):
                run.admit(upgrade=upgrade)
            # The run's claim refuses another label; a label stamped after this check refuses there.
            refuse_other_product_label(product.session, product.label)
        try:
            _admit_create_paths(
                product,
                archive_path=archive_path,
                archive_format=archive_format,
                overwrite=overwrite,
            )
        except (FileExistsError, ValueError, ImportError) as exc:
            # The run wraps the writer's refusals the same way.
            raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
        base = None
        if since is not None:
            if run is None:
                raise ArchiveRefusedError(
                    Message(
                        "The store {product} is not a product, so no release or snapshot of it "
                        "names the base {since!r}. Write a full archive without {since_param}.",
                        product=product.label,
                        since=since,
                        since_param=Param("since"),
                    )
                )
            base = _resolve_base(run.manager, product.label, since, archive_path=archive_path)
    except BaseException:
        if run is not None:
            run.manager.close()
        raise
    plan = ArchiveCreatePlan(
        archive_format=archive_format,
        source=source_uri.to_str(),
        archive_path=archive_path,
        is_product=is_product,
        group=group,
        variables=None if variables is None else tuple(variables),
        start_date=start_date,
        end_date=end_date,
        compression=compression,
        overwrite=overwrite,
        since=since,
        predecessor=None if base is None else base.predecessor.uri,
    )
    return plan, base, run
