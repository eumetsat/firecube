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

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from firecube.core.controlplane.types import CONTROL_DIRNAME, SCHEMA_FILENAME
from firecube.core.errors import ConfigurationError, Message, Param
from firecube.maintenance.archive.claims import _admit_maintenance_claim
from firecube.maintenance.archive.create_paths import _admit_create_paths
from firecube.maintenance.archive.errors import (
    _ARCHIVE_FORMATS,
    ArchiveClaimError,
    ArchiveConversionError,
    _error_text,
)

if TYPE_CHECKING:
    from firecube.core.product.open import Product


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
    keys: Iterable[str] | None,
    marker: Mapping[str, Any] | None,
) -> ArchiveCreatePlan:
    """Make each refusal of `create_archive` that reads can make, and return its plan.

    Reads only: the call takes no claim and writes nothing. The order is the run's: the
    options, the held claims, the product's label, then the archive path and the source.

    Raises:
        ValueError: `archive_format` is unknown, or a tensogram archive gets `keys` or `marker`.
        ConfigurationError: A zip archive gets a group, a variable list or a date.
        ArchiveClaimError: `holder_run_id` names a store that is not a product, or the
            product's held claims refuse the claim.
        ProductLabelMismatchError: The product's store records another label than `product`.
        ProductLabelConflictError: An unstamped product's records name several labels.
        ArchiveConversionError: The archive path or the source fails the writer's first checks.
    """
    if archive_format not in _ARCHIVE_FORMATS:
        raise ValueError(f"archive_format must be 'zip' or 'tensogram', not {archive_format!r}")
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
    if archive_format == "tensogram" and (keys is not None or marker is not None):
        raise ValueError("Tensogram archive does not support keys or marker")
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
    if is_product:
        # Call-time import, as everywhere in this module: no archive module loads at import.
        from firecube.core.archive._common import refuse_other_product_label

        manager = product.session.control_plane()
        try:
            _admit_maintenance_claim(
                manager=manager,
                product=product.label,
                operation="archive_create",
                holder_run_id=holder_run_id,
            )
        finally:
            manager.close()
        # The run's claim refuses another label; a label stamped after this check refuses there.
        refuse_other_product_label(product.session, product.label)
    try:
        _admit_create_paths(
            product,
            archive_path=archive_path,
            archive_format=archive_format,
            overwrite=overwrite,
            keys=keys,
        )
    except (FileExistsError, ValueError, ImportError) as exc:
        # The run wraps the writer's refusals the same way.
        raise ArchiveConversionError(_error_text(exc), archive=archive) from exc
    return ArchiveCreatePlan(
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
    )
