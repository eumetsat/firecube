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

"""The read-only advice commands of an open product: a batch size and a compliance report.

Both commands need a product opened with format `zarr`. Neither writes to the store.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import zarr
from zarr.errors import ContainsArrayError

from firecube.core.cf import CFReport, CFSeverity
from firecube.core.cf.validator import validate_cf18
from firecube.core.errors import ConfigurationError, FirecubeError
from firecube.core.zarr._coord_common import live_child_group

if TYPE_CHECKING:
    from firecube.core.product.open import Product

#: The group paths that name the root of the store.
_ROOT_GROUP_ALIASES = frozenset({".", "/", ""})

#: The compliance profiles, each with the function that checks a dataset against it.
_PROFILE_VALIDATORS: dict[str, Callable[..., CFReport]] = {"cf-18": validate_cf18}

#: The batch size advised when the time chunk is 1, where every size is aligned.
_BATCH_SIZE_FOR_UNIT_CHUNK = 10


class GroupNotFoundError(FirecubeError, KeyError):
    """The group path names nothing in the store. `str` gives the key as the store reports it."""

    group_path_refusal = True


class NotAGroupError(FirecubeError, ValueError):
    """The path names a Zarr array, not a group."""

    group_path_refusal = True


@dataclass(frozen=True)
class BatchSizeAdvice:
    """The `pipeline_batch_size` that suits one group, from its time chunk shape.

    Attributes:
        group: The group path the advice is for.
        time_chunk_size: The chunk size of the time axis, or `None` when the group has no
            time axis.
        recommended: The advised `pipeline_batch_size`, or `None` when any size is valid.
    """

    group: str
    time_chunk_size: int | None
    recommended: int | None


@dataclass(frozen=True)
class ComplianceFinding:
    """One finding of a compliance check.

    Attributes:
        id: The check identifier.
        severity: `"error"`, `"warning"` or `"info"`.
        target: The variable or attribute the finding is about.
        message: What the check found.
        suggested_fix: How to resolve it, or `None` when the check offers none.
    """

    id: str
    severity: Literal["error", "warning", "info"]
    target: str
    message: str
    suggested_fix: str | None = None


@dataclass(frozen=True)
class ComplianceReport:
    """The findings of one compliance profile on one group.

    Attributes:
        profile: The profile name the report was made with.
        product: The URI of the product.
        group: The group path as the caller gave it.
        findings: The findings, in the order the checks ran.
    """

    profile: str
    product: str
    group: str
    findings: tuple[ComplianceFinding, ...]

    @property
    def errors(self) -> int:
        """The number of findings with severity `"error"`."""
        return sum(1 for finding in self.findings if finding.severity == "error")

    @property
    def warnings(self) -> int:
        """The number of findings with severity `"warning"`."""
        return sum(1 for finding in self.findings if finding.severity == "warning")

    @property
    def info(self) -> int:
        """The number of findings with severity `"info"`."""
        return sum(1 for finding in self.findings if finding.severity == "info")


_SEVERITIES: dict[CFSeverity, Literal["error", "warning", "info"]] = {
    CFSeverity.error: "error",
    CFSeverity.warning: "warning",
    CFSeverity.info: "info",
}


def _require_zarr(product: Product, method: str) -> None:
    """Refuse a product opened with another format than `zarr`.

    Raises:
        ConfigurationError: The product was not opened as `zarr`.
    """
    if product.identity.format != "zarr":
        raise ConfigurationError(
            f"{method} needs a product opened with format 'zarr'; "
            f"this product was opened with format {product.identity.format!r}."
        )


def _find_time_chunk_size(grp: zarr.Group) -> int | None:
    """Return the time-axis chunk size from the first data array, or `None`.

    The time dimension is axis 0 of every array with more than one dimension.
    """
    for _name, arr in grp.arrays():
        chunks = arr.chunks
        if not isinstance(chunks, tuple) or len(chunks) == 0:
            continue
        if len(chunks) > 1:
            return chunks[0]
    return None


class ProductAdvise:
    """The read-only advice commands of one open product.

    Reach it as `product.advise`; do not construct it yourself. After the block of
    `open_product` ends, every method raises `RuntimeError`.
    """

    __slots__ = ("_product",)

    def __init__(self, product: Product) -> None:
        """Bind the family to `product`.

        Args:
            product: The open product the commands act on.
        """
        self._product = product

    def batch_size(self, *, group: str) -> BatchSizeAdvice:
        """Advise a `pipeline_batch_size` from the time chunk shape of one group.

        The call reads the group metadata and writes nothing. A batch that fills whole time
        chunks avoids partial-chunk writes.

        Args:
            group: The group path inside the product, such as `F024/FWI`.

        Returns:
            The time chunk size and the advised batch size.

        Raises:
            ConfigurationError: The product was not opened as `zarr`.
            GroupNotFoundError: The group does not exist; a `KeyError`.
            NotAGroupError: The path is an array, not a group; a `ValueError`.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                advice = product.advise.batch_size(group="F024/FWI")
                print(advice.time_chunk_size, advice.recommended)
            ```
        """
        self._product._require_open()
        product = self._product
        _require_zarr(product, "advise.batch_size")
        root = product.session.zarr.open_group(product.identity.product_uri, mode="r")
        try:
            node = live_child_group(root, group)
        except ContainsArrayError as exc:
            raise NotAGroupError(f"Path '{group}' is not a Zarr group.") from exc
        if node is None:
            raise GroupNotFoundError(group)
        time_chunk_size = _find_time_chunk_size(node)
        if time_chunk_size is None:
            recommended = None
        elif time_chunk_size == 1:
            recommended = _BATCH_SIZE_FOR_UNIT_CHUNK
        else:
            recommended = time_chunk_size
        return BatchSizeAdvice(
            group=group, time_chunk_size=time_chunk_size, recommended=recommended
        )

    def compliance(self, *, profile: str, group: str) -> ComplianceReport:
        """Run the structural checks of a compliance profile on one group.

        The call reads the store and writes nothing. A store that fails a check gives a
        finding, not an error.

        Args:
            profile: The profile name; `"cf-18"` runs the CF-1.8 Tier-1 checks.
            group: The group path inside the product; `"."` and `"/"` name the root.

        Returns:
            The findings of the profile.

        Raises:
            ConfigurationError: The product was not opened as `zarr`.
            ValueError: `profile` is unknown.
            NotAGroupError: `group` is an array, not a group; a `ValueError`.
            GroupNotFoundError: The group does not exist; a `KeyError`.

        Examples:
            ```python
            import firecube

            with firecube.open_product("file:///data/products/MY_PRODUCT.zarr", format="zarr") as product:
                report = product.advise.compliance(profile="cf-18", group="F024/FWI")
                print(report.errors, report.warnings, report.info)
                for finding in report.findings:
                    print(finding.id, finding.severity, finding.target)
            ```
        """
        self._product._require_open()
        product = self._product
        _require_zarr(product, "advise.compliance")
        validator = _PROFILE_VALIDATORS.get(profile)
        if validator is None:
            raise ValueError(
                f"Unknown compliance profile {profile!r}; use one of "
                f"{', '.join(sorted(_PROFILE_VALIDATORS))}."
            )
        xr_group = "" if group in _ROOT_GROUP_ALIASES else group
        product_uri = product.identity.product_uri

        try:
            root = product.session.zarr.open_group(product_uri, mode="r")
            if xr_group:
                node = root[xr_group]
                if not isinstance(node, zarr.Group):
                    raise NotAGroupError(
                        f"Path '{group}' is a Zarr array, not a group. "
                        "Specify a group path (for example '/' or 'F024/FWI')."
                    )
            ds = product.session.zarr.open_dataset(product_uri, group=xr_group, decode_times=False)
        except KeyError as exc:
            raise GroupNotFoundError(*exc.args) from exc

        try:
            cf_report = validator(ds, product=product_uri.to_str(), group=group)
        finally:
            ds.close()
        return ComplianceReport(
            profile=profile,
            product=cf_report.product,
            group=cf_report.group,
            findings=tuple(
                ComplianceFinding(
                    id=finding.id,
                    severity=_SEVERITIES[finding.severity],
                    target=finding.target,
                    message=finding.message,
                    suggested_fix=finding.suggested_fix,
                )
                for finding in cf_report.findings
            ),
        )
