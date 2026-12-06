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

"""Derive the seconds per step of each dimension a layout profile sizes in hours."""

from __future__ import annotations

import posixpath
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

import numpy as np

from firecube.core.errors import Message
from firecube.core.zarr.layout import Hours, LayoutProfile, LayoutRefusal, LayoutRefusedError

if TYPE_CHECKING:
    from firecube.core.product.open import Product
    from firecube.maintenance.zarr.rechunk.source import _Source


def _hours_dimensions(profile: LayoutProfile) -> set[str]:
    """Return the dimension names any rule of *profile* sizes in hours."""
    names: set[str] = set()
    for rule in profile.rules:
        for sizes in (rule.layout.chunks, rule.layout.shards):
            if isinstance(sizes, Mapping):
                names.update(name for name, size in sizes.items() if isinstance(size, Hours))
    return names


def _time_coordinate(source: _Source, group: str, named: Any) -> str | None:
    """Return the one time coordinate of *group*: a 1-D array named after its own dimension.

    The coordinate holds datetimes, or numbers with ``units`` and a non-Gregorian
    ``calendar``. A coordinate the record names wins; two candidates give none. Numbers with
    ``units`` such as ``days since 1970-01-01`` and a Gregorian-like or missing ``calendar``
    do not qualify unless the record names the coordinate, so hours are refused on that axis.
    """
    from firecube.core.time.calendar import is_gregorian_like

    if isinstance(named, str) and named:
        return named
    found = []
    for path, array in source.arrays.items():
        name = posixpath.basename(path)
        if posixpath.dirname(path) != group or array.description.dimension_names != (name,):
            continue
        attributes = array.v3_document.get("attributes")
        attributes = attributes if isinstance(attributes, Mapping) else {}
        calendar = attributes.get("calendar")
        kind = np.dtype(array.description.dtype).kind
        encoded = (
            kind in "iuf"
            and "units" in attributes
            and isinstance(calendar, str)
            and bool(calendar.strip())
            and not is_gregorian_like(calendar)
        )
        if kind == "M" or encoded:
            found.append(name)
    return found[0] if len(found) == 1 else None


def _time_steps(product: Product, source: _Source, profile: LayoutProfile) -> dict[str, int]:
    """Return the seconds per step of each dimension the profile sizes in hours, where described.

    A ``regular_time`` group of the source's resolved-index record describes its time
    coordinate's dimension with its ``cadence_s``. A dimension counts when every array
    that carries it lies in a group that describes it with one cadence.

    Raises:
        LayoutRefusedError: Arrays carry a dimension sized in hours under two cadences, or
            under a cadence in one group and none in another.
    """
    hours = _hours_dimensions(profile)
    if not hours:
        return {}
    record = product.manager.find_index_record(product=product.label)
    groups = record.index.get("groups") if record is not None else None
    described: dict[str, tuple[str, int]] = {}
    for group, entry in groups.items() if isinstance(groups, Mapping) else ():
        if not isinstance(entry, Mapping) or entry.get("kind") != "regular_time":
            continue
        params = entry.get("params")
        params = params if isinstance(params, Mapping) else {}
        cadence = params.get("cadence_s")
        if not isinstance(cadence, int) or isinstance(cadence, bool) or cadence < 1:
            continue
        node = str(group).strip("/")
        dimension = _time_coordinate(source, node, params.get("coordinate"))
        if dimension is not None:
            described[node] = (dimension, cadence)
    seen: dict[str, dict[int | None, list[str]]] = {}
    for path, array in sorted(source.arrays.items()):
        for dimension in set(array.description.dimension_names or ()) & hours:
            entry = described.get(posixpath.dirname(path))
            cadence = entry[1] if entry is not None and entry[0] == dimension else None
            seen.setdefault(dimension, {}).setdefault(cadence, []).append(path)
    steps: dict[str, int] = {}
    refusals: list[LayoutRefusal] = []
    for dimension, by_cadence in sorted(seen.items()):
        cadences = sorted(by_cadence, key=lambda value: -1 if value is None else value)
        if len(cadences) == 1:
            if cadences[0] is not None:
                steps[dimension] = cadences[0]
            continue
        listed = "; ".join(
            f"{'no cadence' if cadence is None else f'{cadence} s'} for {', '.join(by_cadence[cadence])}"
            for cadence in cadences
        )
        refusals.append(
            LayoutRefusal(
                by_cadence[cadences[-1]][0],
                Message(
                    "Hours on {dimension!r} have no one step: the resolved-index record gives "
                    "{listed}. Give a step count instead.",
                    dimension=dimension,
                    listed=listed,
                ),
            )
        )
    if refusals:
        raise LayoutRefusedError(refusals)
    return steps
