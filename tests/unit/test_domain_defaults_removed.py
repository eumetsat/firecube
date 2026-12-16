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

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from firecube.core.zarr.layers import DEFAULT_MULTIRES_RESOLUTIONS, build_multires_layers


@pytest.mark.unit
def test_invalid_resolutions_string_raises_value_error() -> None:
    session = MagicMock()
    with pytest.raises(ValueError, match="Invalid resolutions"):
        build_multires_layers(
            "file:///tmp/fake.zarr",
            session=session,
            resolutions="not_a_number",  # pyright: ignore[reportArgumentType]
        )


@pytest.mark.unit
def test_empty_resolutions_string_raises_value_error() -> None:
    session = MagicMock()
    with pytest.raises(ValueError, match="Invalid resolutions"):
        build_multires_layers(
            "file:///tmp/fake.zarr",
            session=session,
            resolutions=",,,",  # pyright: ignore[reportArgumentType]
        )


@pytest.mark.unit
def test_no_fwi_fallback_on_root_open_failure() -> None:
    session = MagicMock()
    session.zarr.open_dataset.side_effect = Exception("cannot open root")

    with pytest.raises(ValueError, match="Cannot open root dataset"):
        build_multires_layers(
            "file:///tmp/fake.zarr",
            session=session,
            group=None,
            strict=True,
        )

    for call in session.zarr.open_dataset.call_args_list:
        _, kwargs = call
        assert kwargs.get("group") != "FWI", "FWI fallback must not be attempted"


@pytest.mark.unit
def test_default_multires_resolutions_constant_is_single_source() -> None:
    assert DEFAULT_MULTIRES_RESOLUTIONS == (1.0, 0.5)
