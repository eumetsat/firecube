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

"""The precedence rules the commands apply before they open a product.

The product label, the slot window and the storage settings come from flags, the
configuration file and the process environment. None of the three imports Click.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from firecube.core.config import StorageConfig, build_storage_config, load_config_file
from firecube.core.errors import (
    ConfigurationError,
    Message,
    MissingProductNameError,
    Param,
    SlotWindowError,
)
from firecube.core.runtime import (
    export_storage_config_to_env,
    identity_from_storage_config,
    set_global_storage_config,
)

# The slot-window lines keep the logger name they had in the core, which log filters match.
log = logging.getLogger("firecube.core.runtime")


def resolve_product_name(
    flag: str | None, config_value: str | None, plugin_value: str | None, plugin: str
) -> str:
    """Return the product label from the first source that names one.

    Precedence: `flag`, then `config_value`, then `plugin_value`. The caller reads each source.

    Raises:
        ConfigurationError: `flag` is an empty string.
        MissingProductNameError: No source names a label. `plugin` is the plugin name it reports.
    """
    if flag == "":
        raise ConfigurationError(
            Message(
                "{name} was provided but is empty. Either omit it (use plugin "
                "PRODUCT_NAME or config default_product_name), or provide a non-empty value.",
                name=Param("product_name"),
            )
        )
    name = flag or config_value or plugin_value
    if not name:
        raise MissingProductNameError(plugin)
    return str(name)


def resolve_storage_config(
    *,
    config_file: Path | str | None = None,
    env: Mapping[str, str] = os.environ,  # type: ignore[assignment]
    overrides: dict[str, Any] | None = None,
    export_env: bool = False,
    set_global: bool = True,
) -> StorageConfig:
    """Resolve the storage settings from the configuration file, `env` and `overrides`.

    `build_storage_config` applies the precedence. `export_env` publishes the result to
    `os.environ`; `set_global` makes it the process-wide storage configuration.

    Raises:
        ValueError: The resolved settings are invalid.
    """
    cfg = load_config_file(config_file)
    storage_config = build_storage_config(cfg, env, overrides or {})
    storage_config.validate()

    if set_global:
        set_global_storage_config(storage_config)
    if export_env:
        identity = identity_from_storage_config(storage_config)
        export_storage_config_to_env(storage_config, identity)

    return storage_config


def _parse_slot_int(value: str, *, name: str) -> int:
    try:
        return int(value)
    except ValueError as exc:
        raise SlotWindowError(f"{name} must be an integer, got {value!r}") from exc


def resolve_slot_window(
    cli_slot_start: int | None,
    cli_slot_end: int | None,
    cli_slot_size: int | None,
    cli_slot_group: str | None,
    *,
    env: Mapping[str, str],
) -> tuple[int | None, int | None, str | None]:
    """Resolve ``(slot_start, slot_end, slot_group)`` from CLI values and ``env``.

    Window precedence: CLI start and end, then ``FIRECUBE_SLOT_START`` with
    ``FIRECUBE_SLOT_END``, then ``JOB_COMPLETION_INDEX`` times the CLI slot size
    or ``FIRECUBE_SLOT_SIZE``, then no window. The group is the CLI value, then a
    non-blank ``FIRECUBE_SLOT_GROUP``, then ``None``.

    Raises:
        SlotWindowError: Only one CLI bound is given, or an env value is not an integer.
    """
    if (cli_slot_start is None) ^ (cli_slot_end is None):
        raise SlotWindowError(
            Message(
                "{start} and {end} must be provided together",
                start=Param("slot_start"),
                end=Param("slot_end"),
            )
        )

    slot_group = cli_slot_group
    env_slot_group = env.get("FIRECUBE_SLOT_GROUP")
    if slot_group is None and env_slot_group is not None and env_slot_group.strip():
        slot_group = env_slot_group

    if cli_slot_start is not None and cli_slot_end is not None:
        return cli_slot_start, cli_slot_end, slot_group

    env_slot_start = env.get("FIRECUBE_SLOT_START")
    env_slot_end = env.get("FIRECUBE_SLOT_END")
    if env_slot_start is not None and env_slot_end is not None:
        start = _parse_slot_int(env_slot_start, name="FIRECUBE_SLOT_START")
        end = _parse_slot_int(env_slot_end, name="FIRECUBE_SLOT_END")
        log.info(
            "slot_range resolved from env vars FIRECUBE_SLOT_START/END: [%s, %s)",
            start,
            end,
        )
        return start, end, slot_group

    job_completion_index = env.get("JOB_COMPLETION_INDEX")
    if job_completion_index is None:
        return None, None, slot_group

    slot_size = cli_slot_size
    if slot_size is None:
        env_slot_size = env.get("FIRECUBE_SLOT_SIZE")
        if env_slot_size is not None:
            slot_size = _parse_slot_int(env_slot_size, name="FIRECUBE_SLOT_SIZE")
    if slot_size is None:
        log.warning("JOB_COMPLETION_INDEX detected but no slot size; parallel mode NOT activated")
        return None, None, slot_group

    index = _parse_slot_int(job_completion_index, name="JOB_COMPLETION_INDEX")
    start = index * slot_size
    end = (index + 1) * slot_size
    log.info(
        "slot_range resolved from JOB_COMPLETION_INDEX=%s * slot_size=%s: [%s, %s)",
        index,
        slot_size,
        start,
        end,
    )
    return start, end, slot_group
