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

"""Open a DuckDB connection with a fixed security lock-down.

`open_locked_connection` is the one door through which Firecube creates a DuckDB
connection. It sets the startup-only options, registers the optional fsspec
filesystem, runs the `SET` statements in a fixed order, closes external access
and locks the configuration. The statement order matters: `temp_directory` and
the other directories must be set before `enable_external_access` is `false`,
and the filesystem must be registered before the allow-list entries that name
its paths.

Written exceptions to the lock-down:

- `disabled_filesystems` is not set. DuckDB accepts any name for it, reads back an
  empty string, and `LocalFileSystem` breaks the lock-down itself, so its effect
  cannot be verified.
- `temp_file_encryption` is `false`. `true` needs the crypto module that only
  httpfs brings.
- The settings that httpfs adds do not exist on a connection without httpfs, and
  the lock-down forbids loading it.
- `max_execution_time` stays at its default. It is not a security setting.

Allow-list entries must have the same text form as the path a query uses.
`current_setting` normalises sizes: `400MB` reads back as `381.4 MiB`.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING

from firecube.core.errors import ConfigurationError, Message

if TYPE_CHECKING:
    import duckdb
    from fsspec import AbstractFileSystem

_IDENTIFIER_PART = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

# Keys of `duckdb.connect(config=...)` that `SET` refuses while the database runs.
_STARTUP_FIXED: dict[str, str | bool] = {
    "allow_unsigned_extensions": False,
    "allow_unredacted_secrets": False,
    "access_mode": "read_write",
    "disable_database_invalidation": False,
}

# `SET` statements with a fixed value, in execution order, grouped as in the lock-down.
_FIXED_STEPS: tuple[tuple[str, object], ...] = (
    # 3. Resource and storage behaviour.
    ("temp_file_encryption", False),
    ("external_file_cache_spill", False),
    ("fsync_mode", "STANDARD"),
    ("file_search_path", ""),
    # 4. Extension loading.
    ("autoinstall_known_extensions", False),
    ("autoload_known_extensions", False),
    ("allow_community_extensions", False),
    ("allow_extension_repositories", "forbidden"),
    ("allow_extensions_metadata_mismatch", False),
    ("allow_parser_override_extension", "DEFAULT"),
    ("dialect_compatibility_mode", "NONE"),
    ("custom_extension_repository", ""),
    ("autoinstall_extension_repository", ""),
    # 5. Secrets.
    ("allow_persistent_secrets", False),
    ("default_secret_storage", "memory"),
    # 6. Logging and profiling (`RESET enable_profiling` follows the last of these).
    ("redact_http_logs", True),
    ("enable_logging", False),
    ("logging_level", "ERROR"),
    ("logging_mode", "LEVEL_ONLY"),
    ("logging_sink", "memory"),
    ("enabled_log_types", ""),
    ("disabled_log_types", ""),
    ("log_query_path", ""),
    ("profiling_output", ""),
)

# 7. Proxy and legacy credentials.
_PROXY_STEPS: tuple[tuple[str, object], ...] = tuple(
    (name, "")
    for name in (
        "http_proxy",
        "http_proxy_username",
        "http_proxy_password",
        "password",
        "user",
        "username",
    )
)

# 8. Python replacement scans.
_PYTHON_STEPS: tuple[tuple[str, object], ...] = (
    ("python_enable_replacements", False),
    ("python_scan_all_frames", False),
)

LOCKED_SETTINGS: Mapping[str, object] = MappingProxyType(
    {
        **_STARTUP_FIXED,
        **dict(_FIXED_STEPS),
        **dict(_PROXY_STEPS),
        **dict(_PYTHON_STEPS),
        "allowed_configs": [],
        "enable_external_access": False,
        "lock_configuration": True,
    }
)
"""Every setting of the lock-down with a fixed value.

Settings that take the caller's value (directories, allow-lists, resource limits) are
absent, and so is `enable_profiling`, which the lock-down resets to its default.
`enable_logging` reads back as the integer `0`, which equals `False`.
"""


def quote_identifier(name: str) -> str:
    """Return `name` as a double-quoted SQL identifier, one quoted part per dotted part.

    Args:
        name: Identifier of letters, digits and underscores, not starting with a
            digit, optionally dotted (`schema.table`).

    Returns:
        The quoted identifier, such as `"schema"."table"`.

    Raises:
        ConfigurationError: A part is empty or has a character outside the pattern,
            including a trailing newline.
    """
    parts = name.split(".")
    if not all(_IDENTIFIER_PART.fullmatch(part) for part in parts):
        raise ConfigurationError(
            Message("{name!r} is not a plain SQL identifier.", name=name),
        )
    return ".".join(f'"{part}"' for part in parts)


def _literal(value: object) -> str:
    """Render a fixed value from this module as a SQL literal."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, list) and not value:
        return "[]"
    raise TypeError(f"unsupported lock-down value {value!r}")


def _set_fixed(settings: Sequence[tuple[str, object]]) -> list[tuple[str, str, list[object]]]:
    return [(n, f"SET {quote_identifier(n)} = {_literal(v)}", []) for n, v in settings]


def _set_bound(name: str, value: object) -> tuple[str, str, list[object]]:
    return (name, f"SET {quote_identifier(name)} = ?", [value])


def open_locked_connection(
    *,
    scratch: Path,
    database: Path | None = None,
    allowed_directories: Sequence[str] = (),
    allowed_paths: Sequence[str] = (),
    filesystem: AbstractFileSystem | None = None,
    memory_limit: str | None = None,
    threads: int | None = None,
    max_temp_directory_size: str | None = None,
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection, run the lock-down and return the locked connection.

    Args:
        scratch: Directory that receives `home/`, `extensions/`, `repository/`,
            `secrets/` and `tmp/`. Created when missing.
        database: Database file, or `None` for an in-memory database.
        allowed_directories: Directories and prefixes a query may read and write.
        allowed_paths: Files a query may read and write, in the text form queries use.
        filesystem: fsspec filesystem to register before the allow-lists are set.
        memory_limit: DuckDB memory limit such as `4GB`; the default when `None`.
        threads: DuckDB thread count; the default when `None`.
        max_temp_directory_size: Limit for spill files such as `4GB`; the default
            when `None`.

    Returns:
        A connection whose configuration is locked and whose external access is off.

    Raises:
        ConfigurationError: DuckDB refuses a value. The message names the setting,
            and the half-built connection is closed first.
    """
    import duckdb  # Module attribute call, so tests can monkeypatch `duckdb.connect`.

    directories = {
        name: scratch / name for name in ("home", "extensions", "repository", "secrets", "tmp")
    }
    for directory in directories.values():
        directory.mkdir(parents=True, exist_ok=True)

    config: dict[str, str | bool | int | float | list[str]] = {
        "allow_unsigned_extensions": _STARTUP_FIXED["allow_unsigned_extensions"],
        "allow_unredacted_secrets": _STARTUP_FIXED["allow_unredacted_secrets"],
        "extension_repository_directory": str(directories["repository"]),
        "access_mode": _STARTUP_FIXED["access_mode"],
        "disable_database_invalidation": _STARTUP_FIXED["disable_database_invalidation"],
    }
    try:
        connection = duckdb.connect(
            ":memory:" if database is None else str(database), config=config
        )
    except duckdb.Error as exc:
        raise _refusal("connect", exc) from exc

    current = "register_filesystem"
    try:
        steps: list[tuple[str, str, list[object]]] = [
            _set_bound("home_directory", str(directories["home"])),
            _set_bound("extension_directories", [str(directories["extensions"])]),
            _set_bound("secret_directory", str(directories["secrets"])),
            _set_bound("temp_directory", str(directories["tmp"])),
        ]
        for name, value in (
            ("memory_limit", memory_limit),
            ("threads", threads),
            ("max_temp_directory_size", max_temp_directory_size),
        ):
            if value is not None:
                steps.append(_set_bound(name, value))
        steps += _set_fixed(_FIXED_STEPS)
        steps.append(("enable_profiling", "RESET enable_profiling", []))
        steps += _set_fixed(_PROXY_STEPS)
        steps += _set_fixed(_PYTHON_STEPS)
        steps += _set_fixed([("allowed_configs", [])])
        steps.append(_set_bound("allowed_directories", list(allowed_directories)))
        steps.append(_set_bound("allowed_paths", list(allowed_paths)))
        steps += _set_fixed([("enable_external_access", False), ("lock_configuration", True)])

        if filesystem is not None:
            connection.register_filesystem(filesystem)
        for name, sql, params in steps:
            current = name
            if params:
                connection.execute(sql, params)
            else:
                connection.execute(sql)
    except duckdb.Error as exc:
        connection.close()
        raise _refusal(current, exc) from exc
    except BaseException:
        connection.close()
        raise
    return connection


def _refusal(setting: str, exc: Exception) -> ConfigurationError:
    return ConfigurationError(
        Message(
            "DuckDB refused the setting {setting}: {detail}",
            setting=setting,
            detail=str(exc),
        )
    )
