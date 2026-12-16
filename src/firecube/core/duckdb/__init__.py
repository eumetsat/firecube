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

"""DuckDB storage configuration and session bridge.

Import the public names from ``firecube.core.duckdb``.
"""

from firecube.core.duckdb.bridge import (
    _DUCKDB_OBSTORE_REMOTE_MESSAGE,
    duckdb_filesystem,
)
from firecube.core.duckdb.connection import (
    LOCKED_SETTINGS,
    open_locked_connection,
    quote_identifier,
)
from firecube.core.duckdb.io import DuckDBIO

__all__ = [
    "LOCKED_SETTINGS",
    "_DUCKDB_OBSTORE_REMOTE_MESSAGE",
    "DuckDBIO",
    "duckdb_filesystem",
    "open_locked_connection",
    "quote_identifier",
]
