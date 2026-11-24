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

"""Read the stored keys of layout `ledger-v1` under `.firecube/` of a local store.

Rows that pin the layout read the documents themselves: one attempt marker per file under
`attempts/`, one ledger entry per file under `ledger/<shard>/`, and `schema.json`. A reader
here uses no firecube code, so a row cannot repeat the code's reading of its own keys.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "stores"


def _documents(directory: Path) -> list[dict[str, Any]]:
    return [json.loads(p.read_text()) for p in sorted(directory.rglob("*.json"))]


def schema_doc(store: Path) -> dict[str, Any]:
    """Return the parsed `.firecube/schema.json` of ``store``."""
    return json.loads((store / ".firecube" / "schema.json").read_text())


def attempt_markers(store: Path) -> list[dict[str, Any]]:
    """Return the attempt markers `{run_id, attempt, hb, seen, op, tomb}` of ``store``."""
    return _documents(store / ".firecube" / "attempts")


def ledger_entries(store: Path) -> list[dict[str, Any]]:
    """Return the ledger entries of ``store`` in number order."""
    return _documents(store / ".firecube" / "ledger")
