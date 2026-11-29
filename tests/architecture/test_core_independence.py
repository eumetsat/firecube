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

"""Architecture constraint tests: Core Independence.

Enforces:
1. `firecube.core` must NOT import `firecube.ingestor`, `firecube.maintenance` or `firecube.plugins`.
2. `firecube.core` must NOT import `firecube._product` or `firecube.cli`: the public
   `Product` class and the command line sit above core. This module enforces the
   `firecube._product` half. The `firecube.cli` half is enforced by
   `test_cli_boundary.py::test_no_firecube_cli_import_below_cli`.
"""

import ast
from pathlib import Path

import pytest

# Adjust root relative to: tests/architecture/test_core_independence.py
# parent -> architecture, parent -> tests, parent -> root
PROJECT_ROOT = Path(__file__).parent.parent.parent


def get_imports(file_path: Path) -> list[str]:
    """Parse python file and return list of imported module names."""
    try:
        tree = ast.parse(file_path.read_text())
    except SyntaxError:
        return []

    imports = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imports.append(node.module)
    return imports


def get_product_imports(file_path: Path) -> list[str]:
    """Return the imports of a file that reach `firecube._product`, in every form.

    Relative imports are resolved against the package of the file (its directory, for
    a plain module and for an `__init__.py` alike). `from firecube import _product`
    and `from .. import _product` count. `firecube._products` does not.
    """
    try:
        tree = ast.parse(file_path.read_text())
    except SyntaxError:
        return []

    package = ["firecube", *file_path.relative_to(PROJECT_ROOT / "src" / "firecube").parent.parts]
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = package[: len(package) - (node.level - 1)] if node.level else []
            base = [*base, *(node.module.split(".") if node.module else [])]
            names = [".".join(base)] + [".".join([*base, alias.name]) for alias in node.names]
        else:
            continue
        found.extend(
            n for n in names if n == "firecube._product" or n.startswith("firecube._product.")
        )
    return found


def test_core_does_not_import_product():
    """Ensure no core module imports `firecube._product`."""
    core_dir = PROJECT_ROOT / "src" / "firecube" / "core"

    offenders = [
        f"{path.relative_to(PROJECT_ROOT)}: imports {imp}"
        for path in sorted(core_dir.rglob("*.py"))
        if "tests" not in path.parts
        for imp in get_product_imports(path)
    ]

    assert offenders == []


def test_core_independence():
    """Ensure firecube.core does not depend on ingestor or plugins."""
    core_dir = PROJECT_ROOT / "src" / "firecube" / "core"

    for path in core_dir.rglob("*.py"):
        if "tests" in path.parts:
            continue

        imports = get_imports(path)
        for imp in imports:
            # Allow purely string imports (typing) if necessary, but ast parser usually catches actual imports
            if (
                imp.startswith("firecube.ingestor") or "ingestor" in imp.split(".")
            ) and imp.startswith("firecube.ingestor"):
                pytest.fail(f"Layer violation in {path.relative_to(PROJECT_ROOT)}: imports {imp}")

            if imp.startswith("firecube.maintenance"):
                pytest.fail(f"Layer violation in {path.relative_to(PROJECT_ROOT)}: imports {imp}")

            if imp.startswith("firecube.plugins"):
                pytest.fail(f"Layer violation in {path.relative_to(PROJECT_ROOT)}: imports {imp}")
            if imp.split(".")[0] == "click":
                pytest.fail(f"Click violation in {path.relative_to(PROJECT_ROOT)}: imports {imp}")

            # Strict API usage check
            if "register_ingestor" in imp and "firecube.plugin_sdk" not in imp:
                pytest.fail(
                    f"API violation in {path.relative_to(PROJECT_ROOT)}: imports register_ingestor from {imp}. Must use firecube.plugin_sdk."
                )
