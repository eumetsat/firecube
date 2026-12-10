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

"""Reference pages must render from docstrings, not carry static API prose.

Invariant: a page under ``docs/reference/`` consists of mkdocstrings ``:::``
directives, short connective glue, and links. The behavior, constraints, and
examples of a public symbol live in that symbol's docstring, where they render
automatically and cannot drift from the code. A Python code fence on a
reference page is hand-maintained API prose by definition: it duplicates what
a docstring should say and goes stale silently (observed twice before this
guard existed: a failure-modes table naming the wrong exception class, and a
callable-payload rule contradicting the docstring).

To document an example, put it in the docstring's ``Examples:`` section and
let the existing ``:::`` directive render it. A page that genuinely needs an
inline fence must be listed in ``INTENTIONALLY_STATIC`` with a reason; the
list starts empty and every addition is a conscious exception.
"""

from __future__ import annotations

import dataclasses
import importlib
import re
import textwrap
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import griffe
import pytest
import yaml

pytestmark = pytest.mark.docs_static

_REPO_ROOT = Path(__file__).resolve().parents[2]
REFERENCE_DIR = _REPO_ROOT / "docs" / "reference"

# Reference pages allowed to carry Python code fences. Each entry needs a
# reason; remove the entry when the page's examples move into docstrings.
INTENTIONALLY_STATIC: dict[str, str] = {}


def test_reference_pages_carry_no_python_fences() -> None:
    offenders: list[str] = []
    for page in sorted(REFERENCE_DIR.rglob("*.md")):
        relative = page.relative_to(_REPO_ROOT).as_posix()
        if page.name in INTENTIONALLY_STATIC:
            continue
        for line_number, line in enumerate(page.read_text().splitlines(), start=1):
            if line.lstrip().startswith(("```python", "```py")):
                offenders.append(f"{relative}:{line_number}")
    assert not offenders, (
        "Python code fences on reference pages are hand-maintained API prose "
        "and drift from the code. Move the example into the documented "
        "symbol's docstring (Examples: section) so the existing ':::' "
        "directive renders it, or add the page to INTENTIONALLY_STATIC with "
        f"a reason. Offenders: {offenders}"
    )


def test_static_allowlist_stays_current() -> None:
    stale = [name for name in INTENTIONALLY_STATIC if not (REFERENCE_DIR / name).exists()]
    assert not stale, f"INTENTIONALLY_STATIC lists pages that no longer exist: {stale}"


_DIRECTIVE = re.compile(r"^::: (firecube\.[\w.]+)[ \t]*\n((?:[ \t]+.*\n|[ \t]*\n)*)", re.MULTILINE)


def _private_segment(path: str) -> bool:
    return any(seg.startswith("_") and not seg.startswith("__") for seg in path.split("."))


def _mkdocs_python_options() -> dict[str, Any]:
    loader = type("Loader", (yaml.SafeLoader,), {})
    loader.add_multi_constructor("", lambda *_: None)  # ignore !!python/name tags
    config = yaml.load((_REPO_ROOT / "mkdocs.yml").read_text(encoding="utf-8"), loader)
    for plugin in config["plugins"]:
        if isinstance(plugin, dict) and "mkdocstrings" in plugin:
            return plugin["mkdocstrings"]["handlers"]["python"].get("options", {})
    return {}


def _shown(expr: Any, mode: str) -> Iterator[str]:
    """Yield the names the installed expression template displays under ``annotations_path``."""
    if isinstance(expr, griffe.ExprName):
        yield {"brief": expr.canonical_name, "source": expr.name, "full": expr.canonical_path}[mode]
    elif isinstance(expr, griffe.ExprAttribute) and mode == "brief":
        yield from _shown(expr.last, "brief")
    elif isinstance(expr, griffe.ExprAttribute) and mode == "full":
        yield from _shown(expr.values[0], "full")
        for value in expr.values[1:]:
            yield from _shown(value, "brief")
    elif isinstance(expr, griffe.Expr):
        for element in expr:
            yield from _shown(element, mode)


def _names(expr: Any) -> Iterator[griffe.ExprName]:
    """Yield every referenced symbol of an expression; a dotted reference is its last name."""
    if isinstance(expr, griffe.ExprAttribute):
        yield from _names(expr.last)
    elif isinstance(expr, griffe.ExprName):
        yield expr
    elif isinstance(expr, griffe.Expr):
        for element in expr:
            yield from _names(element)


def test_python_api_page_renders_no_private_names() -> None:
    """The Python API page must not show a private name in a base, signature or default.

    The check reads the griffe model offline and selects members, overloads and
    bases the way the installed mkdocstrings-python handler does: handler
    defaults, then the handler options of ``mkdocs.yml``, then each directive's
    options. A name counts as private when the text the renderer displays for it
    has a dotted segment that starts with exactly one underscore.
    """
    # The docs dependency group only: import here so the fast lane still collects this file.
    from mkdocstrings_handlers.python._internal.config import PythonOptions
    from mkdocstrings_handlers.python._internal.rendering import do_filter_objects

    model = griffe.load("firecube", search_paths=[str(_REPO_ROOT / "src")], submodules=True)
    pages = [REFERENCE_DIR / "python-api.md", *sorted((REFERENCE_DIR / "python-api").glob("*.md"))]
    page = "\n".join(path.read_text(encoding="utf-8") for path in pages)
    offenders: list[str] = []
    visited = 0

    # A firecube type is public when it is in one of the three export lists. Objects are
    # compared by identity, so a re-export under another module path still counts.
    lists = ("firecube", "firecube.plugin_sdk", "firecube.errors")
    modules = [importlib.import_module(n) for n in lists]
    exported = [getattr(m, n) for m in modules for n in getattr(m, "__all__", ())]

    def is_exported(path: str) -> bool:
        parts = path.split(".")
        for cut in range(len(parts), 0, -1):
            try:
                target: Any = importlib.import_module(".".join(parts[:cut]))
            except ImportError:
                continue
            for attr in parts[cut:]:
                target = getattr(target, attr, None)
            return any(target is item for item in exported)
        return False

    # A family is firecube.Product or a Product* class in firecube.__all__, ProductRecords
    # included. A Product* dataclass (ProductLocation) is a result record, not a family.
    families = {
        f"firecube.{name}"
        for name in importlib.import_module("firecube").__all__
        if name.startswith("Product")
        and not dataclasses.is_dataclass(getattr(importlib.import_module("firecube"), name))
    }

    # The one exemption: the two StorageDriverConfig constructors take a StorageConfig.
    exempt = (
        "StorageDriverConfig.from_storage_config",
        "StorageDriverConfig.from_storage_config_or_default",
    )

    # Any: the library types its options object as a bare PydanticDataclass without the fields.
    def visit(obj: Any, opts: Any, where: str, root: bool) -> None:
        nonlocal visited
        visited += 1

        # The fields of a result record render without their field-only types being exported.
        field = obj.is_attribute and obj.parent.is_class and where.rsplit(".", 1)[0] not in families

        def check(expr: Any, label: str) -> None:
            names = _shown(expr, opts.annotations_path)
            offenders.extend(f"{where}{label}: {n}" for n in names if _private_segment(n))
            for expr_name in () if field else _names(expr):
                path = expr_name.canonical_path
                # griffe resolves a bare `datetime` in SpanInfo to its own property of that name.
                path = "datetime.datetime" if path.endswith(".SpanInfo.datetime") else path
                if (
                    path.startswith("firecube.")
                    and not is_exported(path)
                    and not (
                        path == "firecube.core.config.StorageConfig" and where.endswith(exempt)
                    )
                ):
                    offenders.append(f"{where}{label}: {path} is in no export list")

        if obj.is_class and opts.show_bases:
            for base in obj.bases:
                check(base, " base")
        if obj.is_class and where in families:
            # A rendered family or ProductRecords __init__ is itself an offender; a result lists fields.
            inits = {k: v for k, v in obj.all_members.items() if k == "__init__"}
            members = opts.members if root else None
            if do_filter_objects(inits, filters=opts.filters, members_list=members):
                offenders.append(f"{where}.__init__ is rendered")
        if obj.is_function:
            shown = list(obj.overloads or []) if opts.show_overloads else []
            if not (shown and opts.overloads_only):
                shown.append(obj)
            for fn in shown:
                for param in fn.parameters:
                    check(param.annotation, f"({param.name}) annotation")
                    check(param.default, f"({param.name}) default")
                check(fn.returns, " return")
        if obj.is_attribute:
            check(obj.annotation, " annotation")
        if not (obj.is_class or obj.is_module):
            return
        members = opts.members if root else None
        for kind in ("attributes", "type_aliases", "classes", "functions"):
            for child in do_filter_objects(
                getattr(obj, kind),
                filters=opts.filters,
                members_list=members,
                inherited_members=opts.inherited_members,
                keep_no_docstrings=opts.show_if_no_docstring,
            ):
                if (
                    opts.filters == "public"
                    or members is not None
                    or not child.is_imported
                    or child.is_public
                ):
                    visit(child, opts, f"{where}.{child.name}", False)

    targets = _DIRECTIVE.findall(page)
    for path, block in targets:
        local = (yaml.safe_load(textwrap.dedent(block)) or {}).get("options", {})
        opts = PythonOptions.from_data(**{**_mkdocs_python_options(), **local})  # pyright: ignore[reportAttributeAccessIssue]
        visit(model[path.removeprefix("firecube.")], opts, path, True)

    assert targets and visited, "the check inspected nothing"
    assert not offenders, (
        f"the Python API pages render private names ({len(targets)} ::: targets, "
        f"{visited} objects inspected): {sorted(set(offenders))}"
    )
