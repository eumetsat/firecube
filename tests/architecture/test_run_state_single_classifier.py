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

"""One module classifies a run record: a new module file, because no architecture test checks run status.

A status comparison or a parse-error handler for ``run.json`` or a run segment outside
``core/controlplane/_run_state.py`` is a second classifier, and two classifiers disagree on damaged runs.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path

import pytest

CLASSIFIER = Path("src/firecube/core/controlplane/_run_state.py")
STATUS_LITERALS = frozenset(
    {"complete", "failed", "abandoned", "started", "orphaned", "unknown", "journaled"}
)
FINISHED_STATUSES = frozenset({"complete", "failed", "abandoned"})
CATCHES_PARSE_ERRORS = frozenset(
    {"JSONDecodeError", "ValueError", "UnicodeDecodeError", "Exception", "BaseException"}
)
# An identifier or string with a path token names a location of a run record; with a record token, a record.
PATH_TOKENS = ("run.json", "segment")
RECORD_TOKENS = ("run_entry", "run_info")
READ_CALLS = frozenset(
    {"read", "read_bytes", "read_text", "readline", "readlines", "cat", "cat_file", "open"}
)
CONVERSIONS = frozenset({"int", "float", "fromisoformat"})
PARSE_HINTS = ("parse", "from_entry")
COLLECTIONS = frozenset({"frozenset", "set", "tuple", "list"})


def _assignments(node: ast.AST) -> Iterator[tuple[ast.expr, ast.expr]]:
    """Every (target, value) binding under ``node``: assignments, ``with ... as``, ``for``, ``:=``."""
    for n in _walk_scope(node):
        if isinstance(n, ast.Assign):
            for target in n.targets:
                yield target, n.value
        elif isinstance(n, ast.AnnAssign):
            if n.value is not None:
                yield n.target, n.value
        elif isinstance(n, ast.NamedExpr):
            yield n.target, n.value
        elif isinstance(n, (ast.For, ast.AsyncFor)):
            yield n.target, n.iter
        elif isinstance(n, (ast.With, ast.AsyncWith)):
            for item in n.items:
                if item.optional_vars is not None:
                    yield item.optional_vars, item.context_expr


def _walk_scope(scope: ast.AST) -> Iterator[ast.AST]:
    """``ast.walk`` that does not enter a nested function, so a name belongs to one scope."""
    todo = list(ast.iter_child_nodes(scope))
    yield scope
    while todo:
        node = todo.pop()
        yield node
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            todo.extend(ast.iter_child_nodes(node))


def _target_names(target: ast.expr) -> list[str]:
    return [n.id for n in ast.walk(target) if isinstance(n, ast.Name)]


def _functions(tree: ast.Module) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    return [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]


def _scopes(tree: ast.Module) -> list[ast.AST]:
    return [tree, *_functions(tree)]


def _callee(call: ast.Call) -> str:
    func = call.func
    return (
        func.id
        if isinstance(func, ast.Name)
        else func.attr
        if isinstance(func, ast.Attribute)
        else ""
    )


# ---------------------------------------------------------------------------------------------------
# Status comparisons
# ---------------------------------------------------------------------------------------------------


def _is_status_read(node: ast.expr, aliases: set[str]) -> bool:
    """``status``, ``x.status``, ``x["status"]``, ``x.get("status")``, ``str(...)`` of one, or an alias."""
    if isinstance(node, ast.Name):
        return node.id == "status" or node.id in aliases
    if isinstance(node, ast.Attribute):
        return node.attr == "status"
    if isinstance(node, ast.Subscript):
        return isinstance(node.slice, ast.Constant) and node.slice.value == "status"
    if isinstance(node, ast.Call):
        if isinstance(node.func, ast.Attribute) and node.func.attr == "get":
            return (
                bool(node.args)
                and isinstance(node.args[0], ast.Constant)
                and node.args[0].value == "status"
            )
        if isinstance(node.func, ast.Name) and node.func.id == "str" and node.args:
            return _is_status_read(node.args[0], aliases)
    return False


def _status_aliases(scope: ast.AST) -> set[str]:
    """Names bound from a status read in this scope, so ``outcome = rec.get("status")`` is followed."""
    aliases: set[str] = set()
    changed = True
    while changed:
        changed = False
        for target, value in _assignments(scope):
            if _is_status_read(value, aliases):
                for name in _target_names(target):
                    if name not in aliases:
                        aliases.add(name)
                        changed = True
    return aliases


def _status_literals(node: ast.expr, env: dict[str, set[str]]) -> set[str]:
    """Status strings a literal, a name bound to literals, or a collection or dict of them holds."""
    if isinstance(node, ast.Constant):
        return {node.value} & STATUS_LITERALS if isinstance(node.value, str) else set()
    if isinstance(node, ast.Name):
        return env.get(node.id, set())
    if isinstance(node, (ast.Set, ast.Tuple, ast.List)):
        return _only_statuses(node.elts, env)
    if isinstance(node, ast.Dict):
        return _only_statuses([k for k in node.keys if k is not None], env)
    if isinstance(node, ast.Call) and _callee(node) in COLLECTIONS and node.args:
        return set().union(*(_status_literals(a, env) for a in node.args))
    return set()


def _only_statuses(items: list[ast.expr], env: dict[str, set[str]]) -> set[str]:
    """The statuses of a collection whose every member is one; a mixed one, such as span states, is not."""
    members = [_status_literals(item, env) for item in items]
    return set().union(*members) if members and all(members) else set()


def _literal_bindings(scope: ast.AST) -> dict[str, set[str]]:
    """Names bound to status literals or collections of them, in module or function scope."""
    env: dict[str, set[str]] = {}
    for _ in range(3):  # a collection may be built from an earlier constant
        for target, value in _assignments(scope):
            if not isinstance(target, ast.Name):
                continue
            found = _status_literals(value, env)
            if found:
                env[target.id] = found
    return env


def _status_comparisons(tree: ast.Module, constants: dict[str, set[str]]) -> list[tuple[int, str]]:
    """Comparisons, memberships and lookups that classify a run by status, found by binding.

    ``constants`` holds status literals and collections bound at module level elsewhere in the package,
    for a name imported from another module. A dict of status keys that is never compared with or looked
    up by a status read is not reported.
    """
    found: set[tuple[int, str]] = set()
    module_env = {**constants, **_literal_bindings(tree)}
    for scope in _scopes(tree):
        env = {**module_env, **(_literal_bindings(scope) if scope is not tree else {})}
        aliases = _status_aliases(scope)
        for node in _walk_scope(scope):
            if isinstance(node, ast.Compare):
                operands = [node.left, *node.comparators]
                if any(_is_status_read(o, aliases) for o in operands):
                    hits = set().union(*(_status_literals(o, env) for o in operands))
                    if hits:
                        found.add((node.lineno, f"compares a status with {sorted(hits)}"))
            elif isinstance(node, ast.Subscript) and _is_status_read(node.slice, aliases):
                if hits := _status_literals(node.value, env):
                    found.add((node.lineno, f"looks a status up in a dict keyed on {sorted(hits)}"))
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "get"
                and node.args
                and _is_status_read(node.args[0], aliases)
                and (hits := _status_literals(node.func.value, env))
            ):
                found.add((node.lineno, f"looks a status up in a dict keyed on {sorted(hits)}"))
            elif isinstance(node, (ast.Call, ast.BoolOp)) and (
                hits := _defaulted_status(node, aliases, env)
            ):
                found.add((node.lineno, f"reads an absent status as {sorted(hits)}"))
    return sorted(found)


def _defaulted_status(node: ast.AST, aliases: set[str], env: dict[str, set[str]]) -> set[str]:
    """The finished state a status read falls back to: ``get("status", "complete")`` or ``... or "complete"``.

    A record without a status is damaged. A read that gives it a finished state makes it a run
    that completed, so the default is a second classification of the record.
    """
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "get"
        and len(node.args) == 2
        and _is_status_read(node, aliases)
    ):
        return _status_literals(node.args[1], env) & FINISHED_STATUSES
    if (
        isinstance(node, ast.BoolOp)
        and isinstance(node.op, ast.Or)
        and _is_status_read(node.values[0], aliases)
    ):
        return set().union(*(_status_literals(v, env) for v in node.values[1:])) & FINISHED_STATUSES
    return set()


# ---------------------------------------------------------------------------------------------------
# Parse-error handlers around a run record
# ---------------------------------------------------------------------------------------------------


def _identifier_texts(node: ast.AST) -> Iterator[str]:
    for n in ast.walk(node):
        if isinstance(n, ast.Constant) and isinstance(n.value, str):
            yield n.value
        elif isinstance(n, ast.Name):
            yield n.id
        elif isinstance(n, ast.Attribute):
            yield n.attr
        elif isinstance(n, ast.arg):
            yield n.arg


def _names_path(node: ast.AST) -> bool:
    """The expression names ``run.json`` or a segment: a location, not content."""
    return any(t in text for text in _identifier_texts(node) for t in PATH_TOKENS)


def _names_record(node: ast.AST) -> bool:
    """The expression names a run entry or run info: an object already read from a run record."""
    return any(t in text for text in _identifier_texts(node) for t in RECORD_TOKENS)


class _Taint:
    """Two kinds of run-derived name in one scope, kept apart.

    ``paths`` hold a location of a run record, a URI or anything derived from one, such as the metadata
    ``fs.info`` returns for it. ``content`` holds bytes or text read from a location, a run entry, and
    values parsed out of them. Only content is a run record that a handler can classify.
    """

    def __init__(self) -> None:
        self.paths: set[str] = set()
        self.content: set[str] = set()

    def is_path(self, node: ast.AST) -> bool:
        return _names_path(node) or any(
            isinstance(n, ast.Name) and n.id in self.paths for n in ast.walk(node)
        )

    def is_content(self, node: ast.AST) -> bool:
        if _names_record(node):
            return True
        for n in ast.walk(node):
            if isinstance(n, ast.Name) and n.id in self.content:
                return True
            if isinstance(n, ast.Call) and _callee(n) in READ_CALLS:
                receiver = n.func.value if isinstance(n.func, ast.Attribute) else None
                inputs = [*n.args, *(k.value for k in n.keywords)]
                if any(self.is_path(x) for x in inputs):
                    return True
                if receiver is not None and self.is_content(receiver):
                    return True
        return False


def _is_json_load(call: ast.Call) -> bool:
    return _callee(call) in {"loads", "load"}


def _loop_variable_taint(scope: ast.AST, taint: _Taint) -> bool:
    """A loop over names that skips every one but ``run.json`` iterates run record locations.

    The test is a comparison with ``"run.json"`` of a name derived from the loop variable, as in
    ``leaf = name.partition("/")[2]`` then ``if leaf != "run.json": continue``.
    """
    changed = False
    for loop in (n for n in _walk_scope(scope) if isinstance(n, (ast.For, ast.AsyncFor))):
        derived = set(_target_names(loop.target))
        for _ in range(3):
            for target, value in _assignments(loop):
                if any(isinstance(n, ast.Name) and n.id in derived for n in ast.walk(value)):
                    derived.update(_target_names(target))
        names_run_json = any(
            isinstance(c, ast.Compare)
            and any(isinstance(n, ast.Constant) and n.value == "run.json" for n in ast.walk(c))
            and any(isinstance(n, ast.Name) and n.id in derived for n in ast.walk(c))
            for c in ast.walk(loop)
        )
        if names_run_json:
            new = set(_target_names(loop.target)) - taint.paths
            taint.paths |= new
            changed = changed or bool(new)
    return changed


def _taint(tree: ast.Module) -> dict[ast.AST, _Taint]:
    """Per scope, the names that hold a run record location or run record content.

    A name is content when it is bound from a read call on a location, from a run entry, or from content;
    it is a location when it is bound from an expression that names ``run.json`` or a segment, or from a
    location. A module function called with such an argument takes it as a parameter of the same kind,
    which is how ``_read_json(fs, d.join("run.json"))`` reaches the ``json.loads`` inside ``_read_json``.
    Filesystem metadata, such as ``fs.info(path)`` and an mtime, derives from a location and so stays a
    location: parsing it is not parsing a run record.
    """
    functions = {f.name: f for f in _functions(tree)}
    taints: dict[ast.AST, _Taint] = {scope: _Taint() for scope in _scopes(tree)}
    for f in functions.values():
        # A function named for a run record location, such as ``read_run_segment``, takes locations.
        named = _names_path(ast.Constant(f.name))
        for a in f.args.args + f.args.kwonlyargs:
            if named or _names_path(a):
                taints[f].paths.add(a.arg)
            if _names_record(a):
                taints[f].content.add(a.arg)
    changed = True
    while changed:
        changed = False
        for scope, taint in taints.items():
            before = len(taint.paths) + len(taint.content)
            changed = _loop_variable_taint(scope, taint) or changed
            for target, value in _assignments(scope):
                if taint.is_content(value):
                    taint.content.update(_target_names(target))
                if taint.is_path(value):
                    taint.paths.update(_target_names(target))
            for call in (n for n in _walk_scope(scope) if isinstance(n, ast.Call)):
                callee = functions.get(_callee(call))
                if callee is None:
                    continue
                params = [a.arg for a in callee.args.args]
                if params and params[0] in {"self", "cls"} and isinstance(call.func, ast.Attribute):
                    params = params[1:]
                passed = [*zip(params, call.args, strict=False)]
                passed += [(kw.arg, kw.value) for kw in call.keywords if kw.arg]
                for param, arg in passed:
                    target = taints[callee]
                    if taint.is_content(arg) and param not in target.content:
                        target.content.add(param)
                        changed = True
                    if taint.is_path(arg) and param not in target.paths:
                        target.paths.add(param)
                        changed = True
            changed = changed or len(taint.paths) + len(taint.content) != before
    return taints


def _parsing_helpers(tree: ast.Module) -> set[str]:
    """Names of module functions that parse: they call ``json.load(s)``, a conversion, or such a helper."""
    helpers: set[str] = set()
    functions = _functions(tree)
    changed = True
    while changed:
        changed = False
        for f in functions:
            if f.name in helpers:
                continue
            for call in (n for n in _walk_scope(f) if isinstance(n, ast.Call)):
                if _is_json_load(call) or _callee(call) in CONVERSIONS | helpers:
                    helpers.add(f.name)
                    changed = True
                    break
    return helpers


def _handler_names(handler: ast.ExceptHandler) -> set[str]:
    if handler.type is None:
        return {"BaseException"}
    types = handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
    return {
        t.attr if isinstance(t, ast.Attribute) else t.id
        for t in types
        if isinstance(t, (ast.Name, ast.Attribute))
    }


def _read_error_handlers(tree: ast.Module) -> list[tuple[int, str]]:
    """Handlers that catch a parse failure of a run record, found by what the ``try`` body does.

    The protected body must parse run record content: ``json.load(s)`` of bytes read from run.json or a
    segment, a field conversion of a record, or a call to a parsing helper with such an argument. A body
    that only opens a file or lists a directory is a storage read, and a parse of something else, such as
    ``int(config["retries"])``, a filesystem timestamp or a name that merely sits in a loop beside the
    text "run.json", is not a classification.
    """
    functions = {f.name for f in _functions(tree)}
    helpers = _parsing_helpers(tree)
    taints = _taint(tree)
    found: list[tuple[int, str]] = []

    def parses_run_record(body: list[ast.stmt], taint: _Taint) -> bool:
        for call in (n for stmt in body for n in ast.walk(stmt) if isinstance(n, ast.Call)):
            name = _callee(call)
            derived = any(
                taint.is_content(a) for a in [*call.args, *(k.value for k in call.keywords)]
            )
            if derived and (
                _is_json_load(call)
                or name in CONVERSIONS
                or (name in functions and name in helpers)
                or any(hint in name for hint in PARSE_HINTS)
            ):
                return True
        return False

    def visit(node: ast.AST, scope: ast.AST) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            scope = node
        if isinstance(node, ast.Try) and parses_run_record(node.body, taints[scope]):
            found.extend(
                (handler.lineno, f"catches {sorted(caught)} around a run record parse")
                for handler in node.handlers
                if (caught := _handler_names(handler) & CATCHES_PARSE_ERRORS)
            )
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(tree, tree)
    return found


def _module_constants(tree: ast.Module) -> dict[str, set[str]]:
    return _literal_bindings_top_level(tree)


def _literal_bindings_top_level(tree: ast.Module) -> dict[str, set[str]]:
    env: dict[str, set[str]] = {}
    for _ in range(3):
        for node in tree.body:
            if isinstance(node, ast.Assign):
                targets, value = node.targets, node.value
            elif isinstance(node, ast.AnnAssign) and node.value is not None:
                targets, value = [node.target], node.value
            else:
                continue
            if found := _status_literals(value, env):
                env.update({t.id: found for t in targets if isinstance(t, ast.Name)})
    return env


def classify_findings(source: str, constants: dict[str, set[str]] | None = None) -> list[str]:
    """Every second-classifier finding in one module's source text."""
    tree = ast.parse(source)
    found = _status_comparisons(tree, constants or {}) + _read_error_handlers(tree)
    return [f"{line}: {why}" for line, why in sorted(found)]


GATE_MUST_FAIL = {
    "direct_status": 'def f(record):\n    return record.get("status") == "complete"\n',
    "aliased_status": 'def f(record):\n    outcome = record.get("status")\n    return outcome == "complete"\n',
    "named_terminal_set": 'TERMINAL = {"complete", "failed", "abandoned"}\ndef f(record):\n    return record.status in TERMINAL\n',
    "local_terminal_tuple": 'def f(record):\n    done = ("complete", "failed")\n    return record.status not in done\n',
    "dict_lookup_by_status": 'EVENTS = {"complete": 1, "failed": 2}\ndef f(record):\n    return EVENTS[record.status]\n',
    "aliased_read": 'def read_record(fs, run_dir):\n    uri = run_dir.join("run.json")\n    try:\n        return json.loads(fs.read_bytes(uri))\n    except ValueError:\n        return None\n',
    "helper_reached_through_caller": 'def labels(fs, d):\n    return _read_json(fs, d.join("run.json"))\n\ndef _read_json(fs, uri):\n    raw = fs.read_bytes(uri)\n    try:\n        payload = json.loads(raw)\n    except ValueError:\n        return None\n    return payload\n',
    "segment_line_parse": "def read_run_segment(fs, path):\n    with fs.open(path) as handle:\n        text = handle.read()\n    for line in text.splitlines():\n        try:\n            event = json.loads(line)\n        except json.JSONDecodeError:\n            continue\n",
    "run_loop_parse": 'def f(zf, names):\n    for name in names:\n        if name != "run.json":\n            continue\n        try:\n            payload = json.loads(zf.read(name))\n        except ValueError:\n            continue\n',
    "field_conversion": 'def f(run_entry):\n    try:\n        return float(run_entry["started"])\n    except Exception:\n        return None\n',
}
GATE_MUST_PASS = {
    "task_status": 'def f(task_status):\n    return task_status == "complete"\n',
    "captions_never_compared": 'CAPTIONS = {"complete": "Done", "failed": "Retry"}\ndef f(x):\n    return CAPTIONS[x]\n',
    "final_state": 'def f(final_state):\n    return final_state == "complete"\n',
    "kind": 'def f(self):\n    return self.kind == "complete"\n',
    "unrelated_value_error": 'def f(segments, config):\n    for segment in segments:\n        try:\n            count = int(config["retries"])\n        except ValueError:\n            count = 0\n',
    "storage_read_only": 'def f(fs, run_dir):\n    uri = run_dir.join("run.json")\n    try:\n        return fs.read_bytes(uri)\n    except Exception as exc:\n        raise RuntimeError("run.json storage read failed") from exc\n',
    "listing_only": "def f(fs, segment_dir):\n    try:\n        return fs.ls(segment_dir)\n    except Exception:\n        return []\n",
    "unrelated_json_with_loop_marker": 'def f(names, raw):\n    for name in names:\n        marker = "run.json"\n        try:\n            return json.loads(raw)\n        except ValueError:\n            return None\n',
    "filesystem_timestamp": 'def path_timestamp(fs, segment_path):\n    info = fs.info(segment_path)\n    value = info.get("mtime")\n    try:\n        return float(value)\n    except ValueError:\n        return 0.0\n',
    "unrelated_json": "def f(raw):\n    try:\n        return json.loads(raw)\n    except ValueError:\n        return None\n",
}


@pytest.mark.parametrize("case", sorted(GATE_MUST_FAIL))
def test_gate_rejects_second_classifier(case: str) -> None:
    assert classify_findings(GATE_MUST_FAIL[case]), f"the gate misses {case}"


@pytest.mark.parametrize("case", sorted(GATE_MUST_PASS))
def test_gate_accepts_code_that_classifies_no_run(case: str) -> None:
    assert classify_findings(GATE_MUST_PASS[case]) == []


@pytest.mark.parametrize(
    "source",
    [
        'def f(entry):\n    return entry.get("status", "complete")\n',
        'def f(entry):\n    return str(entry.get("status", "failed"))\n',
        'def f(entry):\n    status = entry.get("status") or "complete"\n    return status\n',
    ],
    ids=["get_default", "get_default_in_str", "or_default"],
)
def test_gate_rejects_a_status_read_that_defaults_to_a_finished_state(source: str) -> None:
    assert classify_findings(source), "the gate misses a status read that defaults"


@pytest.mark.parametrize(
    "source",
    [
        'def f(entry):\n    return entry.get("kind", "complete")\n',
        'def f(entry):\n    return entry.get("status", "started")\n',
    ],
    ids=["other_key", "unfinished_default"],
)
def test_gate_accepts_a_get_with_a_default_that_names_no_finished_status(source: str) -> None:
    assert classify_findings(source) == []


def test_only_the_run_state_module_classifies_a_run_record_symptom_c6() -> None:
    trees = {
        path: ast.parse(path.read_text(encoding="utf-8"))
        for path in sorted(Path("src/firecube").rglob("*.py"))
    }
    # A status constant is imported by name (``from .journal import _JOURNALED``), so its value is looked up
    # across the package.
    constants = {
        name: found
        for tree in trees.values()
        for name, found in _module_constants(tree).items()
        if found
    }
    offenders: list[str] = []
    for path, tree in trees.items():
        if path == CLASSIFIER:
            continue
        found = _status_comparisons(tree, constants) + _read_error_handlers(tree)
        offenders += [f"{path}:{line} — {why}" for line, why in sorted(found)]
    assert not offenders, (
        f"run status or run record parse errors handled outside {CLASSIFIER} ({len(offenders)}):\n"
        + "\n".join(offenders)
    )
