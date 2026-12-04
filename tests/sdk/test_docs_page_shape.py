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

"""Page-shape gate for the Getting Started, Concepts and Operations tabs.

A new module: ``test_reference_pages_stay_generated.py`` scopes itself to ``docs/reference/``.
Ids are ``<tab>__<nav group>__<page path>``, lowercased, each run of non-alphanumerics turned
into ``_``; filter a group with ``-k "<tab>__<group>"``. A group the nav lacks fails, never skips.
"""

from __future__ import annotations

import itertools
import re
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any, NamedTuple

import pytest
import yaml

import firecube
from firecube import errors, plugin_sdk

pytestmark = pytest.mark.docs_static

_ROOT = Path(__file__).resolve().parents[2]
MAX_WORDS = 800
SHELL = {"bash", "sh", "shell", "console", "zsh"}
REQUIRED_GROUPS = {  # from the approved mock navs; planned pages stay out
    "Getting Started": "Overview;Install Firecube;Learning Environment",
    "Concepts": "Overview;Plugins;Configuration And Storage;The Product And Its Records;"
    "Output Formats;Parallel Writes;Maintaining A Zarr Product;"
    "Snapshots, Releases And Archives;Running And Scheduling;Observability",
    "Operations": "Overview;Before You Run A Maintenance Command;Ingest Data;"
    "Storage And Catalogs;Run In Production;Parallel Zarr Writes;Adopt A Store;Zarr Metadata;"
    "Zarr Layout;Compare And Validate;Inspect A Product;Recover A Product;"
    "Delete Data And Records;Snapshots;Releases;Archives;Tutorials",
}
# Pages exempt from the concept and task shape (P6); they stay under the list rules.
EXEMPT_FROM_SHAPE = {
    path: reason
    for reason, paths in {
        "landing page; it routes to its group": """concepts/index.md
            concepts/output-formats/index.md concepts/output-formats/zarr/index.md
            concepts/parallel-writes/index.md concepts/versioning/index.md
            concepts/observability/index.md operations/index.md operations/maintenance/index.md
            operations/parallel-writes/index.md""",
        "tutorial; it chains tasks and shows each output": """
            operations/parallel-writes/fix-chunk-ownership-refusal.md
            operations/parallel-writes/run.md operations/zarr/change-metadata-of-an-adopted-store.md
            operations/archive/incremental-backups.md""",
        "Getting Started page; it follows the learning path": """getting-started/index.md
            getting-started/install.md getting-started/learn/install-the-example-plugin.md
            getting-started/learn/prepare-source-data.md getting-started/learn/run-an-ingest.md""",
    }.items()
    for path in paths.split()
}


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


class Page(NamedTuple):
    tab: str
    group: str
    path: str

    @property
    def text(self) -> str:
        return (_ROOT / "docs" / self.path).read_text(encoding="utf-8")


_NavLoader = type("_NavLoader", (yaml.SafeLoader,), {})  # mkdocs.yml holds !!python/name tags
_NavLoader.add_multi_constructor("", lambda loader, suffix, node: None)


def _read_nav() -> tuple[list[Page], set[tuple[str, str]]]:
    nav = yaml.load((_ROOT / "mkdocs.yml").read_text(encoding="utf-8"), _NavLoader)["nav"]
    pages: list[Page] = []
    groups: set[tuple[str, str]] = set()
    for ((tab, body),) in (e.items() for e in nav):
        for ((group, value),) in (e.items() for e in body if tab in REQUIRED_GROUPS):
            groups.add((tab, group))
            pages += [Page(tab, group, p) for p in re.findall(r"[\w./-]+\.md", repr(value))]
    return pages, groups


PAGES, NAV_GROUPS = _read_nav()


def _params(tab: str | None = None) -> list[Any]:
    pages = [p for p in PAGES if tab is None or (p.tab == tab and p.path not in EXEMPT_FROM_SHAPE)]
    return [pytest.param(p, id="__".join(map(_slug, p))) for p in pages]


CONCEPTS, TASKS, EVERY_PAGE = _params("Concepts"), _params("Operations"), _params()

_FENCE = re.compile(r"^\s*(`{3,}|~{3,})\s*([\w+-]*)")
_ITEM = re.compile(r"^\s*([-*+]|\d+[.)])\s+\S")
_STEP = re.compile(r"^## Step \d+: \S")
_CALL = re.compile(r"\{\{[^}]*\bpython_example\s*\(")


def _scan(text: str) -> tuple[list[str], list[tuple[str, int, int]]]:
    """Return the lines with fenced ones blanked, and the fenced blocks (lang, first, last)."""
    clean: list[str] = []
    blocks: list[tuple[str, int, int]] = []
    fence = None
    for i, line in enumerate(text.splitlines()):
        opener = _FENCE.match(line)
        clean.append("" if fence or opener else line)
        if fence is None and opener:
            fence = (opener.group(2), i, opener.group(1))
        elif fence and re.match(rf"^\s*{fence[2][0]}{{{len(fence[2])},}}\s*$", line):
            blocks.append((fence[0], fence[1], i))
            fence = None
    return clean, blocks


def prose_words(text: str) -> int:
    body = "\n".join(_scan(text)[0])
    body = re.sub(r"<!--.*?-->|<[^>]+>|!\[[^\]]*\]\([^)]*\)", " ", body, flags=re.S)
    body = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", body)
    return sum(1 for word in body.split() if re.search(r"[A-Za-z0-9]", word))


def _sections(clean: list[str]) -> list[tuple[str, int, int]]:
    heads = [(s.strip().replace("\u2019", "'"), i) for i, s in enumerate(clean) if s[:3] == "## "]
    ends = [i for _, i in heads[1:]] + [len(clean)]
    return [(h, i, e) for (h, i), e in zip(heads, ends, strict=True)]


def _words(line: str) -> tuple[str, ...]:
    """Return the command words of a ``firecube`` line, after the root options."""
    try:
        tokens = shlex.split(line.rstrip("\\"))
    except ValueError:
        return ()
    tokens = tokens[1:] if tokens[:1] == ["$"] else tokens
    tokens = tokens[2:] if tokens[:2] == ["uv", "run"] else tokens
    if tokens[:1] != ["firecube"]:
        return ()
    rest = iter(tokens[1:])
    words: list[str] = []
    for token in rest:
        if token == "--config-file":
            next(rest, None)
        elif token != "--debug" and not token.startswith("--config-file="):
            words.append(token)
            break
    words += itertools.takewhile(lambda t: re.fullmatch(r"[a-z][\w-]*", t), rest)
    return tuple(words) if re.fullmatch(r"[a-z][\w-]*", words[0] if words else "") else ()


def _python_tabs(lines: list[str]) -> tuple[list[int], set[int], list[int]]:
    inside: set[int] = set()
    for i, line in enumerate(lines):
        for j in range(i + 1, len(lines)) if re.match(r'^=== "Python"\s*$', line) else ():
            if lines[j].strip() and not lines[j].startswith("    "):
                break
            inside.add(j)
    fence = r"\s*(?:`{3,}|~{3,})\s*(?:python|py)\b"
    fences = [i + 1 for i in sorted(inside) if re.match(fence, lines[i])]
    return [i for i, s in enumerate(lines) if _CALL.search(s)], inside, fences


def _unspaced_list_lines(clean: list[str]) -> list[int]:
    found: list[int] = []
    prev, levels = "", []  # levels holds the indents of the open lists
    for i, line in enumerate(clean):
        indent = len(line) - len(line.lstrip())
        if _ITEM.match(line):
            levels = [n for n in levels if n <= indent]
            plain = prev and not _ITEM.match(prev) and not re.match(r"\s*(!!!|\?\?\?|===)", prev)
            if indent not in levels:
                found += [i + 1] * bool(plain)
                levels.append(indent)
        elif not prev and line:
            levels = [n for n in levels if n < indent]
        prev = line
    return found


def _no_counterpart() -> list[tuple[str, ...]]:
    text = (_ROOT / "docs/reference/python-api.md").read_text(encoding="utf-8")
    section = text.partition("## Commands Without A Counterpart")[2].split("\n## ")[0]
    commands = [tuple(c.split()) for c in re.findall(r"^- `([^`]+)`$", section, flags=re.M)]
    assert commands, "python-api.md lists no command under 'Commands Without A Counterpart'"
    return commands


@pytest.fixture(scope="session")
def built_site(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, int, str]:
    site = tmp_path_factory.mktemp("site")
    args = [sys.executable, "-m", "mkdocs", "build", "--quiet", "--site-dir", str(site)]
    done = subprocess.run(args, cwd=_ROOT, capture_output=True, text=True, timeout=300, check=False)
    return site, done.returncode, done.stderr[-2000:]


@pytest.mark.parametrize(
    ("sample", "over"),
    [
        ("w " * 800, False),
        ("w " * 801, True),
        ("w " * 800 + "\n```\n" + "c " * 9 + "\n```\n", False),
    ],
    ids=["800_words_pass", "801_words_fail", "fenced_block_not_counted"],
)
def test_prose_word_counter_edge_cases(sample: str, over: bool) -> None:
    assert (prose_words(sample) > MAX_WORDS) is over


@pytest.mark.parametrize(
    ("tab", "group"),
    [
        pytest.param(t, g, id=f"{_slug(t)}__{_slug(g)}")
        for t, groups in REQUIRED_GROUPS.items()
        for g in groups.split(";")
    ],
)
def test_docs_group_is_in_the_nav(tab: str, group: str) -> None:
    assert (tab, group) in NAV_GROUPS, f"mkdocs.yml nav has no group {group!r} in {tab!r}"


def test_exemption_names_a_page_of_the_nav() -> None:
    stale = sorted(set(EXEMPT_FROM_SHAPE) - {p.path for p in PAGES})
    assert not stale, f"EXEMPT_FROM_SHAPE names pages that are not in the nav: {stale}"


@pytest.mark.parametrize("page", CONCEPTS)
def test_concept_page_carries_a_figure(page: Page) -> None:
    visible = re.sub(r"<!--.*?-->", "", "\n".join(_scan(page.text)[0]), flags=re.S)
    assert "<figure" in visible, "no <figure>"


@pytest.mark.parametrize("page", CONCEPTS)
def test_concept_page_stays_within_800_prose_words(page: Page) -> None:
    assert (words := prose_words(page.text)) <= MAX_WORDS, f"{words} words, limit {MAX_WORDS}"


@pytest.mark.parametrize("page", CONCEPTS)
def test_concept_page_has_no_numbered_procedure(page: Page) -> None:
    lines = [i + 1 for i, s in enumerate(_scan(page.text)[0]) if re.match(r"\s*\d+[.)]\s+\S", s)]
    assert len(lines) < 2, f"numbered items on lines {lines}"


@pytest.mark.parametrize("page", CONCEPTS)
def test_concept_page_shows_at_most_one_command_output_pair(page: Page) -> None:
    pairs = [
        a[1] + 1
        for a, b in itertools.pairwise(_scan(page.text)[1])
        if a[0] in SHELL | {"python"} and b[0] == "text"
    ]
    assert len(pairs) <= 1, f"command and output pairs at lines {pairs}"


@pytest.mark.parametrize("page", TASKS)
def test_task_page_has_its_headings_and_a_command_in_each_step(page: Page) -> None:
    clean, blocks = _scan(page.text)
    heads = {h: (i, e) for h, i, e in _sections(clean)}
    steps = [heads[h] for h in heads if _STEP.match(h)]
    head, rule, row = (
        r"\|\s*Symptom\s*\|\s*Meaning\s*\|\s*Recovery\s*\|",
        r"\|[\s:|-]*-[\s:|-]*",
        r"\|.*\S.*\|",
    )
    recovery = "\n".join(clean[slice(*heads.get("## Failure Recovery", (0, 0)))])
    ok = {
        "Before You Begin": "## Before You Begin" in heads,
        "Step N: heading": bool(steps),
        "command block in every step": all(
            any(a < s < b and k in SHELL for k, s, _ in blocks) for a, b in steps
        ),
        "Failure Recovery table with a row": bool(
            re.search(rf"(?m)^{head}\s*\n{rule}\s*\n{row}\s*$", recovery)
        ),
        "What's Next": "## What's Next" in heads,
    }
    assert all(ok.values()), f"missing: {[name for name, found in ok.items() if not found]}"


@pytest.mark.parametrize("page", TASKS)
def test_task_step_with_a_python_counterpart_has_a_python_tab(page: Page) -> None:
    lines = page.text.splitlines()
    clean, blocks = _scan(page.text)
    missing: list[str] = []
    for heading, a, b in (s for s in _sections(clean) if _STEP.match(s[0])):
        shell = [x for k, f, e in blocks if a < f < b and k in SHELL for x in lines[f + 1 : e]]
        # A command has a counterpart unless it is, or is a group of, a listed command.
        listed = _no_counterpart()
        needs = [
            c
            for c in map(_words, shell)
            if c and not any(c[: len(x)] == x or x[: len(c)] == c for x in listed)
        ]
        calls, inside, fences = _python_tabs(lines[a:b])
        tabs = re.findall(r'(?m)^=== "([^"]+)"', "\n".join(lines[a:b]))
        cli_first = tabs[:1] == ["CLI"] and all(
            t == "CLI" for t, p in itertools.pairwise(tabs) if p == "Python"
        )
        if needs and not (set(calls) & inside and not fences and cli_first):
            missing.append(f"{heading}: firecube {' '.join(needs[0])}")
    assert not missing, (
        f"steps with a counterpart lack a CLI tab then a macro-only Python tab: {missing}"
    )


@pytest.mark.parametrize("page", EVERY_PAGE)
def test_python_example_sits_in_a_top_level_python_tab(page: Page) -> None:
    calls, inside, fences = _python_tabs(page.text.splitlines())
    outside = [i + 1 for i in calls if i not in inside]
    assert not outside + fences, (
        f"macro outside a Python tab {outside}; Python fence in one {fences}"
    )


@pytest.mark.parametrize("page", EVERY_PAGE)
def test_list_follows_a_blank_line(page: Page) -> None:
    assert not (found := _unspaced_list_lines(_scan(page.text)[0])), f"list after text: {found}"


@pytest.mark.parametrize("page", EVERY_PAGE)
def test_built_html_has_no_list_markers_inside_a_paragraph(
    page: Page, built_site: tuple[Path, int, str]
) -> None:
    site, returncode, errors = built_site
    assert returncode == 0, f"mkdocs build failed: {errors}"
    rel = Path(page.path).with_suffix("")
    html = (site / (rel.parent if rel.name == "index" else rel) / "index.html").read_text("utf-8")
    inner = re.findall(r"<p(?:\s[^>]*)?>(.*?)</p>", html, flags=re.S)
    bad = [p.strip()[:60] for p in inner if re.search(r"\n\s*(?:[-*+]|\d+[.)])\s+\S", p)]
    assert not bad, f"list markers on separate lines inside one <p>: {bad}"


_API = (firecube, plugin_sdk, errors)


def _is_public(token: str) -> bool:
    parts = token.removesuffix("()").split(".")
    parts = parts[1:] if parts[0] == "firecube" else parts
    parts = parts[1:] if parts[:1] in (["plugin_sdk"], ["errors"]) else parts
    handle = len(parts) > 1 and parts[0] in ("p", "product")
    head, *rest = ["Product", *parts[1:]] if handle else parts or [""]
    obj = next((getattr(m, head) for m in _API if head in m.__all__), None)
    return obj is not None and all((obj := getattr(obj, a, None)) is not None for a in rest)


def bare_public_names(text: str) -> list[str]:
    prose = re.sub(r"<!--.*?-->", "", "\n".join(_scan(text)[0]), flags=re.S)
    prose = re.sub(r"\[[^\]]*\](?:\([^)]*\)|\[[^\]]*\])?", "", prose)
    spans = re.findall(r"(?<!`)(`+)(?!`)(.+?)(?<!`)\1(?!`)", prose)
    return [s.strip() for _, s in spans if _is_public(s.strip())]


@pytest.mark.parametrize(
    ("sample", "bare"),
    [
        ("Call `open_product` and `Product.ingest()`.", ["open_product", "Product.ingest()"]),
        ("Call [`open_product`][firecube.open_product] first.", []),
        ("```text\n`open_product`\n```\nRun `firecube ingest --target` and `.firecube/runs`.", []),
    ],
    ids=["bare_fails", "cross_reference_passes", "fenced_and_cli_pass"],
)
def test_bare_api_name_fails_but_links_fences_comments_pass(sample: str, bare: list[str]) -> None:
    assert bare_public_names(sample) == bare


@pytest.mark.parametrize("page", EVERY_PAGE)
def test_public_names_are_autorefs_cross_references(page: Page) -> None:
    names = bare_public_names(page.text)
    assert not names, f"{len(names)} bare public names, write [`Name`][firecube.Name]: {names}"
