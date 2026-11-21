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

"""Drive the CLI of another Firecube tree, built from a git ref, in a child process.

A test that needs a store written by an older release cannot import that release: one
interpreter holds one ``firecube``. This helper exports ``src`` and the fixture plugins of a
git ref with ``git archive`` into a temporary directory, once per session, and runs that
tree's own CLI with the repository interpreter in isolated mode (``python -I``). The child
puts the exported tree first on ``sys.path`` and refuses to start when ``firecube`` is
imported from anywhere else, so a stale editable install cannot answer in its place.

``current_tree()`` is the working tree the tests run from, driven the same way, so a test
can compare what an older release wrote with what the tree under test reads.

The ref is resolved in the repository that holds the tests. When the tests run from a copy
without a ``.git`` directory, ``FIRECUBE_OLDER_RELEASE_REPO`` names the repository to
export from.
"""

from __future__ import annotations

import atexit
import functools
import io
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
REPO_ENV_VAR = "FIRECUBE_OLDER_RELEASE_REPO"
PLUGINS_ENV_VAR = "FIRECUBE_OLDER_RELEASE_PLUGINS"
_EXPORTED_PATHS = ("src", "tests/fixtures/firecube_test_plugins/src")

_RUNNER = """\
import os
import sys
from pathlib import Path

tree = Path(sys.argv[1]).resolve()
package = tree / "src" / "firecube"
if not package.is_dir():
    sys.stderr.write(str(package) + " is not a directory\\n")
    sys.exit(99)
sys.path[:0] = [str(tree / "src"), str(tree / "tests/fixtures/firecube_test_plugins/src")]
import firecube

if not Path(firecube.__file__).resolve().is_relative_to(package):
    sys.stderr.write("firecube imported from " + firecube.__file__ + ", not " + str(package) + "\\n")
    sys.exit(99)
for plugin in filter(None, os.environ.get("FIRECUBE_OLDER_RELEASE_PLUGINS", "").split(",")):
    __import__(plugin)
from firecube.cli.main import cli

cli(args=sys.argv[2:], prog_name="firecube")
"""


def current_tree() -> Path:
    """Return the working tree the tests run from."""
    return REPO_ROOT


def _git_repository() -> Path:
    override = os.environ.get(REPO_ENV_VAR)
    repository = Path(override) if override else REPO_ROOT
    if not (repository / ".git").exists():
        raise RuntimeError(
            f"{repository} holds no .git directory; set {REPO_ENV_VAR} to the repository "
            "that holds the refs to export"
        )
    return repository


def resolve_commit(ref: str) -> str:
    """Return the full commit id that ``ref`` names in the repository that holds the refs."""
    resolved = subprocess.run(
        ["git", "-C", str(_git_repository()), "rev-parse", "--verify", f"{ref}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if resolved.returncode != 0:
        raise RuntimeError(f"{ref} is not a commit: {resolved.stderr.strip()}")
    return resolved.stdout.strip()


def assert_tree_is_commit(tree: Path, commit: str) -> str:
    """Raise unless the ``src`` of ``tree`` is byte-identical to the ``src`` of ``commit``.

    Works for a checkout and for a copy without ``.git``. Returns the full commit id.
    """
    full = resolve_commit(commit)
    archived = subprocess.run(
        ["git", "-C", str(_git_repository()), "archive", "--format=tar", full, "--", "src"],
        capture_output=True,
        check=True,
    )
    expected: dict[str, bytes] = {}
    with tarfile.open(fileobj=io.BytesIO(archived.stdout)) as tar:
        for member in tar:
            extracted = tar.extractfile(member)
            if extracted is not None:
                expected[member.name] = extracted.read()
    found = {
        path.relative_to(tree).as_posix(): path.read_bytes()
        for path in (tree / "src").rglob("*")
        if path.is_file() and "__pycache__" not in path.parts and path.suffix != ".pyc"
    }
    if found != expected:
        differing = sorted(
            name for name in expected.keys() | found.keys() if expected.get(name) != found.get(name)
        )
        raise RuntimeError(f"{tree} is not commit {full}; src differs in {differing[:5]}")
    return full


@functools.cache
def _scratch_dir() -> Path:
    scratch = Path(tempfile.mkdtemp(prefix="firecube-older-release-"))
    atexit.register(shutil.rmtree, scratch, ignore_errors=True)
    (scratch / "home").mkdir()
    (scratch / "cwd").mkdir()
    (scratch / "runner.py").write_text(_RUNNER)
    return scratch


@functools.cache
def release_tree(ref: str) -> Path:
    """Export ``ref`` once per session and return the directory that holds its tree.

    Raises ``RuntimeError`` when ``ref`` does not exist, so a missing tag fails the test
    that asked for it instead of skipping it.
    """
    repository = _git_repository()
    archived = subprocess.run(
        ["git", "-C", str(repository), "archive", "--format=tar", ref, "--", *_EXPORTED_PATHS],
        capture_output=True,
        check=False,
    )
    if archived.returncode != 0:
        raise RuntimeError(
            f"git archive {ref} failed in {repository}: {archived.stderr.decode(errors='replace')}"
        )
    destination = _scratch_dir() / ("tree-" + ref.replace("/", "_"))
    destination.mkdir()
    with tarfile.open(fileobj=io.BytesIO(archived.stdout)) as tar:
        tar.extractall(destination, filter="data")
    return destination


def run_cli(
    tree: Path,
    *argv: str,
    plugins: tuple[str, ...] = ("direct_zarr_capable_test_plugin",),
    timeout: float = 300,
) -> subprocess.CompletedProcess[str]:
    """Run ``firecube <argv>`` from ``tree`` and return the completed process.

    The child has an empty home directory and a scrubbed environment, so no user
    configuration reaches it. ``plugins`` are fixture plugin modules from the tree's own
    ``tests/fixtures/firecube_test_plugins/src`` that the child imports before it starts.
    A non-zero exit is returned, not raised.
    """
    scratch = _scratch_dir()
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(scratch / "home"),
        "TMPDIR": os.environ.get("TMPDIR", tempfile.gettempdir()),
        "LANG": "C.UTF-8",
        "NO_COLOR": "1",
        "COLUMNS": "200",
        PLUGINS_ENV_VAR: ",".join(plugins),
    }
    return subprocess.run(
        [sys.executable, "-I", str(scratch / "runner.py"), str(tree), *argv],
        capture_output=True,
        text=True,
        env=env,
        cwd=scratch / "cwd",
        timeout=timeout,
        check=False,
    )
