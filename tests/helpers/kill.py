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

"""Run a ``firecube`` command in a child process and end it at a named step of its lifecycle.

A maintenance command claims the product, records its start, writes, then records its
completion. `run_command` starts the command in a child interpreter that watches those steps
through the control-plane calls every command makes, and does one `action` the first time the
chosen `window` is reached:

- ``exit``: ``os._exit(KILLED)``, a kill that runs no `finally` block and releases nothing.
- ``sigint``: a real SIGINT to the child, which is a Ctrl-C.
- ``sigterm``: a real SIGTERM to the child, which is what an orchestrator sends on shutdown.
- ``abandon``: a second manager abandons the unfinished runs of the product, or clears its
  claims when no run is recorded yet, and the command carries on.

A window that is never reached lets the command finish, so the caller sees a return code other
than `KILLED`. Every wait has a timeout.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

KILLED = 99
"""The return code of a child that `action="exit"` ended."""

WINDOWS = (
    "after_claim",  # the claim is held, nothing is recorded
    "after_start",  # the start record is written
    "after_journal",  # `ChunkManager.write_run_journal` has returned: plan.json is durable
    "mid_write",  # the `mid_write`-th store write is next
    "after_last_write",  # the last store write is done; the completion record is next
    "after_completion",  # the completion record is written; the claim is still held
)
CLAIM_CALLS = ("acquire_claim",)  # `MaintenanceRun.claimed` takes each of its claims through it
START_CALLS = ("record_maintenance_started", "record_run_started")
END_CALLS = ("record_maintenance_completed", "record_run_terminal")
CONTROL_PLANE = "firecube.core.controlplane:ChunkManager"
REPOSITORY = "firecube.core.controlplane.repo:ManifestRepository"
"""The plane of a deletion: it takes its claims and records its start on the repository."""

_CHILD = r"""
import functools, importlib, json, os, signal, sys

spec = json.loads(os.environ["FIRECUBE_KILL_SPEC"])
state = {"armed": False, "writes": 0, "fired": False}


def resolve(path):
    module, _, rest = path.partition(":")
    *chain, name = rest.split(".")
    owner = importlib.import_module(module)
    for part in chain:
        owner = getattr(owner, part)
    return owner, name


def second_manager():
    from firecube.core.product.open import open_product

    return open_product(
        spec["control_uri"], format="zarr", product_name=spec["label"], require_label=False
    )


def act():
    if state["fired"]:
        return
    state["fired"] = True
    if spec["action"] == "exit":
        os._exit(%(killed)d)
    if spec["action"] in ("sigint", "sigterm"):
        os.kill(os.getpid(), getattr(signal, spec["action"].upper()))
        return
    with second_manager() as product:
        manager, label = product.manager, spec["label"]
        runs = [r for r in manager.list_runs(product=label) if not r.is_terminal]
        claims = [c.domain for c in manager.held_claims(product=label)]
        for run in runs:
            manager.abandon_run(product=label, run_id=run.run_id, reason="second manager")
        if not runs:
            for domain in claims:
                manager.clear_claim(product=label, domain_id=domain, force=True)
        with open(spec["observed"], "w") as out:
            json.dump({"runs": [r.run_id for r in runs], "claims": claims}, out)


def reach(window):
    if state["armed"] and spec["window"] == window:
        act()


def wrap(path, *, before=None, after=None, skip_missing=False):
    owner, name = resolve(path)
    if skip_missing and not hasattr(owner, name):
        return
    real = getattr(owner, name)

    @functools.wraps(real)
    def hooked(*args, **kwargs):
        if before:
            before()
        result = real(*args, **kwargs)
        if after:
            after()
        return result

    setattr(owner, name, hooked)


def count_write():
    if not state["armed"]:
        return
    state["writes"] += 1
    if state["writes"] == spec["mid_write"]:
        reach("mid_write")


def journaled():
    if spec["window"] == "after_journal":
        act()


def claimed():
    if spec["arm_on"] == "claim":
        state["armed"] = True
    if spec["window"] == "after_claim":
        state["armed"] = True
        reach("after_claim")


def started():
    if spec["arm_on"] == "start":
        state["armed"] = True
    reach("after_start")


plane = spec["plane"]
# A plane other than the default offers only some of these calls.
partial = plane != "%(plane)s"
for call in %(claims)r:
    wrap(plane + "." + call, after=claimed, skip_missing=partial)
for call in %(starts)r:
    wrap(plane + "." + call, after=started, skip_missing=partial)
for call in %(ends)r:
    wrap(plane + "." + call, before=lambda: reach("after_last_write"), after=lambda: reach("after_completion"), skip_missing=partial)
if spec["last_write_before_start"]:
    for call in %(starts)r:
        wrap(plane + "." + call, before=lambda: reach("after_last_write"), skip_missing=partial)
for path in spec["writes"]:
    wrap(path, before=count_write)
# The durable journal write is the one call every journaling command makes for its plan.json.
wrap(plane + ".write_run_journal", after=journaled, skip_missing=partial)

from firecube.cli.main import cli

cli(spec["args"], prog_name="firecube")
"""


def run_command(
    args: Sequence[str],
    *,
    window: str,
    action: str = "exit",
    writes: Sequence[str] = (),
    mid_write: int = 2,
    arm_on: str = "start",
    last_write_before_start: bool = False,
    control_uri: str = "",
    label: str = "",
    observed: Path | None = None,
    plane: str = CONTROL_PLANE,
    timeout: float = 180.0,
) -> subprocess.CompletedProcess[str]:
    """Run ``firecube <args>`` in a child and do `action` the first time `window` is reached.

    Args:
        args: The command line without the program name.
        window: One of `WINDOWS`.
        action: ``exit``, ``sigint``, ``sigterm`` or ``abandon``.
        writes: ``module:Owner.name`` of each call that writes the store, as the command makes
            it. Only the writes after the arming step count.
        mid_write: The write, counted from 1, before which `mid_write` is reached.
        arm_on: ``start`` counts writes after the start record, ``claim`` after the claim.
        last_write_before_start: The command records its start and its end together after its
            work, so `after_last_write` is reached just before the start record.
        control_uri: The product whose runs and claims the ``abandon`` action reads.
        label: The product label of `control_uri`.
        observed: Where the ``abandon`` action writes what it saw, as JSON.
        plane: ``module:Class`` whose claim, start and end calls the windows watch. A command
            that takes its claims and records its start on `REPOSITORY`, as a deletion does,
            passes it; calls that class lacks are not watched.
        timeout: Seconds the child may run; past them it is killed and `TimeoutExpired` raises.
    """
    assert window in WINDOWS, window
    spec = {
        "args": list(args), "window": window, "action": action, "writes": list(writes),
        "mid_write": mid_write, "arm_on": arm_on, "control_uri": control_uri, "label": label,
        "last_write_before_start": last_write_before_start, "plane": plane,
        "observed": str(observed) if observed else "",
    }  # fmt: skip
    script = _CHILD % {
        "killed": KILLED, "plane": CONTROL_PLANE, "claims": CLAIM_CALLS, "starts": START_CALLS,
        "ends": END_CALLS,
    }  # fmt: skip
    env = {**os.environ, "FIRECUBE_KILL_SPEC": json.dumps(spec)}
    return subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, env=env, timeout=timeout
    )
