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

"""A scheduler of storage calls, a different concern from the counter in ``counting_fs.py``.

A driver call made by an actor's thread is held until the scheduler releases it: one call is one
step, labelled by method and key, and a history is a sequence of actor names. A thread started in
``adopting(name)`` is an actor from its first instruction; each ``Event.wait`` of 1 to 1000 s it
makes is a ``tick`` step that answers "not stopped", and answers "stopped" after ``max_ticks``
ticks or at the end of the history. An adopted thread named in no schedule is stopped at once.
"""

from __future__ import annotations

import contextlib
import functools
import itertools
import random
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any
from unittest import mock

import pytest

from tests.unit._helpers.counting_fs import _DRIVER_METHODS


class Scheduler:
    """Hold the driver calls of actor threads and release them one at a time."""

    def __init__(self, patience: float = 0.3, max_ticks: int = 2, deadline: float = 30) -> None:
        self.patience, self.max_ticks, self.deadline = patience, max_ticks, deadline
        self.local, self.cv = threading.local(), threading.Condition()
        self.actors: dict[int, str] = {}  # thread id -> actor name
        self.threads: dict[str, threading.Thread] = {}
        self.blocked: dict[str, str] = {}  # actor -> label of the call it waits at
        self.begin()
        self.begun = False

    def begin(self) -> None:
        """Start a history: call it before the threads of ``adopting`` are made, not after."""
        self.outcome: dict[str, tuple[str, Any]] = {}  # actor -> ("ok", value) or ("err", exc)
        self.trace: list[tuple[str, str]] = []  # (actor, label) in release order
        self.ticks: Counter[str] = Counter()
        self.live: set[str] = set()
        self.stuck: set[str] = set()
        self.go = self.inflight = None  # the actor released, the actor whose call has not returned
        self.free = self.running = False
        self.begun = True

    def finish_call(self) -> None:
        with self.cv:
            if self.inflight == self.actors.get(threading.get_ident()):
                self.inflight = None
                self.cv.notify_all()

    @contextlib.contextmanager
    def adopting(self, name: str) -> Iterator[None]:
        """Make each thread started in the block an actor: ``name``, then ``name+``, ``name++``."""
        real, count = threading.Thread.start, []

        def start(thread: threading.Thread) -> None:
            actor, inner = name + "+" * len(count), thread.run
            count.append(actor)

            def run() -> None:
                self.actors[threading.get_ident()] = actor
                inner()

            self.threads[actor], thread.run = thread, run  # type: ignore[method-assign]
            real(thread)

        with mock.patch.object(threading.Thread, "start", start):
            yield

    def _until(self, ready: Callable[[], bool]) -> bool:
        deadline = time.monotonic() + self.patience
        while not ready() and (left := deadline - time.monotonic()) > 0:
            self.cv.wait(min(left, 0.005))
        return ready()

    def gate(self, label: str) -> None:
        """Block the calling actor thread at ``label`` until it is released."""
        actor = self.actors.get(threading.get_ident())
        with self.cv:
            if actor is None or self.free:
                return
            self.blocked[actor] = label
            self.cv.notify_all()
            idle = lambda: self.running and actor not in self.live  # noqa: E731
            self.cv.wait_for(lambda: self.free or self.go == actor or idle())
            if self.go == actor:
                self.go, self.inflight = None, actor
                self.trace.append((actor, label))
            self.blocked.pop(actor, None)
            self.cv.notify_all()

    def tick(self, event: threading.Event, timeout: float | None) -> bool | None:
        """Answer an ``Event.wait`` of an adopted thread; ``None`` means wait for real."""
        actor = self.actors.get(threading.get_ident())
        if actor is None or timeout is None or not 1 <= timeout <= 1000:
            return None
        if self.free or self.ticks[actor] >= self.max_ticks:
            return True
        self.ticks[actor] += 1
        self.gate("tick")
        self.finish_call()
        return event.is_set() or self.free or actor not in self.live

    def step(self, actor: str) -> bool:
        """Release the next call of ``actor``; wait until it is blocked again or has ended."""
        thread = self.threads.get(actor)
        ready = lambda: actor in self.blocked or thread is None or not thread.is_alive()  # noqa: E731
        with self.cv:
            self._within(lambda: self.inflight is None)
            if (actor in self.stuck and actor not in self.blocked) or not self._until(ready):
                self.stuck.add(actor)  # it waits outside a storage call, for another actor
                return False
            if actor not in self.blocked:
                return False
            self.stuck.discard(actor)
            self.go = actor
            self.cv.notify_all()
            self._within(lambda: self.go is None and self.inflight is None)
            if not self._until(ready):
                self.stuck.add(actor)
            return True

    def _within(self, done: Callable[[], bool]) -> None:
        """Wait up to ``deadline`` for ``done``: a call in flight is waited for, never passed."""
        end = time.monotonic() + self.deadline
        while not done() and (left := end - time.monotonic()) > 0:
            self.cv.wait(min(left, 0.005))
        if not done():
            raise TimeoutError(f"the call of {self.inflight or self.go} did not return in time")

    def _drain(self) -> Iterator[str]:
        """The actors that are still blocked after the schedule, one at a time, in name order."""
        for _ in range(500):
            with self.cv:
                self._until(lambda: bool(self.blocked.keys() & self.live) or self._all_ended())
                pending = sorted(self.blocked.keys() & self.live)
            if not pending:
                return
            yield pending[0]

    def _all_ended(self) -> bool:
        return not any(thread.is_alive() for thread in self.threads.values())

    def release(self, actors: Sequence[str] = ()) -> list[str]:
        """Let every actor run free, join them, and return the names of the threads still alive."""
        with self.cv:
            self.free = True
            self.cv.notify_all()
        for name, thread in self.threads.items():
            thread.join(30 if name in actors else 2)  # an adopted loop stops at its next wait
        left = [name for name, thread in self.threads.items() if thread.is_alive()]
        self.actors.clear()
        self.threads.clear()
        self.free = self.begun = self.running = False  # the next history starts held, not freed
        self.ticks = Counter()
        return left

    def run(
        self,
        schedule: Sequence[str],
        actors: Mapping[str, Callable[[], Any]],
        after: Callable[[str, str], None] | None = None,
    ) -> list[tuple[str, str]]:
        """Run ``actors`` on threads and release their calls in the order of ``schedule``.

        ``after(actor, label)`` runs after each released step, while every actor is held. A name in
        ``schedule`` whose actor waits at no call, or has ended, is skipped. Threads made in
        ``adopting`` after ``begin()`` take part by their names. When the schedule is spent the
        actors that are left are stepped one at a time, ``after`` included, until all have ended;
        then they run free. A call that is still in flight at the deadline raises, and every actor
        is released and joined first; a thread that does not end is a ``TimeoutError``.
        """
        if not self.begun:
            self.begin()
        self.live, self.running = {*actors, *schedule}, True

        def body(name: str, fn: Callable[[], Any]) -> None:
            self.actors[threading.get_ident()] = name
            try:
                self.outcome[name] = ("ok", fn())
            except BaseException as exc:
                self.outcome[name] = ("err", exc)

        try:
            for name, fn in actors.items():
                self.threads[name] = threading.Thread(target=body, args=(name, fn), daemon=True)
                self.threads[name].start()
            with self.cv:
                self.cv.notify_all()  # adopted threads that wait outside the schedule are let go
            for actor in itertools.chain(schedule, self._drain()):
                if self.step(actor) and after:
                    after(actor, self.trace[-1][1])
        finally:
            left = self.release(list(actors))
        if left:
            raise TimeoutError(f"threads {left} did not end")
        return self.trace


def _stepped(scheduler: Scheduler, name: str, fn: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(fn)
    def call(self: Any, *args: Any, **kwargs: Any) -> Any:
        if getattr(scheduler.local, "busy", False):  # a call made by a call is not a step
            return fn(self, *args, **kwargs)
        target = args[0] if args else ""
        key = str(getattr(target, "path", target)).split(".firecube/")[-1]
        scheduler.gate(f"{name} {key}")
        scheduler.local.busy = True
        try:
            return fn(self, *args, **kwargs)
        finally:
            scheduler.local.busy = False
            scheduler.finish_call()

    return call


class SteppingFilesystem:
    """A filesystem whose every call made by an actor's thread is a step of ``scheduler``."""

    def __init__(self, fs: Any, scheduler: Scheduler) -> None:
        self._fs, self._scheduler = fs, scheduler

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._fs, name)
        if name.startswith("_") or not callable(attr):
            return attr
        return functools.partial(_stepped(self._scheduler, name, lambda _, *a: attr(*a)), None)

    @staticmethod
    def install(
        monkeypatch: pytest.MonkeyPatch, scheduler: Scheduler, driver: type, writer: type
    ) -> None:
        """Step the driver classes, and ``Event.wait`` of adopted threads, until the test ends."""
        for cls, names in ((driver, _DRIVER_METHODS), (writer, ("write_atomic", "replace_atomic"))):
            for name in names:
                monkeypatch.setattr(cls, name, _stepped(scheduler, name, getattr(cls, name)))
        real = threading.Event.wait

        def wait(event: threading.Event, timeout: float | None = None) -> bool:
            answer = scheduler.tick(event, timeout)
            return real(event, timeout) if answer is None else answer

        monkeypatch.setattr(threading.Event, "wait", wait)


def histories(
    sizes: Mapping[str, int], rng: random.Random, *, exhaustive_max: int = 12, sampled: int = 100
) -> list[tuple[str, ...]]:
    """Every interleaving of actors with ``sizes`` steps when they total at most ``exhaustive_max``.

    Otherwise ``sampled`` distinct interleavings, drawn with ``rng``.
    """

    def every(left: dict[str, int]) -> Iterator[tuple[str, ...]]:
        yield from [()] if not any(left.values()) else ()
        for name in [n for n, count in left.items() if count]:
            left[name] -= 1
            yield from ((name, *rest) for rest in every(left))
            left[name] += 1

    if sum(sizes.values()) <= exhaustive_max:
        return list(every(dict(sizes)))
    pool, seen = [name for name, count in sizes.items() for _ in range(count)], set()
    for _ in range(sampled * 20):  # fewer distinct interleavings than asked for end the draw
        rng.shuffle(pool)
        seen.add(tuple(pool))
        if len(seen) == sampled:
            break
    return sorted(seen)
