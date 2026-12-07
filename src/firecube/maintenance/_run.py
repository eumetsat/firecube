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

"""The lifecycle every maintenance run shares, from its admission to the release of its claims.

A command makes its preflight reads, then calls `MaintenanceRun.admit`. A dry run stops
there. A real run enters `MaintenanceRun.claimed`, records its start, works, and records
its completion. Any exception in the block, an interrupt included, records the run failed.
The block then releases every claim and re-raises.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final

from firecube.core.controlplane._ledger import ATTEMPT_STALE_S
from firecube.core.controlplane._run_state import RunState, describe_damage
from firecube.core.controlplane.claims import ClaimLossLatch, reporting_claim_loss
from firecube.core.controlplane.product_label import by_hand_recovery
from firecube.core.controlplane.types import (
    EXCLUSIVE_MAINTENANCE_NAME,
    MAINTENANCE_OPS,
    RUNS_DIRNAME,
    WriteDomain,
    exclusive_maintenance_domain,
)
from firecube.core.errors import (
    ClaimConflictError,
    ClaimLostError,
    ExclusiveMaintenanceRefusedError,
    Message,
    Operation,
    Placeholder,
    ProductUnderMaintenanceError,
)
from firecube.core.storage.uri import StorageUri

if TYPE_CHECKING:
    from firecube.core.controlplane.claims import ClaimHandle
    from firecube.core.controlplane.manager import BlockingRuns, ChunkManager
    from firecube.core.controlplane.types import ClaimInfo, RunInfo


# The attempts at the release of a run's claims: two interrupts during the release are
# absorbed, a third ends the command with the claims left to go stale.
_RELEASE_ATTEMPTS = 3

# A name of `ADMISSION_CLAIM_DOMAINS` with this field is read once per stored group.
_GROUP_FIELD = "{group}"

# The root group, as writers spell it in a per-group claim name.
_ROOT_GROUPS = ("", "/")

ADMISSION_CLAIM_DOMAINS: Final[Mapping[str, tuple[str, ...]]] = MappingProxyType(
    {
        # The exclusive claim, each per-operation claim of a maintenance run, and the claims of
        # `chunks delete` and scrub (deletion.py names them by operation).
        "maintenance": (
            EXCLUSIVE_MAINTENANCE_NAME,
            *sorted(MAINTENANCE_OPS),
            "delete_chunks",
            "delete_spans",
        ),
        "fresh_output": ("product",),
        "resolved_index": ("current",),
        "coord_materialization": ("all",),
        "zarr_schema_global": ("{group}:setup",),
        "zarr_append": ("{group}",),
    }
)
"""The claims the admission reads by key: category to claim names, `{group}` per stored group."""

MARKER_COVERED_CATEGORIES: Final = frozenset(
    {"zarr_region", "parquet_path", "zarr_append", "zarr_schema_global"}
)
"""Claim categories an attempt takes only while it holds a marker; the marker check covers them.

Acquisition refuses such a claim once the attempt's marker is a tombstone or gone, so a claim
on a group the store does not hold yet needs no read by key. `zarr_append` and
`zarr_schema_global` are also read by key per stored group.
"""


def admission_domain_ids(product: str, groups: Sequence[str]) -> tuple[str, ...]:
    """Return the domain id of every claim the admission reads for `product` and its `groups`.

    The root group is always read, in both its spellings.
    """
    every = (*_ROOT_GROUPS, *groups)
    return tuple(
        WriteDomain(product=product, category=category, name=name.format(group=group)).identifier
        for category, names in ADMISSION_CLAIM_DOMAINS.items()
        for name in names
        for group in (every if _GROUP_FIELD in name else ("",))
    )


def _ignore_line(line: str) -> None:
    """Discard a warning line."""


def _error_text(exc: BaseException) -> str:
    """Return the `Message` an exception was raised with, else its text, else its type name."""
    first = exc.args[0] if exc.args else None
    return first if isinstance(first, Message) else (str(exc) or type(exc).__name__)


@dataclass(frozen=True)
class RunRecordFields:
    """The fields of the run records a maintenance run writes beside its maintenance records.

    With them, the start, completion and failure each also go through `record_run_started`,
    `record_run_terminal` and `record_run_failed`.

    Attributes:
        target_uri: The output the run records, as the records' output path.
        output_format: The output format the run records.
        meta: The meta of each run record.
    """

    target_uri: str
    output_format: str
    meta: dict[str, Any] = field(default_factory=dict)


class MaintenanceRun:
    """One maintenance run of one product, from its admission to the release of its claims.

    The steps go in this order: the command's preflight reads, `admit`, `claimed`,
    `start`, the work, `complete`. A command reports nothing to do only after `admit`,
    through `nothing_to_do`.

    Args:
        manager: The control plane of the product that records the run.
        product: The label of that product.
        op: The maintenance operation, one of the `MAINTENANCE_OP_*` names.
        run_id: The run id; a run that resumes a started run passes that run's id.
        scope_meta: The scope meta of every record; the command may update `scope_meta`.
        exclusive: Take the exclusive maintenance claim; `False` takes the claim
            `<product>:maintenance:<op>` instead.
        holder_run_id: The run that holds the product's exclusive maintenance claim, for
            a run under that claim; only with `exclusive=False`.
        sources: `(manager, label)` of each product the run reads; the run claims and
            admits each before its own product, under the exclusive claim.
        record_after_work: Write the start and the completion record together at
            `complete`, so no record of the run exists while it works.
        run_record: Also write the run records with these fields.
        warn: Receives each bookkeeping warning line, "Warning: " included.

    Raises:
        ValueError: `holder_run_id` is given with `exclusive=True`, or `exclusive=False`
            names an `op` whose claim is not in `ADMISSION_CLAIM_DOMAINS`.

    Examples:
        A run with an exclusive claim and a nothing-to-do check after admission:

            run = MaintenanceRun(manager, product=label, op=MAINTENANCE_OP_ZARR_UPGRADE,
                                 run_id=run_id, warn=warn)
            run.admit()
            if already_v3:
                run.nothing_to_do()
                return
            if dry_run:
                return plan
            with run.claimed():
                run.start()
                ...  # journal, then write
                run.complete()
    """

    def __init__(
        self,
        manager: ChunkManager,
        *,
        product: str,
        op: str,
        run_id: str,
        scope_meta: dict[str, Any] | None = None,
        exclusive: bool = True,
        holder_run_id: str | None = None,
        sources: Sequence[tuple[ChunkManager, str]] = (),
        record_after_work: bool = False,
        run_record: RunRecordFields | None = None,
        warn: Callable[[str], None] = _ignore_line,
    ) -> None:
        if exclusive and holder_run_id is not None:
            raise ValueError(
                "holder_run_id needs exclusive=False: the holder owns the exclusive claim"
            )
        if not exclusive and op not in ADMISSION_CLAIM_DOMAINS["maintenance"]:
            raise ValueError(
                f"op {op!r} names a maintenance claim that no admission reads; "
                "add it to ADMISSION_CLAIM_DOMAINS"
            )
        self.manager = manager
        self.product = product
        self.op = op
        self.run_id = run_id
        self.scope_meta: dict[str, Any] = {"run_kind": op} if scope_meta is None else scope_meta
        self.holder_run_id = holder_run_id
        self.record_after_work = record_after_work
        self.run_record = run_record
        self.warn = warn
        domain = (
            exclusive_maintenance_domain(product)
            if exclusive
            else WriteDomain(product=product, category="maintenance", name=op)
        )
        # The claims in acquisition order: every source, then the recording product.
        self._claims: list[tuple[ChunkManager, str, WriteDomain]] = [
            (source, label, exclusive_maintenance_domain(label)) for source, label in sources
        ]
        self._claims.append((manager, product, domain))
        self._handles: list[ClaimHandle] = []
        self._admitted = False
        self._holding = False
        self._started = False
        self._start_written = False
        self._ended = False

    # --- admission ---------------------------------------------------------------------

    def admit(self, *, upgrade: bool = False, several_labels: bool = False) -> None:
        """Refuse the run while another claim, an unfinished run or a damaged run blocks it.

        The call takes no claim. Without `upgrade` it reads only, so a dry run calls it and
        stops. A real run passes `upgrade=True`: each product written before the ledger is
        upgraded to it first. On a ledger store every attempt marker refuses; then the
        claims of `ADMISSION_CLAIM_DOMAINS` are read by key, and the claims directory is
        never listed. The run's own id and the holder's run are never blocking.
        Pass `several_labels` when the run's own store has no label stamp and its records
        name several labels. Its refusal then names the records to remove by hand.

        Raises:
            ExclusiveMaintenanceRefusedError: A product holds a claim of another owner, a
                started, damaged or unreadable run, or lacks the holder's exclusive claim.
            LayoutUnknownError: With `upgrade`, a product names a layout this release does
                not write.

        Examples:
            Run the same admission for a dry run and a real run:

                run.admit(upgrade=not dry_run)
                if dry_run:
                    return plan
        """
        if upgrade:
            for manager, product, _domain in self._claims:
                manager.open_for_writing(product=product)
        for manager, product, _domain in self._claims:
            by_hand = several_labels and product == self.product
            self._refuse_blocked(manager, product, held=None, by_hand=by_hand)
        self._admitted = True

    def nothing_to_do(self) -> None:
        """Declare that the run has nothing to do; it records nothing.

        Inside `claimed`, the block then releases the claims on exit.

        Raises:
            RuntimeError: Admission has not passed, or the run has started.

        Examples:
            Report a current store only after admission passed:

                run.admit()
                if current:
                    run.nothing_to_do()
        """
        if not self._admitted:
            raise RuntimeError("a run reports nothing to do only after its admission")
        if self._started:
            raise RuntimeError(f"run {self.run_id} has started, so it has something to do")

    def _refuse_blocked(
        self, manager: ChunkManager, product: str, *, held: str | None, by_hand: bool = False
    ) -> None:
        """Raise the admission refusal for one product, or return when nothing blocks it.

        `held` names the claim domain the run holds on the product, which never blocks.
        `by_hand` makes the refusal name the records to remove by hand.
        The attempt markers are read before the claims: a marker-covered claim is taken
        only under a marker that stays until its claims are retired. The check writes
        nothing, so a refused run leaves the store as it was.
        """
        from firecube.core.controlplane.manager import (
            holder_absent_message,
            is_exclusive_maintenance_holder,
        )

        holder = self.holder_run_id if product == self.product else None
        found = manager.blocking_runs(
            product=product, exempt={self.run_id} | ({holder} if holder else set())
        )
        groups = manager.top_level_directories(product=product)
        claims = manager.find_claims(
            product=product, domain_ids=admission_domain_ids(product, groups)
        )
        blocking = [
            claim
            for claim in claims
            if not (claim.domain == held and claim.owner_id == self.run_id)
            and not is_exclusive_maintenance_holder(claim, product=product, holder_run_id=holder)
        ]
        if blocking or found.runs or found.unreadable:
            raise ExclusiveMaintenanceRefusedError(
                self._refusal(manager, product, blocking, found, by_hand=by_hand),
                product=product,
                claims=[claim.domain for claim in blocking],
                runs=[run.run_id for run in found.runs]
                + [run_id for run_id, _ in found.unreadable],
            )
        if holder is not None and not any(
            is_exclusive_maintenance_holder(claim, product=product, holder_run_id=holder)
            for claim in claims
        ):
            raise ExclusiveMaintenanceRefusedError(
                holder_absent_message(product=product, operation=self.op, holder_run_id=holder),
                product=product,
            )

    def _refusal(
        self,
        manager: ChunkManager,
        product: str,
        claims: Sequence[ClaimInfo],
        found: BlockingRuns,
        *,
        by_hand: bool = False,
    ) -> Message:
        """Name each blocking claim and run, with the clear, abandon or sweep that removes it.

        A marked run that is abandoned, ended or stale names the stale sweep: an abandon
        leaves the marker, and only the sweep removes it. With `by_hand`, name the claim
        records and run directories to remove by hand instead.
        """
        from firecube.core.controlplane.manager import maintenance_refusal_message
        from firecube.core.controlplane.repo import abandon_hint, abandon_needs_confirmation

        runs, unread = found.runs, found.unreadable
        details: list[str] = []
        if claims:
            named = ", ".join(f"{claim.domain} (owner={claim.owner_id})" for claim in claims)
            details.append(f"active write claim(s) exist: {named}")
        if runs or unread:
            named = ", ".join(
                [_run_text(run, tombstoned=run.run_id in found.tombstoned) for run in runs]
                + [f"{run_id} (unreadable: {error})" for run_id, error in unread]
            )
            held = (
                "run(s) hold an attempt marker"
                if found.marked
                else "non-terminal or unreadable run(s) exist"
            )
            details.append(f"{held}: {named}")
        if by_hand:
            return _by_hand_refusal(manager, product, self.op, "; ".join(details), claims, found)
        message = maintenance_refusal_message(
            manager=manager,
            product=product,
            operation=self.op,
            detail="; ".join(details),
            claims=claims,
        )
        # A claim line names the abandon of the run that owns the claim already. A damaged
        # run with event segments needs the confirmation flag. An abandon leaves an ended,
        # abandoned or stale attempt's marker, so those name the sweep, which skips damaged runs.
        swept = [
            run.run_id
            for run in runs
            if found.marked
            and not run.is_damaged
            and (run.run_id in found.tombstoned or run.is_terminal or run.stale)
        ]
        owners = {claim.owner_id for claim in claims}
        confirm = {run.run_id: abandon_needs_confirmation(run) for run in runs}
        uncovered = [
            run_id
            for run_id in [run.run_id for run in runs] + [run_id for run_id, _ in unread]
            if run_id not in swept
            and not any(owner == run_id or owner.startswith(f"{run_id}:") for owner in owners)
        ]
        try:
            product_uri = manager.get_product_root(product)
        except Exception:
            return message
        lines = [
            abandon_hint(product_uri, run_id, confirm=confirm.get(run_id, False))
            for run_id in uncovered
        ]
        if swept:
            lines.append(_sweep_hint(product_uri, swept))
        return Message.join("", [message, *lines]) if lines else message

    # --- claim, records and release --------------------------------------------------------

    @contextmanager
    def claimed(self) -> Iterator[MaintenanceRun]:
        """Hold every claim of the run for the block; record a failure and release on any exit.

        The block acquires each claim, then admits each product again under its claim.
        An exception in the block, `KeyboardInterrupt` included, records the run failed once
        it has started, until its completion record takes effect. A block that starts the run and ends without `complete` fails too.
        The block releases each claim, the last acquired first, and re-raises. An interrupt
        during the release repeats it, then is raised when no exception is pending; a claim
        the release leaves has its heartbeat stopped, so it goes stale. A failed
        record, release or warning never replaces the pending exception. Before `start`, no
        record of the run exists, so an exception records none.

        Yields:
            This run.

        Raises:
            RuntimeError: `admit` has not run, or the block ends after `start` without
                `complete`; the run is then recorded failed.
            ExclusiveMaintenanceRefusedError: Another owner took a claim since the
                admission, or a product refuses the admission under the claim.

        Examples:
            Hold the claims for the work, and record its outcome:

                with run.claimed():
                    run.start()
                    write()
                    run.complete()
        """
        if not self._admitted:
            raise RuntimeError("a run takes its claims only after its admission")
        pending: BaseException | None = None
        try:
            # The run's own handle joins `_handles` as the claim service builds it, so an
            # interrupt before the acquire returns still leaves the claim to release.
            registry = _HandleRegistry(self._handles, owner_id=self.run_id)
            with reporting_claim_loss(registry):
                for manager, product, domain in self._claims:
                    self._acquire(manager, product, domain, registry)
                    if product == self.product and self.holder_run_id is not None:
                        self._refuse_lost_holder(manager)
                    self._refuse_blocked(manager, product, held=domain.identifier)
            self._holding = True
            yield self
            if self._started and not self._ended:
                raise RuntimeError(
                    f"run {self.run_id} left claimed() after start() without complete(); "
                    "it is recorded failed"
                )
        except BaseException as exc:
            pending = exc
            self._holding = False
            self._record_failure(exc)
            raise
        finally:
            try:
                self._holding = False
                self._release_all(pending)
            finally:
                # Cleanup that an interrupt cut short leaves no heartbeat renewing a claim.
                self._stop_heartbeats()

    @property
    def handles(self) -> tuple[ClaimHandle, ...]:
        """The claims the run holds, in acquisition order: every source, then its own product."""
        return tuple(self._handles)

    def start(self, *, recorded: bool = False) -> None:
        """Record the start of the run, before its first write.

        With `record_after_work`, the call writes nothing and marks the work begun. With
        `recorded=True`, the run resumes a started run under its id and writes no start.

        Raises:
            RuntimeError: The run holds no claims, or has started already.
            ProductUnderMaintenanceError: With `run_record`, another owner holds the
                exclusive maintenance claim; the control plane recorded the run failed.

        Examples:
            Resume a started run under its own id:

                with run.claimed():
                    run.start(recorded=pending.is_recorded)
        """
        if not self._holding:
            raise RuntimeError("a run starts only inside claimed()")
        if self._started:
            raise RuntimeError(f"run {self.run_id} has started already")
        self._started = True
        if recorded or self.record_after_work:
            return
        self._record_start()

    def check_claims(self) -> None:
        """Refuse when a claim of the run is no longer its own.

        Reads each claim record once and writes nothing. `complete` calls it first.

        Raises:
            RuntimeError: The call is outside `claimed`, or the run does not hold every claim.
            ClaimLostError: Another process released, cleared or took over a claim of the run.

        Examples:
            Check the claims before a write that must not follow a lost claim:

                run.check_claims()
        """
        if not self._holding or len(self._handles) != len(self._claims):
            raise RuntimeError(f"run {self.run_id} checks its claims only while it holds them all")
        for handle in self._handles:
            handle.confirm()
            if handle.lost:
                raise ClaimLostError(
                    Message(
                        "Run {run_id} lost its claim {claim_domain} of product {product}: "
                        "another process released, cleared or took it over, so the run "
                        "records no completion.",
                        run_id=self.run_id,
                        claim_domain=handle.info.domain,
                        product=handle.info.product,
                    ),
                    domain=handle.info.domain,
                )

    def complete(self) -> None:
        """Record the completion of the run, once every claim is still its own.

        With `record_after_work`, the call writes the start record first. The completion
        record refuses a run that another process ended. With `run_record`, the run record
        decides the outcome. A failed maintenance record after it only warns.

        Raises:
            RuntimeError: The call is outside `claimed`, or the run has not started, or has ended.
            ClaimLostError: A claim of the run is no longer its own.
            RunAlreadyTerminalError: Another process abandoned or ended the run.

        Examples:
            Record the outcome after the last write:

                run.scope_meta.update(documents_written=written)
                run.complete()
        """
        if not self._started or self._ended:
            raise RuntimeError(f"run {self.run_id} has not started, or has ended")
        self.check_claims()  # refuses a call outside claimed() and a missing claim first
        if self.record_after_work:
            self._record_start()
        if self.run_record is None:
            self.manager.record_maintenance_completed(
                product=self.product, run_id=self.run_id, op=self.op, scope_meta=self.scope_meta
            )
            self._ended = True
            return
        self.manager.record_run_terminal(**self._run_fields(), status=RunState.COMPLETE)
        # The terminal record took effect, so no later step may record the run failed.
        self._ended = True
        try:
            self.manager.record_maintenance_completed(
                product=self.product, run_id=self.run_id, op=self.op, scope_meta=self.scope_meta
            )
        except Exception as exc:
            # The maintenance record is information: any failure of it leaves the run complete.
            # A storage client raises its own error types, which this layer must not name.
            self._deliver(
                Message(
                    "Warning: run {run_id} is complete, but its maintenance record is not "
                    "written: {error}",
                    run_id=self.run_id,
                    error=_error_text(exc),
                )
            )

    def _acquire(
        self,
        manager: ChunkManager,
        product: str,
        domain: WriteDomain,
        registry: _HandleRegistry,
    ) -> None:
        """Acquire one claim into `_handles`; refuse a conflict as the admission refuses."""
        registry.expected = domain.identifier
        try:
            handle = manager.acquire_claim(
                product=product, domain=domain, owner_id=self.run_id, describe_conflict=False
            )
            if _owned(handle, self.run_id, domain.identifier):
                _register(self._handles, handle)
        except ClaimConflictError as exc:
            # The claim was taken since the admission: name its owner as the admission does.
            self._refuse_blocked(manager, product, held=None)
            raise ExclusiveMaintenanceRefusedError(
                Message(
                    "Cannot run {operation} for product {product}: {error}.",
                    operation=self.op,
                    product=product,
                    error=_error_text(exc),
                ),
                product=product,
                claims=[domain.identifier],
            ) from exc

    def _refuse_lost_holder(self, manager: ChunkManager) -> None:
        """Refuse when the holder no longer owns the exclusive claim; read the claim by name."""
        from firecube.core.controlplane.manager import exclusive_maintenance_holder_refusal

        assert self.holder_run_id is not None
        refusal = exclusive_maintenance_holder_refusal(
            manager=manager,
            product=self.product,
            operation=self.op,
            holder_run_id=self.holder_run_id,
        )
        if refusal is not None:
            raise ExclusiveMaintenanceRefusedError(refusal, product=self.product)

    def _run_fields(self) -> dict[str, Any]:
        """Return the arguments every run record of `run_record` shares."""
        assert self.run_record is not None
        record = self.run_record
        return {
            "product": self.product,
            "run_id": self.run_id,
            "output_path": record.target_uri,
            "output_format": record.output_format,
            "size": 0,
            "meta": dict(record.meta),
        }

    def _record_start(self) -> None:
        if self.run_record is not None:
            try:
                self.manager.record_run_started(**self._run_fields())
            except ProductUnderMaintenanceError:
                # The control plane recorded the refused start failed itself.
                self._ended = True
                raise
        self.manager.record_maintenance_started(
            product=self.product, run_id=self.run_id, op=self.op, scope_meta=self.scope_meta
        )
        self._start_written = True

    def _record_failure(self, exc: BaseException) -> None:
        """Record a started run failed; warn, never raise, so the caller's exception stands."""
        if not self._started or self._ended:
            return
        self._ended = True
        error = str(_error_text(exc))
        try:
            if self.record_after_work and not self._start_written:
                self._record_start()
            if self.run_record is not None:
                self.manager.record_run_failed(**self._run_fields(), error=error)
            self.manager.record_maintenance_failed(
                product=self.product,
                run_id=self.run_id,
                op=self.op,
                scope_meta=self.scope_meta,
                error=error,
            )
        except BaseException as record_exc:
            # A second interrupt, or a run that another process ended, never replaces `exc`.
            self._deliver(
                Message(
                    "Warning: the failure of run {run_id} is not recorded: {error}",
                    run_id=self.run_id,
                    error=_error_text(record_exc),
                )
            )

    def _deliver(self, line: str, errors: list[BaseException] | None = None) -> None:
        """Pass one warning line to `warn`; a raising callback adds its error to `errors`."""
        try:
            self.warn(line)
        except BaseException as exc:
            if errors is not None:
                errors.append(exc)

    def _release_all(self, pending: BaseException | None) -> None:
        """Release every claim; an interrupt during the release repeats it.

        The release runs at most `_RELEASE_ATTEMPTS` times, so a repeated interrupt still
        ends the command; each claim left then warns and goes stale. With no `pending`
        exception, the first exception of the release is raised after the last attempt;
        with one, `pending` stands.
        """
        raised: BaseException | None = None
        for _attempt in range(_RELEASE_ATTEMPTS):
            try:
                self._release(pending if pending is not None else raised)
                break
            except BaseException as exc:
                raised = exc if raised is None else raised
                if not self._handles:
                    break
        else:
            assert raised is not None  # only an exception leaves a claim in `_handles`
            for handle in self._handles:
                self._warn_unreleased(handle, raised)
        if raised is not None and pending is None:
            raise raised

    def _stop_heartbeats(self) -> None:
        """Stop the heartbeat of every claim still held, so each goes stale; write nothing.

        An interrupt repeats the stop, at most `_RELEASE_ATTEMPTS` times, and is raised after it.
        """
        interrupt: BaseException | None = None
        for _attempt in range(_RELEASE_ATTEMPTS):
            try:
                for handle in self._handles:
                    _stop_heartbeat(handle)
                break
            except BaseException as exc:
                interrupt = exc if interrupt is None else interrupt
        if interrupt is not None:
            raise interrupt

    def _release(self, pending: BaseException | None) -> None:
        """Release every claim, the last acquired first; a failed release or warning goes on.

        A failed release warns and drops its claim. An interrupt leaves the claim it
        interrupts in `_handles` and propagates. With no `pending` exception, the first
        warning failure is raised after the last release; with one, `pending` stands.
        """
        errors: list[BaseException] = []
        while self._handles:
            handle = self._handles[-1]
            try:
                handle.release()
            except Exception as exc:
                _stop_heartbeat(handle)  # the claim goes stale instead of being renewed
                self._warn_unreleased(handle, exc, errors)
            # A release is idempotent: a claim whose release returned and was not dropped yet
            # is released again, as a no-op, by the next attempt.
            self._handles.pop()
        if errors and pending is None:
            raise errors[0]

    def _warn_unreleased(
        self, handle: ClaimHandle, exc: BaseException, errors: list[BaseException] | None = None
    ) -> None:
        """Warn that `handle` is not released, naming its claim, its path and `exc`."""
        self._deliver(
            Message(
                "Warning: claim {claim_domain} at {claim_path} not released: {error}",
                claim_domain=handle.info.domain,
                claim_path=handle.claim_path.to_str(),
                error=_error_text(exc),
            ),
            errors,
        )


class _HandleRegistry(ClaimLossLatch):
    """A claim-loss latch that adds the run's own claim handle to `handles` as it is built.

    A handle counts as the run's own only when its owner is `owner_id` and its domain is
    `expected`, the domain the run is acquiring now. Any other handle is ignored.
    """

    def __init__(self, handles: list[ClaimHandle], *, owner_id: str) -> None:
        super().__init__()
        self._registered = handles
        self._owner_id = owner_id
        self.expected: str | None = None

    def track(self, handle: ClaimHandle) -> None:
        """Register and track `handle` when it is the claim the run is acquiring now."""
        if self.expected is None or not _owned(handle, self._owner_id, self.expected):
            return  # another owner's claim, built on this thread: never the run's to release
        _register(self._registered, handle)
        super().track(handle)


def _owned(handle: ClaimHandle, owner_id: str, domain: str) -> bool:
    """Tell whether `handle` holds the claim on `domain` for `owner_id`."""
    return handle.info.owner_id == owner_id and handle.info.domain == domain


def _stop_heartbeat(handle: ClaimHandle) -> None:
    """Stop the heartbeat of `handle` without touching its record, as `release` does first."""
    # `ClaimHandle` offers no public stop; `release` sets this event before anything else.
    handle._stop.set()


def _register(handles: list[ClaimHandle], handle: ClaimHandle) -> None:
    """Add `handle` to `handles` once, by identity."""
    if all(held is not handle for held in handles):
        handles.append(handle)


def _run_text(run: RunInfo, *, tombstoned: bool = False) -> str:
    """Name a blocking run with its status, why it is damaged, and whether it is abandoned."""
    if run.is_damaged:
        return f"{run.run_id} (status={run.status}: {describe_damage(run.error)})"
    if tombstoned:
        return f"{run.run_id} (status={run.status}, attempt marker tombstoned)"
    return f"{run.run_id} (status={run.status})"


def _by_hand_refusal(
    manager: ChunkManager,
    product: str,
    operation: str,
    detail: str,
    claims: Sequence[ClaimInfo],
    found: BlockingRuns,
) -> Message:
    """Refuse the admission, naming each blocking record to remove by hand.

    Name no recovery command: on a store whose records name several labels, none runs. Name
    each claim record, the directory of each run that has a record, and each attempt marker
    of a blocking run. A read error or an unresolved product root drops the records.
    """
    from firecube.core.controlplane.manager import maintenance_refusal_message

    refusal = maintenance_refusal_message(
        manager=manager, product=product, operation=operation, detail=detail, claims=()
    )
    # A run that only a marker names has an empty `run_dir`: its directory is not named.
    with_dir = [run.run_id for run in found.runs if run.run_dir]
    with_dir += [run_id for run_id, _error in found.unreadable]
    blocking = {run.run_id for run in found.runs} | {run_id for run_id, _ in found.unreadable}
    try:
        product_uri = manager.get_product_root(product)
        runs_dir = StorageUri.parse(manager.get_control_root(product)).join(RUNS_DIRNAME)
        markers = manager.repo.attempt_markers(product) if found.marked else []
        records = [claim.claim_path for claim in claims]
        for run_id in sorted(blocking):
            if run_id in with_dir:
                records.append(runs_dir.join(run_id).to_str())
            records += [view.uri.to_str() for view in markers if view.run_id == run_id]
        labels_left = manager.labels_left_after_removal(product, records)
    except Exception:
        return refusal
    by_hand = by_hand_recovery(
        product_uri,
        records,
        label=product,
        labels_left=labels_left,
        markers=any(view.run_id in blocking for view in markers),
    )
    return Message.join("", [refusal, by_hand])


def _sweep_hint(product_uri: str, run_ids: Sequence[str]) -> Message:
    """Name the stale sweep, which removes the markers of `run_ids` once they are stale."""
    sweep = Operation(
        "abandon_run",
        target=product_uri,
        all_stale=True,
        reason=Placeholder('"<reason>"'),
        yes_i_really_mean_it=True,
    )
    return Message(
        "\nThe attempt marker of run(s) {run_ids} stays until its process exits. If no "
        "process of the run is running, the stale sweep removes the marker once its "
        "heartbeat is {stale_s} s old, after it retires the claims of the attempt:\n  {sweep}",
        run_ids=", ".join(run_ids),
        stale_s=int(ATTEMPT_STALE_S),
        sweep=sweep,
    )
