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

"""Shared datatypes for ingestion plugins and runners."""

from __future__ import annotations

import re
import warnings
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from firecube.core.errors import ConfigurationError, FirecubeError, Message, Param

from .result_metrics import (  # pyright: ignore[reportMissingImports]
    OutputPaths,
    ResultMetrics,
    _coerce_output_paths,
    _coerce_result_metrics,
)

if TYPE_CHECKING:
    from firecube.core.storage import StorageWriteResult
    from firecube.core.storage.session import StorageSession

    # Avoid circular import at runtime
    from firecube.ingestor.contracts.interfaces import IngestionTelemetry


# Internal constants
BATCH_META_TIMESTAMPS = "timestamps"

_SLOT_GROUP_SAFE = re.compile(r"^[A-Za-z0-9_.\-]+$")


@dataclass(frozen=True, slots=True)
class ExecutionParams:
    """How one run executes: its write mode, slot window, static-array owner and dry run.

    Options and plugin configuration never carry these fields. Construction validates them.

    Attributes:
        write_mode: ``"direct"`` (the default) writes the target in place; ``"staged"`` builds the
            output in a workspace, then uploads it, and only a staged run gets the promotion checks.
        slot_start: First slot index of an orchestrated parallel run.
        slot_end: One past the last slot index of an orchestrated parallel run.
        slot_size: Slot width the CLI used to derive the slot range from the environment.
        slot_group: The Zarr group this worker owns in a multi-group slot run.
        suppress_static_emission_for_non_owner: Skip static-array writes unless ``slot_start``
            equals ``static_owner_slot_start``.
        static_owner_slot_start: The slot start of the worker that writes static arrays.
        dry_run: Plan the run and report what would block it, without writing anything.
    """

    write_mode: str = "direct"
    slot_start: int | None = None
    slot_end: int | None = None
    slot_size: int | None = None
    slot_group: str | None = None
    suppress_static_emission_for_non_owner: bool = False
    static_owner_slot_start: int | None = None
    dry_run: bool = False

    def __post_init__(self) -> None:
        if self.suppress_static_emission_for_non_owner and self.static_owner_slot_start is None:
            raise ConfigurationError(
                "suppress_static_emission_for_non_owner=True requires static_owner_slot_start"
            )
        if self.suppress_static_emission_for_non_owner and self.slot_start is None:
            raise ConfigurationError(
                "suppress_static_emission_for_non_owner=True requires slot_start to be set "
                "(serial runs would silently skip all static writes without a slot boundary)"
            )

        if self.slot_group is not None and not self.slot_group.strip():
            raise ValueError(
                "slot_group must be a non-empty string when set; got empty or whitespace string."
            )
        if self.slot_group is not None and not _SLOT_GROUP_SAFE.match(self.slot_group):
            warnings.warn(
                f"slot_group={self.slot_group!r} contains characters outside [A-Za-z0-9_.-]; "
                f"will be URL-encoded in run_id and WAL paths. This works correctly but may "
                f"make run IDs less human-readable. Consider sanitizing your zarr_schema() "
                f"group names if you control them.",
                stacklevel=2,
            )

        if self.slot_start is None and self.slot_end is None:
            return

        if self.slot_start is None or self.slot_end is None:
            raise ValueError(
                Message(
                    "{slot_start} and {slot_end} must be provided together",
                    slot_start=Param("slot_start"),
                    slot_end=Param("slot_end"),
                )
            )

        if self.slot_start < 0:
            raise ValueError(f"slot_start must be non-negative, got {self.slot_start}")
        if self.slot_end < 0:
            raise ValueError(f"slot_end must be non-negative, got {self.slot_end}")
        if self.slot_start >= self.slot_end:
            raise ValueError(
                f"slot_start must be < slot_end, got [{self.slot_start}, {self.slot_end})"
            )


@dataclass(slots=True)
class StorageContext:
    """Storage sessions for an ingestion run, keyed by role.

    Each field binds one storage role to a session that the engine creates
    from the resolved target and selected storage driver. Plugins reach it
    through `PluginContext.storage` and should treat the bound
    sessions as engine-owned handles: use them to inspect the product
    identity and perform storage operations, but do not replace or close
    them.

    Attributes:
        output: Session bound to the run's output target, or ``None`` when
            the engine has not bound output storage. The session exposes the
            product identity (``output.product``) and filesystem-level
            operations (``exists``, ``open``, ...) routed through the
            selected storage driver.
    """

    output: StorageSession | None = None


@dataclass(slots=True)
class IngestContext:
    """Caller-provided input context for one ingestion run.

    ``sources`` holds every input of the run in the order given. ``source`` is kept
    for callers with one input: a lone ``source`` is mirrored into ``sources``, and
    when ``sources`` is given, ``source`` becomes its single entry, or ``""`` when it
    has none or several.

    The CLI passes each ``--input-data`` value as given: a ``file://``, ``s3://`` or
    ``stac://`` URI. A library caller may pass a local path. Use
    ``local_path_from_target`` from ``firecube.core.api`` for the local path of a
    ``file://`` value.

    The ingestor class declares the output format. Leave ``output_format`` unset or name that
    format; ``run`` refuses another with ``ConfigurationError``.

    ``execution`` holds the write mode and slot window of the run, as `ExecutionParams`.
    """

    source: str = ""
    target: str | None = None
    in_memory: bool = True
    output_format: str | None = None
    options: dict[str, Any] = field(default_factory=dict)
    storage: StorageContext | None = None

    # Engine-injected runtime configuration (READ-ONLY for plugins)
    run_id: str | None = None

    # Core-injected telemetry sink (metrics + tracing). Plugins should only call
    # this object; they must not import Prometheus/OTel directly.
    telemetry: IngestionTelemetry | None = None

    sources: tuple[str, ...] = ()
    execution: ExecutionParams = field(default_factory=ExecutionParams)

    def __post_init__(self) -> None:
        if self.sources:
            self.sources = tuple(str(source) for source in self.sources)
            self.source = self.sources[0] if len(self.sources) == 1 else ""
        elif self.source:
            self.sources = (str(self.source),)

    def option(self, key: str, default: Any = None) -> Any:
        """Convenience accessor for optional plugin parameters."""
        return self.options.get(key, default)


@dataclass(slots=True)
class RuntimeIdentity:
    """Run identity and workspace location for one execution."""

    run_id: str
    temp_root: Path | None = None


@dataclass(slots=True)
class RuntimeFlags:
    """Engine-owned execution flags for one run."""

    force_reingest: bool = False
    incremental: bool = False
    dry_run: bool = False


@dataclass(slots=True)
class RuntimeServices:
    """Internal service handles used by runtime-only context behavior."""

    materializer: Any | None = field(default=None, repr=False, compare=False)


@dataclass(slots=True)
class RuntimeIngestContext(IngestContext):
    """Engine-owned runtime context copied from ``IngestContext``.

    This carries internal execution-only state and must never be reused across runs.
    """

    identity: RuntimeIdentity = field(default_factory=lambda: RuntimeIdentity(run_id=""))
    flags: RuntimeFlags = field(default_factory=RuntimeFlags)
    services: RuntimeServices = field(default_factory=RuntimeServices)

    @classmethod
    def from_ingest_context(
        cls,
        ctx: IngestContext,
        *,
        run_id: str,
        temp_root: Path | None,
        materializer: Any,
    ) -> RuntimeIngestContext:
        """Build an isolated runtime copy without mutating the caller context."""
        options = dict(ctx.options or {})
        options.setdefault("run_id", run_id)
        return cls(
            source=ctx.source,
            sources=ctx.sources,
            target=ctx.target,
            in_memory=ctx.in_memory,
            output_format=ctx.output_format,
            options=options,
            storage=ctx.storage,
            run_id=run_id,
            telemetry=ctx.telemetry,
            execution=ctx.execution,
            identity=RuntimeIdentity(run_id=run_id, temp_root=temp_root),
            services=RuntimeServices(materializer=materializer),
        )

    @property
    def temp_root(self) -> Path | None:
        """Per-run workspace root used for materialization and temporary files."""
        return self.identity.temp_root

    @temp_root.setter
    def temp_root(self, value: Path | None) -> None:
        """Update the per-run workspace root for this runtime context."""
        self.identity.temp_root = value

    @property
    def force_reingest(self) -> bool:
        """Whether this run is allowed to overwrite existing slice data."""
        return self.flags.force_reingest

    @force_reingest.setter
    def force_reingest(self, value: bool) -> None:
        """Set overwrite behavior for this runtime execution."""
        self.flags.force_reingest = bool(value)

    @property
    def incremental(self) -> bool:
        """Whether plugin logic should prefer incremental update behavior."""
        return self.flags.incremental

    @incremental.setter
    def incremental(self, value: bool) -> None:
        """Set incremental processing preference for this runtime execution."""
        self.flags.incremental = bool(value)

    @property
    def dry_run(self) -> bool:
        """Whether this run only plans and writes nothing."""
        return self.flags.dry_run

    @dry_run.setter
    def dry_run(self, value: bool) -> None:
        """Set whether this run only plans."""
        self.flags.dry_run = bool(value)

    @property
    def _materializer(self) -> Any | None:
        return self.services.materializer

    @_materializer.setter
    def _materializer(self, value: Any | None) -> None:
        self.services.materializer = value

    def materialize(self, source: Any) -> Path:
        """Ensure the source file is available locally and return its path.

        If the file is remote (e.g. S3), it will be downloaded to the per-run cache.
        If it's already local, the path is returned directly.
        """
        if self.services.materializer:
            return self.services.materializer(source)

        # Fallback for local files if no materializer configured
        if isinstance(source, (str, Path)):
            p = Path(source).resolve()  # firecube: STORAGE-URI
            if p.exists():
                return p

        # Fallback for SourceFile protocol
        local_path = getattr(source, "local_path", None)
        if callable(local_path):
            lp = local_path()
            if isinstance(lp, Path):
                return lp
            if isinstance(lp, str):
                return Path(lp).resolve()

        raise RuntimeError("MaterializationContext not configured: cannot materialize source.")


class PluginContext:
    """Read-only per-run context handed to every plugin-facing hook.

    The engine builds one instance per run from the caller's
    `IngestContext` plus its own runtime state, and passes it to
    plugin hooks such as ``discover_source_files``, ``get_batch_groups``,
    and ``build_dataset``. Plugin authors never construct it themselves.

    All members are read-only. In particular, `options` is a detached
    immutable copy taken when the context is created, and attribute access
    outside the documented surface raises ``AttributeError``.
    """

    def __init__(self, ctx: RuntimeIngestContext):
        self._ctx = ctx
        raw_options = getattr(ctx, "options", {}) or {}
        if not isinstance(raw_options, dict):
            try:
                raw_options = dict(raw_options)
            except Exception:
                raw_options = {}
        self._options = MappingProxyType(dict(raw_options))

    @property
    def sources(self) -> tuple[str, ...]:
        """Every input data location of this run, in the order the caller gave them.

        From the CLI, each entry is an ``--input-data`` value as given: a ``file://``
        or ``s3://`` URI, or a ``stac://<host>/<api-root>/collections/<id>`` STAC API
        collection. ``local_path_from_target`` from ``firecube.core.api`` gives the
        local path of a ``file://`` entry. A library caller may pass a local path.
        Empty when the run has no input. The default ``discover_source_files``
        implementation discovers items from all of them.
        """
        return self._ctx.sources

    @property
    def source(self) -> str:
        """The single input data location of this run, as provided by the caller.

        From the CLI, the ``--input-data`` value as given: a ``file://``, ``s3://``
        or ``stac://`` URI. ``local_path_from_target`` from ``firecube.core.api``
        gives the local path of a ``file://`` value. A library caller may pass a
        local path. ``""`` when the run has none. Plugins with custom discovery may
        interpret it freely. A run may have several inputs; read `sources`
        to handle them.

        Raises:
            ConfigurationError: If the run has more than one input.
        """
        sources = self._ctx.sources
        if len(sources) > 1:
            raise ConfigurationError(
                Message(
                    "This run has {count} sources ({sources}); a hook that reads one "
                    "source reads ctx.source. Read ctx.sources to handle several, or pass "
                    "one {input_data}.",
                    count=len(sources),
                    sources=", ".join(sources),
                    input_data=Param("input_data"),
                )
            )
        return sources[0] if sources else ""

    @property
    def target(self) -> str | None:
        """Output target URI for this run, or ``None`` when not provided.

        Taken from the caller's `IngestContext.target`. The engine
        resolves the actual store location from it together with the
        configured write mode, so plugins should treat it as declarative
        rather than writing to it directly.
        """
        return self._ctx.target

    @property
    def in_memory(self) -> bool:
        """Whether intermediate processing should stay in memory.

        Set by the caller (e.g. the ``--in-memory`` CLI flag). When true,
        plugins that stage data (such as DuckDB-backed plugins) should use
        in-memory state instead of files under `temp_root`.
        """
        return self._ctx.in_memory

    @property
    def output_format(self) -> str | None:
        """The output format the ingestor class declares in ``output_format``.

        The built-in templates declare ``"zarr"``, ``"parquet"`` or ``"tensogram"``.
        """
        return self._ctx.output_format

    @property
    def execution(self) -> ExecutionParams:
        """The write mode and slot window of this run, as frozen `ExecutionParams`."""
        return self._ctx.execution

    @property
    def storage(self) -> StorageContext | None:
        """Storage sessions bound to this run, keyed by role, or ``None``.

        When output storage is bound, ``storage.output`` is the session for
        the run's output target. See `StorageContext`.
        """
        return self._ctx.storage

    @property
    def temp_root(self) -> Path | None:
        """Per-run workspace directory, or ``None`` when no workspace exists.

        Created by the engine at run start. Materialized source files and
        other temporary artifacts live under this root; it may be deleted
        when the run finishes, so nothing durable should be stored here.
        """
        return self._ctx.temp_root

    @property
    def force_reingest(self) -> bool:
        """Whether this run is allowed to overwrite existing slice data.

        Engine-owned flag (e.g. ``--option force_reingest=true``); read-only
        for plugins.
        """
        return self._ctx.force_reingest

    @property
    def incremental(self) -> bool:
        """Whether plugin logic should prefer incremental update behavior.

        Engine-owned flag; read-only for plugins. When true, plugins that
        support it should update existing output instead of reprocessing
        from scratch.
        """
        return self._ctx.incremental

    @property
    def dry_run(self) -> bool:
        """Whether the engine is planning a dry run (``ingest --dry-run``).

        Engine-owned flag; read-only for plugins. A dry run calls only the
        planning hooks, such as discovery, filtering and grouping. It
        processes no batch.
        """
        return self._ctx.dry_run

    @property
    def telemetry(self) -> IngestionTelemetry | None:
        """Telemetry sink for this run, or ``None`` when not configured.

        Plugins should record metrics and tracing spans only through this
        object (``emit()``, ``span()``) instead of importing a telemetry
        backend directly.
        """
        return self._ctx.telemetry

    @property
    def options(self) -> dict[str, Any]:
        """Plugin options for this run as an immutable mapping.

        The runtime context stores options in a mutable dictionary. This
        property exposes a detached copy wrapped in `types.MappingProxyType`,
        including supplied options and engine-added values such as ``run_id``.
        Its entries cannot be assigned or removed; later runtime dictionary
        changes are not reflected in it. Typed configuration defaults
        are not inserted into this mapping; use the ingestor's validated
        engine, template, and plugin configuration instances for those.
        """
        return self._options  # type: ignore[return-value]

    @property
    def run_id(self) -> str | None:
        """Stable run identifier assigned by the engine for this execution."""
        return self._ctx.run_id

    def option(self, key: str, default: Any = None) -> Any:
        """Return a single option value with a fallback.

        Args:
            key: Option name as passed by the caller (e.g. via ``--option``).
            default: Value returned when the option is not set.

        Returns:
            The value from `options`, or ``default`` when missing.
        """
        return self._options.get(key, default)

    def materialize(self, source: Any) -> Path:
        """Ensure a source file is available locally and return its path.

        Remote sources (e.g. S3 URIs) are downloaded into the per-run cache
        under `temp_root`; already-local paths are returned directly. This
        materializes one file without opening or extracting archives. Cached
        paths have a per-run lifetime; readers must finish before workspace
        cleanup. Local source files remain caller-owned.

        Args:
            source: A local path, a ``file://`` or ``s3://`` URI, a discovered
                ``SourceItem``, or a source-file object.

        Returns:
            Local filesystem path to the materialized file.

        Raises:
            RuntimeError: If no materializer is configured for the run and
                the source cannot be resolved to an existing local file.

        Examples:
            Resolve discovered items before handing them to a reader that
            only accepts local paths:

                def build_dataset(self, group, items, ctx):
                    paths = [ctx.materialize(item) for item in items]
                    return xr.open_mfdataset(paths, combine="by_coords")
        """
        return self._ctx.materialize(source)

    def __getattr__(self, name: str) -> Any:
        # PluginContext is intentionally narrow: hooks must only rely on the
        # explicitly exposed read-only API above.
        if name in ("_chunk_manager", "_materializer"):
            raise AttributeError(f"Access to {name} is forbidden in PluginContext")
        raise AttributeError(f"{name} is not available on PluginContext")


@dataclass(slots=True, init=False)
class IngestResult:
    """Final result of one ingestion run.

    Aggregates the run's output locations (``outputs``) and merged metrics
    (``metrics``) after all batches have completed. When output storage is
    bound, the engine additionally records the storage completion outcome
    (``storage_result``), the effective write mode (``write_mode_applied``),
    and a manifest summary (``manifest``) before returning the result to
    the caller.

    ``run_id`` names the run the engine executed: the run record under
    ``.firecube/runs/`` carries the same id, the pod run id in a slot-window run.
    A dry run records nothing and reports the id it planned. A result built
    outside the engine may leave it ``None``.
    """

    output_format: str
    outputs: OutputPaths = field(default_factory=OutputPaths)
    metrics: ResultMetrics = field(default_factory=ResultMetrics)
    registered: bool = False
    spans_recorded: bool = False
    storage_result: StorageWriteResult | None = None
    write_mode_applied: str | None = None
    manifest: dict | None = None
    run_id: str | None = None

    def __init__(
        self,
        *,
        output_format: str,
        outputs: OutputPaths | None = None,
        metrics: ResultMetrics | dict[str, Any] | None = None,
        registered: bool = False,
        spans_recorded: bool = False,
        storage_result: StorageWriteResult | None = None,
        write_mode_applied: str | None = None,
        manifest: dict | None = None,
        run_id: str | None = None,
    ) -> None:
        self.output_format = output_format
        self.outputs = _coerce_output_paths(outputs, output_format=output_format)
        self.metrics = _coerce_result_metrics(metrics)
        self.registered = registered
        self.spans_recorded = spans_recorded
        self.storage_result = storage_result
        self.write_mode_applied = write_mode_applied
        self.manifest = manifest
        self.run_id = run_id

    @property
    def output_path(self) -> Path | str | None:
        """Compatibility view of the primary output path."""
        return self.outputs.primary

    def all_outputs(self) -> OutputPaths:
        """Return the typed outputs container for compatibility callers."""
        return self.outputs


@dataclass(slots=True)
class PipelineBatch:
    """A batch of data ready for processing in the pipeline."""

    batch_id: str
    data_path: Path
    items: list[Any] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)
    size_bytes: int = 0
    files_count: int = 0
    groups: list[str] = field(
        default_factory=list
    )  # Logical groups (e.g. horizons) covered by this batch


@dataclass(slots=True, init=False)
class PipelineResult:
    """Result from a pipeline batch processing.

    Attributes:
        error: Why the batch failed, as text; `None` on success.
        failure: The `FirecubeError` that failed the batch, so callers read its facts without
            parsing `error`. `None` on success and for any other exception.
    """

    batch: PipelineBatch
    output_format: str = "zarr"
    outputs: OutputPaths = field(default_factory=OutputPaths)
    duration_s: float = 0.0
    cpu_time_s: float = 0.0
    io_time_s: float = 0.0
    metrics: ResultMetrics = field(default_factory=ResultMetrics)
    success: bool = True
    error: str | None = None
    attempted: bool = True
    failure: FirecubeError | None = None

    def __init__(
        self,
        *,
        batch: PipelineBatch,
        outputs: OutputPaths | None = None,
        duration_s: float = 0.0,
        cpu_time_s: float = 0.0,
        io_time_s: float = 0.0,
        metrics: ResultMetrics | dict[str, Any] | None = None,
        success: bool = True,
        error: str | None = None,
        output_format: str = "zarr",
        attempted: bool = True,
        failure: FirecubeError | None = None,
    ) -> None:
        self.batch = batch
        self.output_format = output_format
        self.outputs = _coerce_output_paths(outputs, output_format=output_format)
        self.duration_s = duration_s
        self.cpu_time_s = cpu_time_s
        self.io_time_s = io_time_s
        self.metrics = _coerce_result_metrics(metrics)
        self.success = success
        self.error = error
        # False when the host refused to run the batch because the run had
        # already halted after an earlier failure; such results are
        # neither successes nor failures and never reach the batch hooks.
        self.attempted = attempted
        self.failure = failure

    @property
    def output_path(self) -> Path | str | None:
        """Compatibility view of the primary output path."""
        return self.outputs.primary


@dataclass(slots=True, frozen=True)
class PipelineRunState:
    """Immutable snapshot of a pipeline run passed to lifecycle hooks.

    Captures the planned batches, worker/batch-size configuration, timing
    counters, and (once available) per-batch results and aggregated totals.
    Instances are frozen: hooks such as ``on_pipeline_start`` observe the
    state but cannot mutate it.

    ``results`` holds one entry per attempted batch. Batches the runner did
    not attempt because the host halted after an earlier failure are listed
    in ``batches_not_attempted`` instead.
    """

    product: str
    pipeline_workers: int
    batch_size: int
    batches: tuple[PipelineBatch, ...]
    ingestion_start_time: float
    batch_creation_duration: float
    processing_start_time: float
    processing_duration: float = 0.0
    total_ingestion_duration: float = 0.0
    results: tuple[PipelineResult, ...] = field(default_factory=tuple)
    total_metrics: dict[str, Any] = field(default_factory=dict)
    total_rows_processed: int = 0
    hook_failures: int = 0
    cpu_time_total: float = 0.0
    io_time_total: float = 0.0
    batches_not_attempted: tuple[PipelineBatch, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "batches", tuple(self.batches))
        object.__setattr__(self, "results", tuple(self.results))
        object.__setattr__(self, "batches_not_attempted", tuple(self.batches_not_attempted))
