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

import json
import subprocess
import sys
from contextlib import contextmanager
from typing import Any

from click.testing import CliRunner
from opentelemetry.sdk.trace import TracerProvider

import firecube.cli.main as cli_main
from firecube.core import observability as observability_module
from firecube.core.observability import (
    init_observability,
    is_initialized,
    set_initialized,
    shutdown_observability,
    tracing,
)
from firecube.core.observability.tracing import configure_tracing, shutdown_tracing


def setup_function() -> None:
    tracing._TRACER_PROVIDER = None
    tracing.trace.set_tracer_provider = lambda provider: None
    set_initialized(False)


def teardown_function() -> None:
    tracing._TRACER_PROVIDER = None
    set_initialized(False)


def test_provider_stored(monkeypatch):
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    monkeypatch.delenv("OTEL_DEBUG", raising=False)

    provider = configure_tracing("test")

    assert tracing._TRACER_PROVIDER is provider
    assert isinstance(tracing._TRACER_PROVIDER, TracerProvider)


def test_shutdown_clears_provider(monkeypatch):
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    monkeypatch.delenv("OTEL_DEBUG", raising=False)

    configure_tracing("test")

    assert shutdown_tracing() is True
    assert tracing._TRACER_PROVIDER is None


def test_shutdown_no_provider():
    tracing._TRACER_PROVIDER = None

    assert shutdown_tracing() is False
    assert tracing._TRACER_PROVIDER is None


def test_shutdown_handles_exception():
    class FailingProvider:
        def force_flush(self, timeout_millis: int):
            return True

        def shutdown(self):
            raise RuntimeError("boom")

    tracing._TRACER_PROVIDER = FailingProvider()

    assert shutdown_tracing() is False
    assert tracing._TRACER_PROVIDER is None


def test_shutdown_after_init(monkeypatch):
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    monkeypatch.delenv("OTEL_DEBUG", raising=False)

    init_observability("test")

    assert is_initialized() is True

    shutdown_observability()

    assert is_initialized() is False
    assert tracing._TRACER_PROVIDER is None


def test_shutdown_idempotent(monkeypatch):
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    monkeypatch.delenv("OTEL_DEBUG", raising=False)

    init_observability("test")
    assert is_initialized() is True

    shutdown_observability()
    assert is_initialized() is False
    assert tracing._TRACER_PROVIDER is None

    shutdown_observability()
    assert is_initialized() is False
    assert tracing._TRACER_PROVIDER is None


_RECONFIGURE_SCRIPT = """
import json, logging, io, os
os.environ["OTEL_DEBUG"] = "true"
os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT", None)
from opentelemetry import trace
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from firecube.core.observability import tracing

log = io.StringIO()
logging.getLogger().addHandler(logging.StreamHandler(log))
exporters = []
def make_exporter():
    exporters.append(InMemorySpanExporter())
    return exporters[-1]
tracing.ConsoleSpanExporter = make_exporter

rounds = []
for i in range(2):
    tracing.configure_tracing("probe")
    with tracing.span(f"round-{i}"):
        pass
    processors = trace.get_tracer_provider()._active_span_processor._span_processors
    rounds.append({
        "processors": len(processors),
        "spans": [s.name for s in exporters[-1].get_finished_spans()],
    })
    tracing.shutdown_tracing()
print(json.dumps({"rounds": rounds, "already_shutdown": log.getvalue().lower().count("already shutdown")}))
"""


def test_reconfigure_after_shutdown_keeps_one_live_processor():
    # Subprocess: the module fixture stubs trace.set_tracer_provider, and
    # OpenTelemetry sets the global provider only once per process.
    result = subprocess.run(
        [sys.executable, "-c", _RECONFIGURE_SCRIPT],
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    )

    report = json.loads(result.stdout.strip().splitlines()[-1])

    assert report["already_shutdown"] == 0
    assert [r["processors"] for r in report["rounds"]] == [1, 1]
    assert [r["spans"] for r in report["rounds"]] == [["round-0"], ["round-1"]]


_HOST_PROVIDER_SCRIPT = """
import json, os
os.environ.pop("OTEL_DEBUG", None)
os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT", None)
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from firecube.core.observability import tracing

host_exporter = InMemorySpanExporter()
host_provider = TracerProvider()
host_provider.add_span_processor(SimpleSpanProcessor(host_exporter))
trace.set_tracer_provider(host_provider)

rounds = []
for i in range(2):
    tracing.configure_tracing("probe")
    with tracing.span(f"firecube-{i}"):
        pass
    tracing.shutdown_tracing()
    with trace.get_tracer("host").start_as_current_span(f"host-{i}"):
        pass
    rounds.append({
        "global_is_host": trace.get_tracer_provider() is host_provider,
        "host_spans": [s.name for s in host_exporter.get_finished_spans()],
    })
print(json.dumps(rounds))
"""


def test_host_tracer_provider_survives_two_command_cycles():
    # Subprocess: OpenTelemetry sets the global provider once per process, and the
    # host application installs its provider before firecube configures tracing.
    result = subprocess.run(
        [sys.executable, "-c", _HOST_PROVIDER_SCRIPT],
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    )

    rounds = json.loads(result.stdout.strip().splitlines()[-1])

    assert [r["global_is_host"] for r in rounds] == [True, True]
    assert [name for name in rounds[-1]["host_spans"] if name.startswith("host-")] == [
        "host-0",
        "host-1",
    ]


def test_ingest_cli_opens_operator_span(monkeypatch, tmp_path):
    spans: list[tuple[str, dict[str, Any] | None]] = []

    @contextmanager
    def record_span(name: str, attributes: dict[str, Any] | None = None):
        spans.append((name, attributes))
        yield

    class ProbeIngestor:
        PRODUCT_NAME = "probe_product"

    def fail_after_span(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("stop after span")

    source = tmp_path / "source"
    source.mkdir()

    monkeypatch.setattr(cli_main, "span", record_span)
    monkeypatch.setattr(observability_module, "init_observability", lambda service_name: None)
    monkeypatch.setattr(cli_main, "discover_ingestors", lambda: {"probe": ProbeIngestor})
    monkeypatch.setattr(cli_main.ProductResolver, "resolve", staticmethod(fail_after_span))

    result = CliRunner().invoke(
        cli_main.cli,
        [
            "ingest",
            "probe",
            "--input-data",
            source.as_uri(),
            "--target",
            (tmp_path / "out.zarr").as_uri(),
            "--product-name",
            "probe_product",
            "--write-mode",
            "staged",
        ],
    )

    assert result.exit_code != 0
    assert spans == [
        (
            "firecube.cli.ingest",
            {"firecube.plugin": "probe", "firecube.write_mode": "staged"},
        )
    ]
