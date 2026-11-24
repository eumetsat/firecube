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

"""The ``[storage]`` base URI serves ``--all-products`` scans, and only those.

``chunks list``, ``chunks delete`` and ``chunks claims list`` read the
configured base URI when given ``--all-products``; ``chunks compact status``
takes ``--target`` and uses the configuration for driver settings only.

Each test configures storage via a ``[storage]`` section in a temporary TOML,
pre-populates control-plane state under ``<target_path>/<product>/.firecube/``
with ``make_test_binding(<target_path>, product=<product>)``, and checks a
Firecube-visible effect (output content, control-plane state), never just the
exit code.

Each ``chunks`` subcommand that binds its own manager also prints and stores exactly what the
same call through ``product.manager`` does, with and without a workspace.
"""

from __future__ import annotations

import json
import re
import shutil
import tempfile
from pathlib import Path

import numpy as np
import pytest
import zarr
from click.testing import CliRunner

from firecube.cli.main import cli
from firecube.core.controlplane import ChunkManager
from firecube.core.controlplane.types import (
    EVENT_RECORD_UPSERT,
    SCHEMA_VERSION,
    SpanCoverage,
    WriteDomain,
)
from firecube.operations import open_product
from tests.helpers.storage import make_test_binding

pytestmark = pytest.mark.integration


_CONFIG_TEMPLATE = """\
[storage]
type = "local"
target_path = "{target_path}"
"""


def _write_config(tmp_path: Path) -> Path:
    """Write a TOML config that points the fallback at ``tmp_path``."""
    config_file = tmp_path / "firecube-test.toml"
    config_file.write_text(
        _CONFIG_TEMPLATE.format(target_path=tmp_path),
        encoding="utf-8",
    )
    return config_file


def _clean_storage_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Strip storage env vars that would override the config file."""
    for name in (
        "FIRECUBE_STORAGE_TYPE",
        "FIRECUBE_TARGET_PATH",
        "FIRECUBE_BUCKET",
        "FIRECUBE_CONFIG",
        "FIRECUBE_ENDPOINT_URL",
        "FIRECUBE_ACCESS_KEY",
        "FIRECUBE_SECRET_KEY",
    ):
        monkeypatch.delenv(name, raising=False)


def _populate_completed_span(tmp_path: Path, *, product: str, workspace: Path) -> str:
    """Record a complete span for ``product`` at the fallback control-plane root.

    Both the CLI fallback (``target_path = tmp_path``) and this binding
    resolve to ``tmp_path/<product>/.firecube/`` — so anything written
    here is what the CLI will see.
    """
    binding = make_test_binding(tmp_path, product=product)
    manager = ChunkManager(binding=binding, workspace=workspace)
    run_id = "fallback-run-001"
    try:
        manager.record_run_started(
            product=product,
            run_id=run_id,
            output_path=str(tmp_path / product),
            output_format="zarr",
            size=0,
            meta={"plugin": "test"},
        )
        manager.record_span(
            product=product,
            run_id=run_id,
            batch_id="batch-1",
            group="F024",
            status="active",
            coverage=SpanCoverage(
                group="F024",
                arrays=["F024/FWI"],
                time_index_ranges=[[0, 0]],
                aligned=True,
            ),
            meta={
                "group": "F024",
                "time_min": "2024-01-01T00:00:00Z",
                "time_max": "2024-01-01T00:00:00Z",
            },
        )
        manager.record_run_terminal(
            product=product,
            run_id=run_id,
            output_path=str(tmp_path / product),
            output_format="zarr",
            size=0,
            meta={"plugin": "test"},
            status="complete",
        )
    finally:
        manager.close()
    return run_id


def test_chunks_list_fallback_finds_chunks(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """``chunks list --all-products`` reads the storage-config base and reports the label."""
    product = "my_product"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _clean_storage_env(monkeypatch)
    config_file = _write_config(tmp_path)
    _populate_completed_span(tmp_path, product=product, workspace=workspace)

    result = CliRunner().invoke(
        cli,
        [
            "--config-file",
            str(config_file),
            "chunks",
            "--workspace",
            str(workspace),
            "list",
            "--all-products",
            "--format",
            "json",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert isinstance(payload, list) and payload, (
        f"fallback must surface the pre-populated chunk, got: {payload!r}"
    )
    assert all(entry["product"] == product for entry in payload), payload


def test_chunks_delete_dry_run_fallback(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """``chunks delete --all-products --dry-run`` plans from the storage-config base."""
    product = "my_product"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _clean_storage_env(monkeypatch)
    config_file = _write_config(tmp_path)
    _populate_completed_span(tmp_path, product=product, workspace=workspace)

    runs_dir = tmp_path / product / ".firecube" / "runs"
    assert runs_dir.is_dir() and any(runs_dir.iterdir()), (
        "pre-condition: populator must create at least one run directory"
    )

    result = CliRunner().invoke(
        cli,
        [
            "--config-file",
            str(config_file),
            "chunks",
            "--workspace",
            str(workspace),
            "delete",
            "--all-products",
            "--dry-run",
            "--yes-i-really-mean-it",
        ],
    )

    assert result.exit_code == 0, result.output
    assert "DRY RUN - Would delete:" in result.output, result.output
    # dry-run must NOT mutate the pre-populated control plane
    assert runs_dir.is_dir() and any(runs_dir.iterdir()), (
        "dry-run must not delete pre-existing runs"
    )


def test_chunks_compact_status_fallback(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """``chunks compact status --target`` reports no snapshot on a product that has none."""
    product = "my_product"
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _clean_storage_env(monkeypatch)
    config_file = _write_config(tmp_path)
    _populate_completed_span(tmp_path, product=product, workspace=workspace)

    result = CliRunner().invoke(
        cli,
        [
            "--config-file",
            str(config_file),
            "chunks",
            "--workspace",
            str(workspace),
            "compact",
            "status",
            "--target",
            (tmp_path / product).as_uri(),
            "--format",
            "json",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload == {"exists": False}, (
        f"fallback against an empty product must report no snapshot, got: {payload!r}"
    )


_CLAIM_DOMAIN = re.compile(r"my_product:maintenance:\w+")
_YES = "--yes-i-really-mean-it"


def _delete_view(manager: ChunkManager, label: str, *, dry_run: bool) -> int:
    """Delete through the manager as the command does, and return the chunk count."""
    plan = manager.create_deletion_plan(product=label)
    outcome = manager.execute_deletion(plan, storage_config=None, dry_run=dry_run)
    return outcome["would_delete_chunks" if dry_run else "deleted_chunks"]


def _delete_span_view(manager: ChunkManager, label: str) -> tuple[int, int]:
    """Delete span payload through the manager as the command does; return keys and spans."""
    spans = manager.list_spans(product=label, chunk_type="span")
    result = manager.delete_spans(spans, yes_i_really_mean_it=True)
    return result["deleted_keys"], result["deleted_spans"]


def _span_delete_counts(out: str) -> tuple[int, int]:
    found = re.search(r"Deleted ([\d,]+) chunk keys from storage across ([\d,]+) spans", out)
    assert found, out
    return int(found.group(1).replace(",", "")), int(found.group(2).replace(",", ""))


def _pointer(status: dict) -> dict:
    """Keep the fields that identify the checkpoint a status names; the age moves with the clock."""
    keep = ("exists", "checkpoint", "head", "tail", "blocks", "active_spans")
    return {key: status.get(key) for key in keep}


def _tail_int(pattern: str):
    def view(out: str) -> int:
        found = re.search(pattern, out.replace(",", ""))
        assert found, out
        return int(found.group(1))

    return view


# One row per `chunks` subcommand that binds its own manager. Each row holds the command
# arguments after `chunks`, a view of the CLI stdout, and the same view computed through
# `product.manager`; `{t}` is the product URI. `scoped` rows also run with --all-products.
_CASES = {
    "list": (
        ["list", "--target", "{t}", "--format", "json"],
        lambda out: sorted((r["product"], r["key"], r["size"]) for r in json.loads(out)),
        lambda m, p: sorted(
            (s.product, s.key, s.size) for s in m.list_spans(product=p, refuse_unparseable=True)
        ),
    ),
    "list_all_products": (
        ["list", "--all-products", "--format", "json"],
        lambda out: sorted((r["product"], r["key"], r["size"]) for r in json.loads(out)),
        lambda m, p: sorted(
            (s.product, s.key, s.size) for s in m.list_spans(product=p, refuse_unparseable=True)
        ),
    ),
    "runs_list": (
        ["runs", "list", "--target", "{t}", "--format", "json"],
        lambda out: sorted((r["run_id"], r["status"], r["stale"]) for r in json.loads(out)),
        lambda m, p: sorted((r.run_id, r.status, r.stale) for r in m.list_runs(product=p)),
    ),
    "runs_abandon": (
        ["runs", "abandon", "--target", "{t}", "--run-id", "stuck", "--reason", "r", _YES],
        lambda out: sorted(_CLAIM_DOMAIN.findall(out)),
        lambda m, p: sorted(
            m.abandon_run(product=p, run_id="stuck", reason="r")["released_claims"]
        ),
    ),
    "runs_abandon_all_stale": (
        ["runs", "abandon", "--target", "{t}", "--all-stale", "--reason", "r", _YES],
        lambda out: sorted(_CLAIM_DOMAIN.findall(out)),
        lambda m, p: sorted(
            m.abandon_stale_runs(product=p, reason="r", dry_run=False).released_claims
        ),
    ),
    "claims_list": (
        ["claims", "list", "--target", "{t}", "--format", "json"],
        lambda out: sorted((r["domain"], r["owner_id"], r["stale"]) for r in json.loads(out)),
        lambda m, p: sorted((c.domain, c.owner_id, c.stale) for c in m.held_claims(product=p)),
    ),
    "claims_list_all_products": (
        ["claims", "list", "--all-products", "--format", "json"],
        lambda out: sorted((r["domain"], r["owner_id"], r["stale"]) for r in json.loads(out)),
        lambda m, p: sorted((c.domain, c.owner_id, c.stale) for c in m.held_claims(product=p)),
    ),
    "claims_clear": (
        ["claims", "clear", "--target", "{t}", "--domain", "my_product:maintenance:y", _YES],
        lambda out: out.strip(),
        lambda m, p: (
            "Cleared claim for my_product:maintenance:y"
            if m.clear_claim(product=p, domain_id="my_product:maintenance:y")
            else "missing"
        ),
    ),
    "claims_clear_all_stale": (
        ["claims", "clear", "--target", "{t}", "--all-stale", _YES],
        lambda out: sorted(_CLAIM_DOMAIN.findall(out.split("Cleared stale claims:")[1])),
        lambda m, p: sorted(m.clear_stale_claims(product=p, dry_run=False).cleared),
    ),
    "compact_status": (
        ["compact", "status", "--target", "{t}", "--format", "json"],
        lambda out: _pointer(json.loads(out)),
        lambda m, p: _pointer(m.compact_status(p)),
    ),
    "compact_rebuild": (
        ["compact", "rebuild", "--target", "{t}", "--format", "json"],
        lambda out: {k: v for k, v in json.loads(out).items() if k in ("checkpoint", "head")},
        lambda m, p: {
            k: v for k, v in m.write_checkpoint(p).items() if k in ("checkpoint", "head")
        },
    ),
    "delete": (
        ["delete", "--target", "{t}", "--yes-i-really-mean-it"],
        _tail_int(r"Deleted (\d+) chunks"),
        lambda m, p: _delete_view(m, p, dry_run=False),
    ),
    "delete_all_products": (
        ["delete", "--all-products", "--yes-i-really-mean-it"],
        _tail_int(r"Deleted (\d+) chunks"),
        lambda m, p: _delete_view(m, p, dry_run=False),
    ),
    "delete_dry_run": (
        ["delete", "--target", "{t}", "--dry-run"],
        _tail_int(r"Chunks: (\d+)"),
        lambda m, p: _delete_view(m, p, dry_run=True),
    ),
    "delete_span": (
        ["delete-span", "--target", "{t}", _YES],
        _span_delete_counts,
        _delete_span_view,
    ),
}


# These commands refuse a store that holds a claim, so they run on a store without one.
_NEEDS_NO_CLAIMS = frozenset(
    {
        "compact_rebuild",
        "compact_status",
        "delete",
        "delete_all_products",
        "delete_dry_run",
        "delete_span",
    }
)
# The legacy storage object that a chunk-type record names, and the cases that must remove it.
_OBJECT_KEY = "G/object.bin"
_REMOVES_OBJECT = frozenset({"delete", "delete_all_products"})


def _stored_state(manager: ChunkManager, label: str, root: Path) -> dict[str, object]:
    """Return what a command leaves stored: runs, claims, spans and the control-plane files."""

    def stable(name: str) -> str:
        """Blank the random run ids and the generation stamps that two routes never share."""
        return re.sub(r"[0-9a-f]{32}|\d{16,}", "<id>", name)

    return {
        "payload": [
            float(v)
            for v in np.asarray(zarr.open_array(str(root / label / "F024" / "FWI"), mode="r")[:])
        ],
        "runs": sorted((stable(r.run_id), r.status) for r in manager.list_runs(product=label)),
        "claims": sorted(c.domain for c in manager.held_claims(product=label)),
        "spans": sorted(s.key for s in manager.list_spans(product=label, include_replaced=True)),
        "files": sorted(
            stable(p.relative_to(root).as_posix()) for p in (root / label).rglob("*") if p.is_file()
        ),
    }


@pytest.mark.parametrize("tmp_blocked", [False, True], ids=["tmp_ok", "p23fix_c7_tmp_blocked"])
@pytest.mark.parametrize("workspace_at", ["none", "command", "group"])
@pytest.mark.parametrize("case", sorted(_CASES))
def test_chunks_subcommand_gives_what_product_manager_gives(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    case: str,
    workspace_at: str,
    tmp_blocked: bool,
) -> None:
    """A chunks subcommand prints and stores what the same call through ``product.manager`` does.

    Two copies of one store, one per route, with a complete run, a stale started run and two
    stale claims. The command runs with no workspace, with its own ``--workspace`` and with the
    group's; the other route reads through ``open_product(...).manager``. The printed view and
    the stored state must be equal. With ``tmp_blocked`` the temporary directory cannot be
    created, so a command that makes one for a workspace it never uses fails here, and the
    temporary directory must be empty afterwards.
    """
    product = "my_product"
    _clean_storage_env(monkeypatch)
    source = tmp_path / "source"
    source.mkdir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _populate_completed_span(source, product=product, workspace=workspace)
    # The payload the recorded span describes: four non-fill chunks, so that a span deletion
    # removes real objects and leaves the others.
    group = zarr.open_group(str(source / product), mode="a").require_group("F024")
    array = group.create_array(
        "FWI", shape=(4,), chunks=(1,), dtype="f4", fill_value=0.0, dimension_names=("timestamp",)
    )
    array[:] = [1.0, 2.0, 3.0, 4.0]
    # A legacy chunk-type record backed by a real object: only such a record reaches the
    # payload deletion of `chunks delete`; span records are record-only.
    (source / product / _OBJECT_KEY).parent.mkdir()
    (source / product / _OBJECT_KEY).write_bytes(b"payload")
    holder = ChunkManager(binding=make_test_binding(source, product=product), workspace=workspace)
    try:
        run = {
            "product": product,
            "run_id": "legacy-run",
            "output_path": str(source / product),
            "output_format": "zarr",
            "meta": {"plugin": "test"},
        }
        holder.record_run_started(**run, size=0)
        holder.repo._writer(product, "legacy-run", resume_existing=True).append(
            EVENT_RECORD_UPSERT,
            {
                "type": "chunk",
                "key": _OBJECT_KEY,
                "size": 7,
                "timestamp": 1.0,
                "schema_version": SCHEMA_VERSION,
            },
            meta={},
            flush=True,
        )
        holder.record_run_terminal(**run, size=7, status="complete")
        if case == "compact_status":
            holder.write_checkpoint(product)
    finally:
        holder.close()
    if case not in _NEEDS_NO_CLAIMS:
        holder = ChunkManager(
            binding=make_test_binding(source, product=product), workspace=workspace
        )
        try:
            holder.record_run_started(
                product=product,
                run_id="stuck",
                output_path=str(source / product),
                output_format="zarr",
                size=0,
                meta={"plugin": "test"},
            )
            for name, owner in (("x", "stuck"), ("y", "ghost")):
                holder.acquire_claim(
                    product=product,
                    domain=WriteDomain(product, "maintenance", name),
                    owner_id=owner,
                )
            control = source / product / ".firecube"
            # A run is stale by the heartbeat of its attempt marker, not by run.json.
            aged = (*control.glob("attempts/stuck~*.json"), *control.glob("claims/*.json"))
            for record in (control / "runs" / "stuck" / "run.json", *aged):
                document = json.loads(record.read_text(encoding="utf-8"))
                for field in ("updated_at", "last_heartbeat_at", "hb"):
                    if field in document:
                        document[field] = 1.0
                record.write_text(json.dumps(document), encoding="utf-8")
            for route in ("cli", "mgr"):
                shutil.copytree(source, tmp_path / route)
        finally:
            holder.close()
    else:
        for route in ("cli", "mgr"):
            shutil.copytree(source, tmp_path / route)

    args, cli_view, manager_view = _CASES[case]
    cli_root = tmp_path / "cli"
    mgr_root = tmp_path / "mgr"
    target = (cli_root / product).as_uri()
    args = [a.replace("{t}", target) for a in args]
    ws = ["--workspace", str(workspace)]
    full = ["--config-file", str(_write_config(cli_root)), "chunks"]
    if workspace_at == "group":
        full += ws + args
    elif workspace_at == "command":
        full += args + ws
    else:
        full += args
    scratch = tmp_path / "scratch_tmp"
    scratch.mkdir()
    if tmp_blocked:

        def refuse(*_args: object, **_kwargs: object) -> str:
            raise OSError("no temporary directory may be created")

        monkeypatch.setenv("TMPDIR", str(scratch))
        monkeypatch.setattr(tempfile, "tempdir", str(scratch))
        monkeypatch.setattr(tempfile, "mkdtemp", refuse)
    result = CliRunner().invoke(cli, full)
    assert result.exit_code == 0, result.output

    with open_product((mgr_root / product).as_uri(), format="zarr") as opened:
        expected = manager_view(opened.manager, product)
        expected_state = _stored_state(opened.manager, product, mgr_root)
    with open_product((cli_root / product).as_uri(), format="zarr") as opened:
        stored_state = _stored_state(opened.manager, product, cli_root)

    out = result.stdout.replace(str(cli_root), str(mgr_root)).replace(
        cli_root.as_uri(), mgr_root.as_uri()
    )
    assert expected, "the fixture must give the command something to report"
    if case == "compact_status":
        assert expected["exists"] is True and expected["checkpoint"] > 0, expected
    if case == "compact_rebuild":
        assert expected["checkpoint"] > 0, expected
    assert cli_view(out) == expected, out
    assert stored_state == expected_state
    assert list(scratch.iterdir()) == []
    if case in _REMOVES_OBJECT:
        assert not (cli_root / product / _OBJECT_KEY).exists()
        assert not (mgr_root / product / _OBJECT_KEY).exists()
    elif case == "delete_span":
        assert stored_state["payload"] == [0.0, 2.0, 3.0, 4.0], stored_state["payload"]


def test_chunks_claims_list_fallback(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """``chunks claims list --all-products`` over an empty base reports no claims."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _clean_storage_env(monkeypatch)
    config_file = _write_config(tmp_path)

    result = CliRunner().invoke(
        cli,
        [
            "--config-file",
            str(config_file),
            "chunks",
            "--workspace",
            str(workspace),
            "claims",
            "list",
            "--all-products",
            "--format",
            "json",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload == [], (
        f"fallback against an empty product must report no claims, got: {payload!r}"
    )
