"""Locked DuckDB connection: settings, refusals, allowed reads and writes (no module opens a real connection)."""

from __future__ import annotations

from contextlib import closing

import duckdb
import fsspec
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from firecube.core.duckdb import LOCKED_SETTINGS, open_locked_connection, quote_identifier
from firecube.core.errors import ConfigurationError

pytestmark = pytest.mark.integration  # the tests write files, so not `unit`

# fmt: off
EXPECTED = {
    "allow_unsigned_extensions": False, "allow_unredacted_secrets": False, "access_mode": "read_write",
    "disable_database_invalidation": False, "temp_file_encryption": False, "fsync_mode": "STANDARD",
    "external_file_cache_spill": False, "file_search_path": "", "autoinstall_known_extensions": False,
    "autoload_known_extensions": False, "allow_community_extensions": False, "logging_sink": "memory",
    "allow_extension_repositories": "forbidden", "allow_extensions_metadata_mismatch": False,
    "allow_parser_override_extension": "DEFAULT", "dialect_compatibility_mode": "NONE",
    "custom_extension_repository": "", "autoinstall_extension_repository": "", "log_query_path": "",
    "allow_persistent_secrets": False, "default_secret_storage": "memory", "redact_http_logs": True,
    "enable_logging": False, "logging_level": "ERROR", "logging_mode": "LEVEL_ONLY", "profiling_output": "",
    "enabled_log_types": "", "disabled_log_types": "", "http_proxy": "", "http_proxy_username": "",
    "http_proxy_password": "", "password": "", "user": "", "username": "", "python_enable_replacements": False,
    "python_scan_all_frames": False, "allowed_configs": [], "enable_external_access": False, "lock_configuration": True,
}
PERM, INV = duckdb.PermissionException, duckdb.InvalidInputException
FS, CFG = "disabled by configuration", "locked"
REFUSED = [
    ("SELECT (SELECT content FROM read_text('{o}/secret.txt'))", PERM, FS),
    ("COPY (SELECT 1 AS a) TO '{o}/out.csv'", PERM, FS), ("ATTACH '{o}/other.db' AS o", PERM, FS),
    ("SELECT * FROM read_parquet('http://127.0.0.1:9/a.parquet')", PERM, FS),
    ("INSTALL httpfs", PERM, FS), ("LOAD httpfs", PERM, "Loading external extensions is disabled"),
    ("SET custom_extension_repository = 'http://127.0.0.1:9'", INV, CFG),
    ("CREATE PERSISTENT SECRET s (TYPE http)", INV, "Cannot create persistent secrets"),
    ("SELECT * FROM duckdb_secrets(redact := false)", INV, "unredacted secrets is disabled"),
    ("CURSOR: SET threads = 1", INV, CFG), ("SET max_expression_depth = 5000", INV, CFG),
]
DERIVED = {  # relative to the scratch directory; enable_profiling is reset, so it reads its default
    "extension_repository_directory": "repository", "home_directory": "home", "secret_directory": "secrets",
    "temp_directory": "tmp", "extension_directories": "extensions", "enable_profiling": None,
}
CALLER = {
    "allowed_directories": "{a}/ok/", "allowed_paths": "{a}/single/c.parquet",
    "memory_limit": "381.4 MiB", "threads": 2, "max_temp_directory_size": "953.6 MiB",
}
# fmt: on


def read(con, name):
    return con.execute("SELECT current_setting(?)", [name]).fetchone()[0]


def locked(area, **kw):
    return closing(open_locked_connection(scratch=area / "scratch", **kw))


def count(con, path):
    return con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]


def assert_set_refused(con, name, want):
    for value in (want, 1):
        with pytest.raises(INV, match=CFG):
            con.execute(f"SET {name} = {value!r}")


@pytest.fixture
def area(tmp_path):
    for d in ("scratch", "ok", "out", "single"):
        (tmp_path / d).mkdir()
    (tmp_path / "out" / "secret.txt").write_text("x")
    for name in ("ok/a", "single/c", "single/d"):
        pq.write_table(pa.table({"a": [1, 2]}), tmp_path / f"{name}.parquet")
    return tmp_path


@pytest.fixture
def con(area):
    kw = {"allowed_directories": [f"{area}/ok"], "allowed_paths": [f"{area}/single/c.parquet"]}
    with locked(area, memory_limit="400MB", threads=2, max_temp_directory_size="1GB", **kw) as c:
        yield c


@pytest.mark.parametrize(("name", "want"), EXPECTED.items(), ids=EXPECTED)
def test_lock_down_setting_is_set_and_not_resettable(con, name, want):
    assert LOCKED_SETTINGS[name] == want
    assert read(con, name) == want
    assert_set_refused(con, name, want)


@pytest.mark.parametrize("name", CALLER)
def test_caller_setting_is_held_and_not_resettable(con, area, name):
    want, got = CALLER[name], read(con, name)
    if name.startswith("allowed"):
        want = [want.format(a=area)]
    assert want[0] in got if isinstance(want, list) else got == want
    assert_set_refused(con, name, want)


@pytest.mark.parametrize("name", DERIVED)
def test_scratch_derived_setting_is_set_and_not_resettable(con, area, name):
    rel = DERIVED[name]
    want = None if rel is None else f"{area}/scratch/{rel}"
    assert read(con, name) == ([want] if name == "extension_directories" else want)
    assert_set_refused(con, name, want or "json")


@pytest.mark.parametrize(("sql", "exc", "msg"), REFUSED, ids=[r[0][:30] for r in REFUSED])
def test_locked_connection_refuses_and_touches_nothing(con, area, sql, exc, msg):
    before = sorted(area.rglob("*"))
    with pytest.raises(exc, match=msg):
        if sql.startswith("CURSOR: "):
            con.cursor().execute(sql[8:])
        else:
            con.execute(sql.format(o=area / "out"))
    assert sorted(area.rglob("*")) == before


def test_allowed_directory_and_single_path_reads_and_copy(con, area):
    assert count(con, area / "ok" / "a.parquet") == 2
    con.execute(f"COPY (SELECT 7 AS a) TO '{area}/ok/new.parquet' (FORMAT parquet)")
    assert pq.read_table(area / "ok" / "new.parquet").to_pydict() == {"a": [7]}
    assert count(con, area / "single" / "c.parquet") == 2
    with pytest.raises(duckdb.Error):
        count(con, area / "single" / "d.parquet")


def test_file_backed_database_survives_checkpoint_and_reopen(area):
    db = area / "scratch" / "x.db"
    with locked(area, database=db) as c:
        c.execute("CREATE TABLE t AS SELECT 1 AS a")
        c.execute("INSERT INTO t VALUES (2)")
        c.execute("CHECKPOINT")
    with locked(area, database=db) as c:
        assert c.execute("SELECT count(*) FROM t").fetchone() == (2,)


def test_registered_memory_filesystem_reads_only_allowed_paths(area):
    fs = fsspec.filesystem("memory")
    for key in ("/fa/a.parquet", "/fb/b.parquet"):
        with fs.open(key, "wb") as f:
            pq.write_table(pa.table({"a": [1, 2, 3]}), f)
    with locked(area, filesystem=fs, allowed_directories=["memory:///fa"]) as c:
        assert count(c, "memory:///fa/a.parquet") == 3
        with pytest.raises(duckdb.Error):
            count(c, "memory:///fb/b.parquet")
    fs.rm(["/fa", "/fb"], recursive=True)


def test_refused_value_raises_configuration_error_and_closes_connection(area, monkeypatch):
    opened, real = [], duckdb.connect
    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: opened.append(real(*a, **k)) or opened[-1])  # fmt: skip
    with pytest.raises(ConfigurationError):
        open_locked_connection(scratch=area / "scratch", memory_limit="not-a-size")
    assert len(opened) == 1
    with pytest.raises(duckdb.ConnectionException):
        opened[0].execute("SELECT 1")


def test_quote_identifier_refuses_trailing_newline():
    with pytest.raises(ConfigurationError):
        quote_identifier("abc\n")
