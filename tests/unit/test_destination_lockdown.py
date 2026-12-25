"""Destination lockdown against a real DuckDB + DuckLake.

Each assertion runs SQL a tenant could plant in their catalog. Everything here
is offline: DuckDB rejects the path before any request leaves the process.
"""

from __future__ import annotations

import duckdb
import pytest

from viaduck import source
from viaduck.source import _data_root, safe_catalog, with_connection_defaults

KEY_ID = "AKIATESTKEY"
SECRET = "test-secret-value"
TOKEN = "test-session-token"


@pytest.fixture(autouse=True)
def _no_ambient_aws(monkeypatch):
    for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_REGION"):
        monkeypatch.delenv(var, raising=False)


def _connect(tmp_path, *, data_path=None, props=None):
    return safe_catalog(
        "dst",
        str(tmp_path / "meta.duckdb"),
        data_path=data_path or str(tmp_path / "data"),
        properties=with_connection_defaults(props or {}, name="dst"),
        lockdown=True,
    )


@pytest.fixture()
def s3_conn(tmp_path):
    cat = _connect(
        tmp_path,
        data_path="s3://tenant-bucket/lake",
        props={"s3_access_key_id": KEY_ID, "S3_SECRET_ACCESS_KEY": SECRET, "s3_region": "us-east-1"},
    )
    yield cat.connection
    cat.close()


@pytest.fixture()
def local_conn(tmp_path):
    cat = _connect(tmp_path, props={"memory_limit": "200MB", "threads": "2"})
    yield cat.connection
    cat.close()


@pytest.mark.parametrize(
    "path",
    [
        "/etc/hosts",
        "s3://other-bucket/x",
        "s3://tenant-bucket/other-prefix/x",
        "s3://tenant-bucket/lake2/x",  # shares the string prefix, not the directory
        "http://169.254.169.254/latest/meta-data/",
    ],
)
def test_reads_outside_the_data_path_are_rejected(s3_conn, path):
    with pytest.raises(duckdb.PermissionException, match="Cannot access file"):
        s3_conn.execute(f"SELECT * FROM read_text('{path}')")


def test_local_traversal_and_writes_outside_are_rejected(local_conn, tmp_path):
    with pytest.raises(duckdb.PermissionException):
        local_conn.execute(f"SELECT * FROM read_text('{tmp_path}/data/../../../../../../../../etc/hosts')")
    with pytest.raises(duckdb.PermissionException):
        local_conn.execute(f"COPY (SELECT 1) TO '{tmp_path}/escape.csv'")
    assert not (tmp_path / "escape.csv").exists()


@pytest.mark.parametrize(
    "sql",
    [
        "ATTACH '{tmp}/other.duckdb' AS x",
        "ATTACH 'ducklake:{tmp}/other.duckdb' AS x (DATA_PATH '{tmp}/other')",
        "CREATE PERSISTENT SECRET x (TYPE S3, KEY_ID 'a', SECRET 'b')",
        "INSTALL spatial",
        "LOAD spatial",
    ],
)
def test_attach_persistent_secret_and_extensions_are_rejected(s3_conn, tmp_path, sql):
    with pytest.raises((duckdb.PermissionException, duckdb.IOException)):
        s3_conn.execute(sql.format(tmp=tmp_path))
    assert not (tmp_path / "other.duckdb").exists()


@pytest.mark.parametrize(
    "sql",
    [
        "SET enable_external_access = true",
        "SET allowed_directories = ['/']",
        "RESET allowed_directories",
        "SET allow_unredacted_secrets = true",
        "SET autoload_known_extensions = true",
        "SET s3_endpoint = 'attacker.example'",
        "SET lock_configuration = false",
        "SET threads = 1",
    ],
)
def test_settings_are_locked(s3_conn, sql):
    with pytest.raises(duckdb.InvalidInputException, match="configuration has been locked"):
        s3_conn.execute(sql)


def _setting_values(conn) -> str:
    return str(conn.execute("SELECT * FROM duckdb_settings()").fetchall())


def _assert_no_credentials_readable(conn):
    for name in ("s3_access_key_id", "s3_secret_access_key", "s3_session_token"):
        try:
            value = conn.execute(f"SELECT current_setting('{name}')").fetchone()[0]
        except duckdb.CatalogException:
            value = None  # never set on this connection
        assert value is None
    dump = _setting_values(conn)
    assert SECRET not in dump and TOKEN not in dump and KEY_ID not in dump

    secrets = str(conn.execute("SELECT * FROM duckdb_secrets()").fetchall())
    assert SECRET not in secrets and TOKEN not in secrets
    with pytest.raises(duckdb.InvalidInputException, match="unredacted secrets is disabled"):
        conn.execute("SELECT * FROM duckdb_secrets(redact = false)")


def test_configured_s3_credentials_are_not_readable(s3_conn):
    _assert_no_credentials_readable(s3_conn)
    name, scope, text = s3_conn.execute("SELECT name, scope, secret_string FROM duckdb_secrets()").fetchone()
    assert (name, scope) == ("viaduck_destination", ["s3://tenant-bucket/lake/"])
    assert f"key_id={KEY_ID}" in text and "region=us-east-1" in text


def test_environment_s3_credentials_move_into_the_secret(tmp_path, monkeypatch):
    """httpfs copies AWS_* into the readable settings when it loads. They must
    leave the settings, but still authenticate the destination."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", KEY_ID)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", SECRET)
    monkeypatch.setenv("AWS_SESSION_TOKEN", TOKEN)
    # Control: this is the leak, on a connection nobody locked down.
    bare = duckdb.connect()
    bare.execute("INSTALL httpfs")
    bare.execute("LOAD httpfs")
    assert SECRET in _setting_values(bare)
    bare.close()

    cat = _connect(tmp_path, data_path="s3://tenant-bucket/lake")
    try:
        _assert_no_credentials_readable(cat.connection)
        text = cat.connection.execute("SELECT secret_string FROM duckdb_secrets()").fetchone()[0]
        assert f"key_id={KEY_ID}" in text and "session_token=redacted" in text
    finally:
        cat.close()


def test_failed_secret_creation_does_not_leak_credentials(tmp_path, monkeypatch):
    monkeypatch.setitem(source._S3_SECRET_PARAMS, "s3_region", "NOT_A_PARAMETER")
    with pytest.raises(RuntimeError, match="CREATE SECRET failed") as info:
        _connect(
            tmp_path,
            data_path="s3://tenant-bucket/lake",
            props={"s3_secret_access_key": SECRET, "s3_region": "us-east-1"},
        )
    assert SECRET not in str(info.value)
    assert info.value.__suppress_context__


def test_table_io_and_spilling_still_work(local_conn, tmp_path):
    local_conn.execute("CREATE TABLE dst.main.t (id INTEGER, s VARCHAR)")
    local_conn.execute("INSERT INTO dst.main.t SELECT i, 'v' || i FROM range(50000) r(i)")
    assert local_conn.execute("SELECT count(*) FROM dst.main.t").fetchone() == (50000,)
    assert list((tmp_path / "data").rglob("*.parquet"))

    # ~280MB of temp table under a 200MB limit, so it has to spill. No ORDER BY:
    # a sort this tight sometimes runs out of memory, locked or not.
    local_conn.execute(
        "CREATE TEMP TABLE big AS SELECT i, md5(i::VARCHAR) a, md5((i + 1)::VARCHAR) b FROM range(4000000) r(i)"
    )
    spilled = local_conn.execute("SELECT path FROM duckdb_temporary_files()").fetchall()
    assert spilled and all("viaduck-spill" in p for (p,) in spilled)


def test_known_gap_in_memory_secret_and_attach(s3_conn):
    """DuckDB 1.5.5 has no switch for these two, so they are NOT blocked.
    Pinned so an upgrade that closes them is noticed. What holds is that a
    new secret does not widen which paths are reachable."""
    s3_conn.execute("ATTACH ':memory:' AS scratch")
    s3_conn.execute("CREATE SECRET other (TYPE S3, KEY_ID 'a', SECRET 'b', SCOPE 's3://other-bucket/')")
    with pytest.raises(duckdb.PermissionException, match="Cannot access file"):
        s3_conn.execute("SELECT * FROM read_text('s3://other-bucket/x')")


def test_a_lockdown_that_does_not_take_is_an_error(tmp_path):
    class _Conn:
        """Drops the SET of enable_external_access, like a mis-slotted write."""

        def __init__(self, conn):
            self._conn = conn

        def execute(self, sql):
            return self._conn.execute("SELECT 1" if sql.startswith("SET enable_external_access") else sql)

    with pytest.raises(RuntimeError, match="did not take effect.*enable_external_access"):
        source._lock_down(_Conn(duckdb.connect()), str(tmp_path), {}, context="d1")


def test_source_connections_stay_unlocked(tmp_path):
    cat = safe_catalog("src", str(tmp_path / "m.duckdb"), data_path=str(tmp_path / "d"), properties={})
    try:
        assert cat.connection.execute("SELECT current_setting('lock_configuration')").fetchone() == (False,)
    finally:
        cat.close()


@pytest.mark.parametrize(
    ("data_path", "root"),
    [("s3://b", "s3://b/"), ("s3://b/", "s3://b/"), ("s3://b/p//", "s3://b/p/"), ("/data/x", "/data/x/")],
)
def test_data_root_has_one_trailing_slash(data_path, root):
    assert _data_root(data_path) == root


@pytest.mark.parametrize("data_path", ["", "/", "s3://", "s3:///", "gs://bucket/x", "https://host/x"])
def test_data_root_refuses_unconfinable_paths(data_path):
    with pytest.raises(ValueError, match="data_path"):
        _data_root(data_path)
