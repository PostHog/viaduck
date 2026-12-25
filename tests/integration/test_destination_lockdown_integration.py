"""Hostile and legitimate destination catalogs, end to end:
a real Postgres holding the DuckLake metadata, and MinIO for the S3 path.
"""

from __future__ import annotations

import re
import time
import urllib.request
import uuid
from unittest.mock import patch

import duckdb
import psycopg
import pyarrow as pa
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pyducklake import Catalog, Schema
from pyducklake.types import IntegerType, NestedField, StringType
from testcontainers.core.container import DockerContainer

from viaduck import metrics
from viaduck.apply import _write_with_retry
from viaduck.catalog_guard import UntrustedCatalogError, validate_destination_catalog
from viaduck.config import DestinationConfig
from viaduck.destination import DestinationPool
from viaduck.registry import DestinationRegistry

pytestmark = pytest.mark.integration

SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
    NestedField(field_id=2, name="s", field_type=StringType()),
)
ROWS = pa.table({"id": pa.array([1, 2], pa.int32()), "s": ["a", "b"]})


def setup_module():
    metrics.init("destination_lockdown_integration")


class Tenant:
    """One tenant's metadata database, writable by the tenant."""

    def __init__(self, dsn: str, data_path: str):
        self.dsn = dsn
        self.uri = f"postgres:{dsn}"
        self.data_path = data_path

    def sql(self, *statements: str) -> list[tuple]:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            for s in statements:
                cur = conn.execute(s)
            return cur.fetchall() if cur.description else []

    def lake(self, *statements: str) -> None:
        cat = Catalog("lake", self.uri, data_path=self.data_path)
        try:
            for s in statements:
                cat.connection.execute(s)
        finally:
            cat.close()

    def pool(self, table: str = "main.events", properties: dict | None = None) -> DestinationPool:
        cfg = DestinationConfig(
            id="d1",
            routing_value="1",
            name="lake",
            postgres_uri_env="",
            postgres_uri_direct=self.uri,
            data_path=self.data_path,
            table=table,
            properties=properties or {},
        )
        pool = DestinationPool(None, DestinationRegistry.from_configs([cfg]), max_open=2)
        pool.set_source_schema(SCHEMA)
        return pool


@pytest.fixture()
def make_tenant(pg_uri, tmp_path):
    def make(data_path: str | None = None) -> Tenant:
        db = f"tenant_{uuid.uuid4().hex[:10]}"
        with psycopg.connect(pg_uri, autocommit=True) as admin:
            admin.execute(f'CREATE DATABASE "{db}"')
        dsn = make_conninfo(**{**conninfo_to_dict(pg_uri), "dbname": db})
        return Tenant(dsn, data_path or str(tmp_path / db))

    return make


@pytest.fixture()
def tenant(make_tenant):
    return make_tenant()


# --- planted views ---


def test_planted_view_is_refused(tenant):
    tenant.lake("CREATE VIEW lake.main.events AS SELECT 1 AS id, 'x' AS s")
    tenant.sql("UPDATE ducklake_view SET sql = 'SELECT 1 AS id, content AS s FROM read_text(''/etc/hosts'')'")
    pool = tenant.pool()
    with pytest.raises(UntrustedCatalogError, match="'main.events' is a view"):
        _write_with_retry(pool, "d1", lambda cat, tbl: tbl.append(ROWS))
    assert pool.size == 0


@pytest.mark.parametrize(
    "tamper",
    [
        "UPDATE ducklake_view SET view_name = 'EvEnTs'",  # DuckDB resolves names case-insensitively
        "UPDATE ducklake_view SET end_snapshot = 999999",  # still readable until snapshot 999999
        "UPDATE ducklake_view SET begin_snapshot = 999999",  # goes live later, on an open connection
    ],
)
def test_disguised_view_is_refused(tenant, tamper):
    tenant.lake("CREATE VIEW lake.main.events AS SELECT 1 AS id")
    tenant.sql(tamper)
    with pytest.raises(UntrustedCatalogError):
        validate_destination_catalog(tenant.uri, "events")


def test_hostile_search_path_cannot_hide_a_view(tenant):
    tenant.lake("CREATE VIEW lake.main.events AS SELECT 1 AS id")
    db = conninfo_to_dict(tenant.dsn)["dbname"]
    tenant.sql(
        "CREATE SCHEMA evil",
        "CREATE FUNCTION evil.lower(text) RETURNS text LANGUAGE sql AS 'SELECT random()::text'",
        f'ALTER DATABASE "{db}" SET search_path = evil, pg_catalog',
    )
    with pytest.raises(UntrustedCatalogError):
        validate_destination_catalog(tenant.uri, "events")


def test_column_collation_cannot_hide_a_view(tenant):
    """Turkish lower('I') is a dotless i, but DuckDB folds ASCII only."""
    tenant.lake("CREATE VIEW lake.main.ids AS SELECT 1 AS id")
    tenant.sql(
        'ALTER TABLE ducklake_view ALTER COLUMN view_name TYPE text COLLATE "tr-x-icu"',
        "UPDATE ducklake_view SET view_name = 'IDS'",
    )
    with pytest.raises(UntrustedCatalogError):
        validate_destination_catalog(tenant.uri, "ids")


@pytest.mark.parametrize("name", ["ducklake_view", "ducklake_inlined_data_tables"])
def test_renamed_metadata_table_does_not_skip_the_check(tenant, name):
    """DuckLake still reads "DUCKLAKE_VIEW", so a missing ducklake_view must
    not pass for a catalog without views."""
    tenant.lake("CREATE VIEW lake.main.events AS SELECT 1 AS id", "DROP VIEW lake.main.events")
    tenant.sql(f'ALTER TABLE {name} RENAME TO "{name.upper()}"')
    tenant.lake("SELECT 1")  # DuckLake does not mind
    with pytest.raises(psycopg.errors.UndefinedTable):
        validate_destination_catalog(tenant.uri, "events")


def test_renamed_marker_table_is_not_attachable(tenant):
    """The check passes without ducklake_snapshot, as for a new database. That
    is only safe while DuckLake cannot use such a catalog either."""
    tenant.lake("CREATE VIEW lake.main.events AS SELECT 1 AS id")
    tenant.sql('ALTER TABLE ducklake_snapshot RENAME TO "DUCKLAKE_SNAPSHOT"')
    validate_destination_catalog(tenant.uri, "events")
    with pytest.raises(duckdb.Error, match="ducklake_snapshot"):
        tenant.lake("SELECT * FROM lake.main.events")


def test_unrelated_and_dropped_views_are_allowed(tenant):
    tenant.lake(
        "CREATE VIEW lake.main.events AS SELECT 1 AS id",
        "DROP VIEW lake.main.events",
        "CREATE VIEW lake.main.report AS SELECT 1 AS id",
        "CREATE SCHEMA lake.other",
        "CREATE VIEW lake.other.events AS SELECT 1 AS id",
    )
    validate_destination_catalog(tenant.uri, "events")


# --- poisoned inlined-data table names ---


def test_poisoned_inlined_table_name_is_refused(tenant):
    tenant.lake("CREATE TABLE lake.main.unrelated (id INTEGER)")
    validate_destination_catalog(tenant.uri, "events")  # DuckLake's own rows pass
    tenant.sql(
        "INSERT INTO ducklake_inlined_data_tables "
        "SELECT table_id, 'x\" UNION ALL SELECT * FROM read_text(''/etc/hosts'') --', 99 FROM ducklake_table"
    )
    with pytest.raises(UntrustedCatalogError, match="unexpected table_name.*read_text"):
        tenant.pool().get("d1")


# --- what still works, and what a catalog changed after the check can do ---


def test_first_connect_creates_the_table_and_writes(tenant):
    pool = tenant.pool(table="acme.events")  # empty database: DuckLake initializes it
    try:
        _write_with_retry(pool, "d1", lambda cat, tbl: tbl.append(ROWS))
        cat, _ = pool.get("d1")
        assert cat.connection.execute("SELECT count(*) FROM lake.acme.events").fetchone() == (2,)
    finally:
        pool.close_all()


def test_locked_connection_recovers_from_a_lost_postgres_session(tenant):
    """A pooler restart must stay an ordinary reconnect, not a permission error
    from the postgres extension opening a new session on a locked connection."""
    pool = tenant.pool()
    try:
        _write_with_retry(pool, "d1", lambda cat, tbl: tbl.append(ROWS))
        killed = tenant.sql(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = current_database() AND pid <> pg_backend_pid()"
        )
        assert killed
        with patch("viaduck.apply._backoff_sleep", return_value=False):
            _write_with_retry(pool, "d1", lambda cat, tbl: tbl.append(ROWS))
        cat, _ = pool.get("d1")
        assert cat.connection.execute("SELECT count(*) FROM lake.main.events").fetchone() == (4,)
    finally:
        pool.close_all()


def test_view_planted_after_the_check_cannot_reach_outside(tenant):
    pool = tenant.pool()
    try:
        cat, _ = pool.get("d1")
        tenant.lake("CREATE VIEW lake.main.late AS SELECT 1 AS content")
        tenant.sql("UPDATE ducklake_view SET sql = 'SELECT content FROM read_text(''/etc/hosts'')'")
        with pytest.raises(duckdb.PermissionException, match="Cannot access file"):
            cat.connection.execute("SELECT * FROM lake.main.late")
        for target in (tenant.dsn, f"ducklake:{tenant.uri}"):
            with pytest.raises(duckdb.PermissionException, match="Attaching Postgres databases is disabled"):
                kind = "" if target.startswith("ducklake:") else " (TYPE postgres)"
                cat.connection.execute(f"ATTACH '{target}' AS other{kind}")
    finally:
        pool.close_all()


def test_known_gap_postgres_scan_takes_any_conninfo(tenant):
    """The postgres extension only checks enable_external_access on ATTACH, so
    planted SQL can still open connections to other Postgres servers. NOT
    blocked; pinned so an upgrade that closes it is noticed."""
    pool = tenant.pool()
    try:
        cat, _ = pool.get("d1")
        rows = cat.connection.execute(
            f"SELECT * FROM postgres_scan('{tenant.dsn}', 'public', 'ducklake_metadata')"
        ).fetchall()
        assert rows
    finally:
        pool.close_all()


# --- S3: the scoped secret authenticates, and only for the data path ---


@pytest.fixture(scope="module")
def minio():
    container = (
        DockerContainer("cgr.dev/chainguard/minio:latest")
        .with_env("MINIO_ROOT_USER", "viaduck-key")
        .with_env("MINIO_ROOT_PASSWORD", "viaduck-secret")
        .with_exposed_ports(9000)
        # A top-level directory is a bucket; saves a client just to create them.
        .with_kwargs(entrypoint=["/bin/sh", "-c"])
        .with_command(["mkdir -p /tmp/d/tenant /tmp/d/other && exec minio server /tmp/d"])
    )
    with container:
        endpoint = f"{container.get_container_host_ip()}:{container.get_exposed_port(9000)}"
        deadline = time.monotonic() + 30
        while True:
            try:
                urllib.request.urlopen(f"http://{endpoint}/minio/health/ready", timeout=2)
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)
        yield {
            "s3_endpoint": endpoint,
            "s3_access_key_id": "viaduck-key",
            "s3_secret_access_key": "viaduck-secret",
            "s3_use_ssl": "false",
            "s3_url_style": "path",
        }


def test_s3_destination_writes_with_the_scoped_secret(make_tenant, minio):
    tenant = make_tenant("s3://tenant/lake")
    pool = tenant.pool(properties=minio)
    try:
        _write_with_retry(pool, "d1", lambda cat, tbl: tbl.append(ROWS))
        # MERGE reads the parquet back as well as writing it.
        update = pa.table({"id": pa.array([2, 3], pa.int32()), "s": ["B", "c"]})
        _write_with_retry(pool, "d1", lambda cat, tbl: tbl.upsert(update, join_cols=["id"]))
        cat, _ = pool.get("d1")
        conn = cat.connection
        assert conn.execute("SELECT id, s FROM lake.main.events ORDER BY id").fetchall() == [
            (1, "a"),
            (2, "B"),
            (3, "c"),
        ]
        files = conn.execute("SELECT file FROM glob('s3://tenant/lake/**')").fetchall()
        assert files and all(re.match(r"s3://tenant/lake/main/events/.*\.parquet$", f) for (f,) in files)

        # These credentials can open the other bucket; the lock is what says no.
        with pytest.raises(duckdb.PermissionException, match="Cannot access file"):
            conn.execute("COPY (SELECT 1) TO 's3://other/x.parquet'")
        assert "viaduck-secret" not in str(conn.execute("SELECT * FROM duckdb_settings()").fetchall())
    finally:
        pool.close_all()
