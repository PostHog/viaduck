"""Pre-connect catalog validation: what is asked, refused and let through.
The SQL itself runs against a real Postgres in
tests/integration/test_destination_lockdown_integration.py.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import psycopg
import pytest

from viaduck import metrics
from viaduck.apply import _write_with_retry
from viaduck.catalog_guard import UntrustedCatalogError, validate_destination_catalog
from viaduck.config import DeferredUriSource
from viaduck.destination import DestinationConnectError, DestinationPool
from viaduck.discovery import build_attach_uri

URI = "postgres:host=pg dbname=tenant"


def setup_module():
    metrics.init("test")


class FakePg:
    def __init__(self, *, view=False, inlined=(), initialized=True):
        self.view, self.inlined, self.initialized = view, inlined, initialized
        self.calls: list[tuple] = []
        self.conninfo = None

    def __call__(self, conninfo, **kwargs):
        self.conninfo, self.kwargs = conninfo, kwargs
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.calls.append((sql, params))
        cur = MagicMock()
        if "to_regclass" in sql:
            cur.fetchone.return_value = (params[0] if self.initialized else None,)
        elif "ducklake_view" in sql:
            cur.fetchone.return_value = (1,) if self.view else None
        return cur

    def cursor(self):
        return self

    def stream(self, sql):
        assert "FROM public.ducklake_inlined_data_tables" in sql
        yield from ((n,) for n in self.inlined)


def _validate(pg, uri=URI, table="events"):
    with patch("viaduck.catalog_guard.psycopg.connect", pg):
        validate_destination_catalog(uri, table)


def test_view_as_destination_table_is_refused():
    with pytest.raises(UntrustedCatalogError, match="'posthog.events' is a view"):
        _validate(FakePg(view=True), table="posthog.events")


@pytest.mark.parametrize(
    ("table", "expected"),
    [("events", ("main", "events")), ("posthog.events", ("posthog", "events"))],
)
def test_view_lookup_uses_the_name_pyducklake_resolves(table, expected):
    pg = FakePg()
    _validate(pg, table=table)
    assert next(p for sql, p in pg.calls if "FROM public.ducklake_view" in sql) == expected


@pytest.mark.parametrize(
    "name",
    [
        "x\" UNION ALL SELECT * FROM read_text('/etc/hosts') --",
        "ducklake_inlined_data_1_1; DROP TABLE x",
        "ducklake_inlined_data_1_1\n",
        "ducklake_inlined_data_1",
        "ducklake_inlined_data_١_1",  # a digit to \d, not to [0-9]
        "DUCKLAKE_INLINED_DATA_1_1",
        "",
        None,
    ],
)
def test_unexpected_inlined_table_name_is_refused(name):
    with pytest.raises(UntrustedCatalogError, match="unexpected table_name"):
        _validate(FakePg(inlined=("ducklake_inlined_data_1_1", name)))


def test_clean_and_uninitialized_catalogs_pass():
    _validate(FakePg(inlined=("ducklake_inlined_data_1_1", "ducklake_inlined_data_27_304")))
    _validate(FakePg(view=True, inlined=("bad",), initialized=False))


def test_file_backed_catalog_is_not_checked(tmp_path):
    connect = MagicMock()
    with patch("viaduck.catalog_guard.psycopg.connect", connect):
        validate_destination_catalog(str(tmp_path / "meta.duckdb"), "events")
    connect.assert_not_called()


@pytest.mark.parametrize("prefix", ["postgres:", "Postgres:", "postgres_scanner:"])
def test_every_postgres_spelling_is_checked(prefix):
    """DuckDB attaches all of these as Postgres."""
    pg = FakePg(view=True)
    with pytest.raises(UntrustedCatalogError):
        _validate(pg, uri=f"{prefix}host=pg dbname=tenant")
    assert pg.conninfo == "host=pg dbname=tenant"


def test_attach_uri_quoting_is_undone_for_libpq():
    """build_attach_uri SQL-doubles its quotes for the ATTACH literal; libpq
    must see the password DuckDB would."""
    src = DeferredUriSource(
        pg_endpoint="pg",
        pg_port=5432,
        pg_database="t",
        pg_username="u",
        secret_namespace="n",
        secret_name="s",
        secret_key="k",
        sslmode="require",
    )
    pg = FakePg()
    _validate(pg, uri=build_attach_uri(src, "p'w x\\y", src.sslmode))
    parsed = psycopg.conninfo.conninfo_to_dict(pg.conninfo)
    assert parsed["password"] == "p'w x\\y"
    assert (parsed["host"], parsed["dbname"], parsed["sslmode"]) == ("pg", "t", "require")
    # PgBouncer rejects the `options` startup parameter.
    assert "options" not in pg.kwargs


def _pool():
    cfg = MagicMock(table="events", uri_source=None, postgres_uri=URI)
    pool = DestinationPool(MagicMock(), MagicMock(), max_open=3)
    pool._registry.config_for.return_value = cfg
    pool.set_source_schema(MagicMock())
    return pool


def test_refusal_stops_the_connect_and_is_not_retried():
    pool = _pool()
    pg = MagicMock(side_effect=FakePg(view=True))
    with (
        patch("viaduck.catalog_guard.psycopg.connect", pg),
        patch("viaduck.destination.safe_catalog") as attach,
        pytest.raises(UntrustedCatalogError),
    ):
        _write_with_retry(pool, "d1", MagicMock())
    attach.assert_not_called()
    assert pg.call_count == 1


def test_failure_to_check_stops_the_connect_but_is_retryable():
    pool = _pool()
    with (
        patch(
            "viaduck.catalog_guard.psycopg.connect", side_effect=psycopg.OperationalError("password=hunter2 timeout")
        ),
        patch("viaduck.destination.safe_catalog") as attach,
        pytest.raises(DestinationConnectError) as info,
    ):
        pool._create("d1")
    attach.assert_not_called()
    assert "hunter2" not in str(info.value)
