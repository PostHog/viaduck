"""Pre-connect validation of tenant-controlled destination catalogs.

A destination's DuckLake metadata database is writable by the tenant, and
DuckLake executes SQL out of it: a view's definition runs when the view is
read, and an inlined-data table name is pasted unescaped into metadata queries.
Both are checked here over plain Postgres, before DuckDB ever attaches.

This is a check of one moment: the tenant can change the catalog right after
it. source._lock_down is what contains SQL planted later.
"""

from __future__ import annotations

import re
from contextlib import closing

import psycopg

from viaduck.config import _to_libpq_conninfo

# Every spelling DuckDB routes to its postgres extension. Anything else is a
# local file, used in dev and tests.
_POSTGRES_PREFIX = re.compile(r"postgres(?:_scanner)?:", re.IGNORECASE)

# [0-9], not \d, which also matches non-ASCII digits. Use with fullmatch: `$`
# would allow a trailing newline.
_INLINED_TABLE_NAME = re.compile(r"ducklake_inlined_data_[0-9]+_[0-9]+")

# Existence means DuckLake has initialized this database. It has to be this
# table: DuckLake finds the others case-insensitively, so a missing
# `ducklake_view` may just have been renamed to "DUCKLAKE_VIEW" and still be
# read. That is also why the queries below fail, rather than skip, when their
# table is missing.
_INITIALIZED_MARKER = "public.ducklake_snapshot"

# Matches names like DuckDB does, folding ASCII case only. The explicit
# collation keeps a tenant-chosen column collation from changing what lower()
# and = do. A view counts as dropped only once its end_snapshot has been
# reached; one that starts in the future counts as present, because it would go
# live on a connection that is already open.
_VIEW_SQL = """
SELECT 1
FROM public.ducklake_view v
JOIN public.ducklake_schema s ON s.schema_id = v.schema_id
WHERE lower(s.schema_name::text COLLATE "C") = lower(%s::text COLLATE "C")
  AND lower(v.view_name::text COLLATE "C") = lower(%s::text COLLATE "C")
  AND (v.end_snapshot <= (SELECT max(snapshot_id) FROM public.ducklake_snapshot)) IS NOT TRUE
LIMIT 1
"""

_INLINED_TABLES_SQL = "SELECT table_name FROM public.ducklake_inlined_data_tables"


class UntrustedCatalogError(Exception):
    """The destination catalog holds something DuckLake would execute that
    viaduck did not put there. Permanent: retrying cannot fix it."""


def validate_destination_catalog(uri: str, table: str) -> None:
    """Raise UntrustedCatalogError if attaching `uri` to write `table` would run
    planted SQL. `uri` is what goes into ATTACH 'ducklake:<uri>'.

    A failure to check raises the psycopg error, which is retryable and may
    contain credentials: callers must scrub it.
    """
    prefix = _POSTGRES_PREFIX.match(uri)
    if prefix is None:
        return
    # The URI is written for a SQL literal, with its quotes doubled. Undo that,
    # as DuckDB's parser does, so libpq gets the same string from both.
    conninfo = _to_libpq_conninfo("postgres:" + uri[prefix.end() :].replace("''", "'"))
    # Same split as pyducklake's Catalog._resolve_identifier.
    namespace, name = table.split(".", 1) if "." in table else ("main", table)

    # Not autocommit, and no `options`: PgBouncer rejects that startup
    # parameter, and in transaction pooling SET LOCAL is the only SET that
    # reliably applies to the statements after it.
    with psycopg.connect(conninfo, connect_timeout=10, prepare_threshold=None) as conn:
        # First, so a tenant's search_path cannot swap in its own lower() or =.
        conn.execute("SET LOCAL search_path = pg_catalog")
        conn.execute("SET LOCAL statement_timeout = 30000")

        if conn.execute("SELECT to_regclass(%s)", (_INITIALIZED_MARKER,)).fetchone()[0] is None:
            return  # new database: DuckLake creates its tables on attach

        if conn.execute(_VIEW_SQL, (namespace, name)).fetchone() is not None:
            raise UntrustedCatalogError(
                f"destination table {table!r} is a view in its DuckLake catalog; refusing to attach"
            )

        # Streamed, so the size of a tenant's table is not our memory use.
        with closing(conn.cursor().stream(_INLINED_TABLES_SQL)) as rows:
            for (inlined,) in rows:
                if not isinstance(inlined, str) or not _INLINED_TABLE_NAME.fullmatch(inlined):
                    raise UntrustedCatalogError(
                        f"unexpected table_name {inlined!r:.200} in ducklake_inlined_data_tables; refusing to attach"
                    )
