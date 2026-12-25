"""Source DuckLake connection and CDC reading."""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
import time
from typing import TYPE_CHECKING

import pyarrow as pa

from viaduck import metrics

# full_cdc read workaround (wedge-table-changes.md): the
# ducklake_table_changes macro — a UNION ALL of two LEFT JOINs over the
# insertions/deletions scans — deterministically stalls the DuckDB executor
# against a large fast-advancing catalog (no runnable tasks, query never
# completes; reproduces with threads=1). Each branch runs fine alone, so the
# split path runs them as two separate statements and concats in Arrow.
_CDC_SPLIT_READ = os.environ.get("VIADUCK_CDC_SPLIT_READ", "").lower() in ("1", "true", "yes")

if TYPE_CHECKING:
    from datetime import datetime

    from pyducklake import Catalog, Table
    from pyducklake.cdc import ChangeSet

    from viaduck.config import SourceConfig

log = logging.getLogger(__name__)

META_COLUMNS = ("change_type", "snapshot_id", "rowid")

# pg_connection_limit: DuckDB's postgres extension sized
# `pg_pool_max_connections` to the thread count (e.g. 12) in older builds. A
# parallel CDC scan on the source catalog can claim every slot, leaving a
# concurrent state-table write to wait the full 30s pool timeout and fail
# (observed: production container exits with the loop's fatal-error path).
# Pin an explicit floor regardless of upstream defaults drifting.
# `pg_connection_limit` is the legacy alias for `pg_pool_max_connections`;
# the new name is registered but not SET-able in duckdb 1.5.2's postgres
# extension.
#
# arrow_large_buffer_size: DuckDB's Arrow export defaults to 32-bit string
# offsets, capping any one exported buffer at 2 GiB of string data — large
# seed scans blow past it (observed: backfill of a 12.5M-file source died
# mid-read with "maximum total string size ... exceeds this"). Large buffers
# use 64-bit offsets (pyarrow large_string), which Arrow compute and the
# postgres writer handle transparently.
# enable_progress_bar(+print=false): DuckDB only computes query progress
# when the progress bar is enabled; print-off keeps it out of the terminal.
# This is what lets `conn.query_progress()` (polled cross-thread by the
# seed-scan heartbeat) return a real percentage instead of -1.
_CONNECTION_DEFAULTS = {
    "pg_connection_limit": "64",
    "arrow_large_buffer_size": "true",
    "enable_progress_bar": "true",
    "enable_progress_bar_print": "false",
    # Disable DuckDB's external_file_cache. viaduck is a CDC streamer — the
    # source connection reads a forward-moving snapshot range every poll, and
    # each range touches a fresh set of parquet files (new source snapshots
    # produce new files). The cache is pure dead weight: it retains every
    # row-group range ever fetched but nothing ever re-reads them.
    #
    # Left at the default (unlimited), it climbed at ~5 GiB/h on the events_nrt
    # pipeline and hit the container's 48 GiB limit in ~8h — confirmed via
    # [MEMTRACE] on prod (EXTERNAL_FILE_CACHE was the entire duckdb_memory()
    # footprint at 14+ GiB and still climbing).
    #
    # Applies to both source and destination via with_connection_defaults().
    # On the destination the cache could help on upsert (DuckLake reads the
    # target row groups to resolve conflicts), but today there's only one
    # destination per viaduck deployment so the pool never evicts it — and
    # even so, unbounded is unbounded. Once we run many destinations per
    # viaduck we should split the defaults and give destinations a bounded
    # cap (e.g. `external_file_cache_size=256MB`) rather than off; for now,
    # off keeps the memory picture symmetric with the source and easy to
    # reason about.
    "enable_external_file_cache": "false",
    # DuckLake's internal transaction-retry loop is the ONLY layer that can
    # retry a commit cheaply: on conflict it re-runs CheckForConflicts, bumps
    # the snapshot id, and re-executes just the catalog SQL — the parquet
    # files already written to object storage are reused, not re-uploaded
    # (CleanupFiles only fires on final abort). Snapshot-id collisions
    # (`ducklake_snapshot_pkey` duplicate — any peer commit on the catalog
    # takes the optimistically-allocated max+1 id) are pure mechanical
    # conflicts and MUST be absorbed here; escalating them to
    # viaduck.apply._write_with_retry re-does the entire flush including the
    # parquet upload.
    #
    # The loop's sleep (ducklake_transaction.cpp:2669) is
    # `wait_ms * random(0.5,1.0) * pow(retry_backoff, i)` with the retry
    # index as an uncapped exponent — at defaults (max=10, wait=100ms,
    # backoff=1.5) that's ~8.5s of dead time per attempt, and raising the
    # count blows sleeps out to hours. backoff=1.0 sidesteps the exponent
    # entirely: constant 25-50ms jittered sleeps, worst case ~1s across all
    # 20 retries. viaduck's outer retry loop (jitter, cap, stop_event
    # awareness) remains the backstop for real failures — semantic conflicts,
    # network errors — and rarely fires.
    "ducklake_max_retry_count": "20",
    "ducklake_retry_wait_ms": "50",
    "ducklake_retry_backoff": "1.0",
    # DuckDB spills intermediates to `temp_directory`; unset, it defaults to
    # `.tmp` relative to CWD (`/`), which is read-only under the pod's
    # readOnlyRootFilesystem. A large flush that spills then fails with
    # `Failed to create directory ".tmp": Read-only file system`, stalling that
    # destination (only the biggest-flush destination hits it, so it looks
    # per-destination). Point spill at the mounted writable /tmp emptyDir.
    # NOTE: this value is the BASE directory only — with_connection_defaults()
    # always replaces it with a fresh per-connection subdirectory beneath it
    # (see the isolation comment there). A user-supplied temp_directory is
    # likewise treated as a base, never used directly.
    "temp_directory": "/tmp",
}

# Subdirectory of the spill base that holds all per-connection spill dirs.
# sweep_spill_dirs() removes the whole thing at startup, so nothing else may
# ever live under it.
_SPILL_SUBDIR = "viaduck-spill"


def with_connection_defaults(props: dict[str, str], name: str = "conn") -> dict[str, str]:
    """Merge DuckDB connection defaults under user-supplied properties (user wins),
    then isolate `temp_directory` to a fresh per-connection subdirectory.

    Isolation is unconditional: DuckDB spill filenames
    (`duckdb_temp_storage_<sizeclass>-<idx>.tmp`) carry no instance token, so
    two embedded DuckDB instances sharing one temp_directory collide on the
    same spill files — concurrent spills corrupt the native temp accounting
    (counter wraps to ~2^64, all further spills refused) and crash the
    process (2026-07-29 crash-loop incident, reproduced in isolation). A
    user-supplied temp_directory is honored as the BASE for the subdirectory.

    `name` is a debugging aid only (prefixes the directory so `du` output is
    attributable per destination); uniqueness comes from mkdtemp.

    DuckDB deletes its temp FILES on clean instance close but knows nothing
    of the directory itself, so each connection leaks one empty dir until the
    next sweep_spill_dirs() at process start. Crash leftovers (with real
    bytes — /tmp is a pod-level emptyDir that survives container restarts)
    are cleaned by the same sweep.
    """
    merged = dict(_CONNECTION_DEFAULTS)
    merged.update(props)
    root = os.path.join(merged["temp_directory"], _SPILL_SUBDIR)
    os.makedirs(root, exist_ok=True)
    # Truncate: names come from CP payloads unbounded; uniqueness is
    # mkdtemp's job, the prefix is only for attribution — a 300-char id
    # must degrade to a shorter prefix, not ENAMETOOLONG the connect.
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in name)[:64] or "conn"
    merged["temp_directory"] = tempfile.mkdtemp(prefix=f"{safe}-", dir=root)
    return merged


def sweep_spill_dirs(base: str | None = None) -> None:
    """Remove spill dirs left by previous containers (crash leftovers hold
    real bytes; clean closes leave empty dirs). Call ONCE at process start,
    strictly before the first with_connection_defaults() call.

    Sweeps the DEFAULT base only: a per-connection temp_directory override
    moves that connection's spill dirs to <override>/viaduck-spill, which
    this never touches — leftovers there persist until whoever configured
    the override cleans them up. No production config overrides it today.
    """
    root = os.path.join(base or _CONNECTION_DEFAULTS["temp_directory"], _SPILL_SUBDIR)
    if os.path.isdir(root):
        shutil.rmtree(root, ignore_errors=True)
        if os.path.isdir(root):
            log.warning("Spill-dir sweep left %s behind (permissions?); stale spill bytes may persist", root)
        else:
            log.info("Swept leftover spill dirs under %s", root)


# Extension-owned settings must NOT go through pyducklake's pre-attach
# property loop. 2026-08-15 incident: the PostHog duckdb fork engine
# (viaduck#71) + the stock-channel ducklake extension have MISMATCHED
# setting registries — `SET ducklake_max_retry_count` wrote its value into
# the core `TimeZone` slot (and `ducklake_retry_wait_ms` into `Calendar`),
# so every TIMESTAMPTZ fetch raised pytz.UnknownTimeZoneError('20') and the
# time-lag gauge went dark fleet-wide, while the retry tuning silently
# never applied. The registries alias BIDIRECTIONALLY and attach order
# doesn't help, so the only safe application is: SET, observe the full
# settings diff, and revert + skip loudly when the effect isn't exactly
# the intended key.
_EXTENSION_SETTING_PREFIX = "ducklake_"


def split_extension_settings(props: dict[str, str]) -> tuple[dict[str, str], dict[str, str]]:
    """(engine-safe properties, extension settings needing verified apply)."""
    safe = {k: v for k, v in props.items() if not k.startswith(_EXTENSION_SETTING_PREFIX)}
    ext = {k: v for k, v in props.items() if k.startswith(_EXTENSION_SETTING_PREFIX)}
    return safe, ext


def apply_extension_settings_verified(conn, settings: dict[str, str], *, context: str) -> None:
    """SET each extension setting, verifying the observed effect is exactly
    {key: value}. Any collateral change to OTHER settings (the registry-
    mismatch signature) is reverted and the key skipped with a WARN — a
    degraded-but-correct connection beats silently corrupted core settings.
    """

    def snapshot() -> dict[str, str]:
        return dict(conn.execute("SELECT name, value FROM duckdb_settings()").fetchall())

    for key, value in settings.items():
        before = snapshot()
        try:
            conn.execute(f"SET {key} = '{value.replace(chr(39), chr(39) * 2)}'")
        except Exception:
            log.warning("%s: SET %s failed; extension default stays in effect", context, key, exc_info=True)
            continue
        after = snapshot()
        collateral = sorted(k for k in after if before.get(k) != after[k] and k != key)
        if collateral:
            for k in collateral:
                try:
                    conn.execute(f"SET {k} = '{before[k].replace(chr(39), chr(39) * 2)}'")
                except Exception:
                    log.warning("%s: could not revert corrupted setting %s", context, k, exc_info=True)
            log.warning(
                "%s: SET %s = %s corrupted unrelated settings %s "
                "(engine/extension setting-registry mismatch — see viaduck#71 fork-wheel note); "
                "reverted them and SKIPPED the setting — the extension default stays in effect",
                context,
                key,
                value,
                collateral,
            )


# httpfs's connection-wide S3 settings -> the CREATE SECRET parameter each one
# becomes on a destination. As settings they stay readable in plaintext through
# current_setting() / duckdb_settings() even on a locked connection.
_S3_SECRET_PARAMS = {
    "s3_access_key_id": "KEY_ID",
    "s3_secret_access_key": "SECRET",
    "s3_session_token": "SESSION_TOKEN",
    "s3_region": "REGION",
    "s3_endpoint": "ENDPOINT",
    "s3_url_style": "URL_STYLE",
    "s3_use_ssl": "USE_SSL",
    "s3_url_compatibility_mode": "URL_COMPATIBILITY_MODE",
    "s3_requester_pays": "REQUESTER_PAYS",
    "s3_kms_key_id": "KMS_KEY_ID",
}
_S3_SCHEMES = ("s3", "s3a", "s3n")

# Order matters: lock_configuration must come last, and allowed_directories
# cannot change once enable_external_access is off (so it goes in between).
_LOCKDOWN_BEFORE_DIRECTORIES = {
    "allow_unredacted_secrets": False,
    "allow_community_extensions": False,
    "autoinstall_known_extensions": False,
    "autoload_known_extensions": False,
}
_LOCKDOWN_AFTER_DIRECTORIES = {
    "enable_external_access": False,
    "lock_configuration": True,
}


def _data_root(data_path: str) -> str:
    """data_path with exactly one trailing slash, so it is safe to use as a
    prefix (`s3://b/tenant` would also match `s3://b/tenant2`)."""
    scheme, sep, rest = data_path.partition("://")
    if sep and scheme not in _S3_SCHEMES:
        raise ValueError(
            f"unsupported destination data_path scheme {scheme!r}: only S3 and local paths can be locked down"
        )
    if not (rest if sep else data_path).strip("/"):
        raise ValueError(f"destination data_path {data_path!r} has no directory to confine access to")
    return data_path.rstrip("/") + "/"


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _move_s3_auth_to_secret(conn, root: str, s3_props: dict[str, str], *, context: str) -> None:
    """Replace connection-wide S3 settings with a secret scoped to `root`.

    Starts from the effective settings, not just the configured properties:
    httpfs copies AWS_* environment variables into them when it loads, so
    they can hold credentials nobody configured, and may be the only ones.
    """
    if "://" in root:
        # INSTALL is a no-op when already present (the image pre-installs it).
        conn.execute("INSTALL httpfs")
        conn.execute("LOAD httpfs")
    names = ", ".join(_sql_str(k) for k in _S3_SECRET_PARAMS)
    current = dict(conn.execute(f"SELECT name, value FROM duckdb_settings() WHERE name IN ({names})").fetchall())
    if "://" in root:
        effective = {**current, **s3_props}
        params = ["TYPE S3", f"SCOPE {_sql_str(root)}"]
        params += [f"{_S3_SECRET_PARAMS[k]} {_sql_str(str(v))}" for k, v in effective.items() if v]
        sql = f"CREATE SECRET viaduck_destination ({', '.join(params)})"
        try:
            conn.execute(sql)
        except Exception as exc:
            # DuckDB errors quote the statement, credentials included.
            raise RuntimeError(f"{context}: CREATE SECRET failed ({type(exc).__name__}); message withheld") from None
    for key in current:
        conn.execute(f"RESET {key}")


def _lock_down(conn, data_path: str, s3_props: dict[str, str], *, context: str) -> None:
    """Confine a destination connection to its own data path, permanently.

    The attached catalog is tenant-controlled and DuckLake executes SQL out of
    it, so anything this connection can do, the tenant may be able to do.
    Must run after ATTACH and after every other SET: nothing can be attached
    from outside `data_path`, loaded, or configured afterwards.

    Do NOT add `disabled_filesystems = 'LocalFileSystem'`: it breaks spilling
    to disk. DuckDB keeps temp_directory reachable on its own.

    DuckDB 1.5.5 has no switch for in-memory CREATE SECRET, ATTACH ':memory:'
    or postgres_scan() with an arbitrary conninfo, so those still work (pinned
    by the test_known_gap_* tests). Containing them needs network policy.
    """
    root = _data_root(data_path)
    if "://" not in root:
        # Once locked, DuckLake can create directories under root, not root itself.
        os.makedirs(root, exist_ok=True)
    _move_s3_auth_to_secret(conn, root, s3_props, context=context)
    for key, value in _LOCKDOWN_BEFORE_DIRECTORIES.items():
        conn.execute(f"SET {key} = {str(value).lower()}")
    conn.execute(f"SET allowed_directories = [{_sql_str(root)}]")
    for key, value in _LOCKDOWN_AFTER_DIRECTORIES.items():
        conn.execute(f"SET {key} = {str(value).lower()}")

    # Read it back. A SET that silently lands in another setting's slot has
    # happened here before (see _EXTENSION_SETTING_PREFIX), and a lockdown
    # that did not take must not go unnoticed.
    expected = {**_LOCKDOWN_BEFORE_DIRECTORIES, **_LOCKDOWN_AFTER_DIRECTORIES}
    row = conn.execute("SELECT " + ", ".join(f"current_setting('{k}')" for k in expected)).fetchone()
    wrong = [k for k, actual in zip(expected, row, strict=True) if actual is not expected[k]]
    exposed = conn.execute(
        "SELECT name FROM duckdb_settings() WHERE value <> '' "
        "AND name IN ('s3_access_key_id', 's3_secret_access_key', 's3_session_token')"
    ).fetchall()
    if wrong or exposed:
        raise RuntimeError(f"{context}: destination lockdown did not take effect: {wrong + [r[0] for r in exposed]}")


def safe_catalog(name: str, uri: str, *, data_path: str, properties: dict[str, str], lockdown: bool = False) -> Catalog:
    """Build a pyducklake Catalog with extension settings applied safely.

    `lockdown=True` is for destinations, whose catalogs are tenant-controlled:
    see _lock_down. The source catalog is ours and its data files may live
    outside data_path, so it stays unlocked.

    pyducklake applies `properties` as bare SETs before ATTACH; extension-
    owned keys are stripped from that loop and applied post-attach with
    verification (see _EXTENSION_SETTING_PREFIX rationale above).

    Deliberately NO `SET TimeZone` pin here. The registry aliasing is
    symmetric: on the fork engine `SET TimeZone = 'UTC'` writes the STRING
    'UTC' into the extension's ducklake_max_retry_count (UINT64) slot, and
    every subsequent commit died with "Could not convert string 'UTC' to
    UINT64" — a fleet-wide zero-flush outage (2026-08-15 00:44-01:1xZ,
    the original version of this function). With the corrupting ducklake_*
    SETs skipped by the verifier, fresh connections already sit at the
    engine default (Etc/UTC) and TIMESTAMPTZ conversion is healthy; any
    write into ANY setting slot on a mismatched registry is a potential
    poison and must not happen outside the verified path.
    """
    from pyducklake import Catalog

    safe_props, ext_settings = split_extension_settings(properties)
    s3_props: dict[str, str] = {}
    if lockdown:
        # Keep S3 credentials out of the connection until they can go straight
        # into the secret (setting names are case-insensitive).
        s3_props = {k.lower(): v for k, v in safe_props.items() if k.lower() in _S3_SECRET_PARAMS}
        safe_props = {k: v for k, v in safe_props.items() if k.lower() not in _S3_SECRET_PARAMS}
    # Concurrent Catalog() on two processes racing CREATE TABLE on a shared
    # destination catalog: the loser sees PG17 DuplicateObject/DuplicateTable
    # (pg_type composite insert) even with the pyducklake CREATE TABLE inline
    # IF NOT EXISTS — the same class state.py catches on the cursor table.
    # Retry bounded; the winner's table exists either way.
    catalog = None
    for attempt in range(3):
        try:
            catalog = Catalog(name, uri, data_path=data_path, properties=safe_props)
            break
        except Exception as exc:
            if "duplicate key value violates unique constraint" in str(exc) and attempt < 2:
                log.info("Concurrent destination-catalog create-loser for %s (attempt %d); retrying", name, attempt + 1)
                time.sleep(0.5 * (attempt + 1))
                continue
            raise
    else:
        assert catalog is not None  # loop-exhausts with raise; static helper for typing
    try:
        apply_extension_settings_verified(catalog.connection, ext_settings, context=name)
        if lockdown:
            _lock_down(catalog.connection, data_path, s3_props, context=name)
    except Exception:
        catalog.close()
        raise
    return catalog


def connect(cfg: SourceConfig) -> Catalog:
    """Create a Catalog connection to the source DuckLake."""
    return safe_catalog(
        cfg.name,
        cfg.postgres_uri,
        data_path=cfg.data_path,
        properties=with_connection_defaults(cfg.resolved_properties(), name=cfg.name),
    )


def open_read_connection(props: dict[str, str], name: str = "read"):
    """A bare DuckDB connection for the read pool's parquet data plane:
    httpfs + the source's S3 settings, no ducklake attach (the feed reads
    stock parquet only). Each pool slot owns one — a DuckDB connection has
    a single query slot, so N parallel unit reads need N connections.

    Extension-owned (ducklake_*) settings are dropped: nothing here
    attaches a ducklake catalog, and on a mismatched engine/extension pair
    those SETs are the registry-aliasing poison (viaduck#71/#73/#74).

    Not locked down like destinations: it only reads parquet paths from our
    own source catalog, and never sees a tenant-controlled one.
    """
    import duckdb

    merged = with_connection_defaults(props, name=name)
    safe, _ext = split_extension_settings(merged)
    conn = duckdb.connect()
    # INSTALL is a no-op when the extension is already present (the prod
    # image pre-installs it; CI/dev venvs may not have it yet).
    conn.execute("INSTALL httpfs")
    conn.execute("LOAD httpfs")
    for key, value in safe.items():
        conn.execute(f"SET {key} = '{str(value).replace(chr(39), chr(39) * 2)}'")
    return conn


# Source-column types viaduck deliberately tolerates excluding from
# replication: they cannot cross the DuckDB→Arrow boundary (so reads would
# stall) and pyducklake cannot represent them (so load_table would crash).
# The allowlist is deliberately exact-match and narrow — any OTHER type that
# fails to parse keeps the old loud startup failure, because a parser edge
# case must surface as an error an operator resolves, not a silently
# narrower destination table.
EXCLUDABLE_SOURCE_TYPES = frozenset({"VARIANT"})


def load_table(catalog: Catalog, table_name: str, *, required_columns: tuple[str, ...] = ()) -> Table:
    """Load the source table, tolerating columns of explicitly excludable types.

    Delegates to pyducklake's loader — the canonical implementation — and only
    when that raises on an unparseable column type rebuilds the schema by
    hand, excluding columns whose type is in EXCLUDABLE_SOURCE_TYPES (DuckDB
    VARIANT being the live example: millpond's dual-write companions, a type
    that also cannot cross the DuckDB→Arrow boundary as of duckdb 1.5.5).
    Without this, an upstream column addition becomes a startup
    CrashLoopBackOff.

    Exclusions are loud (warning + source_columns_excluded_total per column)
    and guarded: an unparseable type outside the allowlist, an excluded
    column named in ``required_columns`` (routing/key columns — replication
    cannot function without them), a kept column whose name embeds a double
    quote (the forced read projection cannot escape it), or a schema left
    empty all raise instead of degrading silently. The filtered schema flows
    everywhere downstream — destination creation, projection plans — and
    read_cdc_changes projects explicit columns from it, so an
    excluded (or post-startup) source column is never read and cannot stall
    CDC. Raises NoSuchTableError if the table doesn't exist.
    """
    try:
        return catalog.load_table(table_name)
    except ValueError:
        # At least one column type pyducklake cannot parse; rebuild below
        # with allowlisted exclusions. Anything else (NoSuchTableError,
        # connection failures) propagates untouched.
        pass

    # Private pyducklake surfaces, pinned dependency; this module already
    # reaches into Table._catalog/_identifier for the snapshot helpers.
    from pyducklake.catalog import _duckdb_type_to_ducklake, escape_string_literal
    from pyducklake.schema import Schema
    from pyducklake.table import Table as DucklakeTable
    from pyducklake.types import NestedField

    namespace, name = catalog._resolve_identifier(table_name)
    rows = catalog.fetchall(
        "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
        f"WHERE table_catalog = '{escape_string_literal(catalog.name)}' "
        f"AND table_schema = '{escape_string_literal(namespace)}' "
        f"AND table_name = '{escape_string_literal(name)}' "
        "ORDER BY ordinal_position"
    )
    field_id_counter = [1]
    fields: list[NestedField] = []
    excluded: list[str] = []
    for col_name, col_type, is_nullable in rows:
        checkpoint = field_id_counter[0]
        try:
            dtype = _duckdb_type_to_ducklake(col_type, field_id_counter)
        except (ValueError, TypeError):
            # Nested parses may allocate element ids before raising; rewind
            # so kept columns match pyducklake's canonical id assignment.
            field_id_counter[0] = checkpoint
            if col_type.strip().upper() not in EXCLUDABLE_SOURCE_TYPES:
                raise
            if col_name in required_columns:
                raise ValueError(
                    f"Source column {col_name!r} ({col_type}) is a routing/key column; "
                    f"its type cannot be replicated and it cannot be excluded — refusing to start"
                )
            log.warning(
                "Excluding source column %r (type %s) from replication: "
                "pyducklake cannot represent it; destinations will not receive it",
                col_name,
                col_type,
            )
            try:
                metrics.source_columns_excluded_total.labels(column=col_name, type=col_type).inc()
            except Exception:
                # Unbound pre-init metric must not fail the load whose whole
                # purpose is surviving this column.
                log.debug("Failed to record source-column exclusion metric", exc_info=True)
            excluded.append(col_name)
            continue
        if '"' in col_name:
            # Exclusions force explicit read projection, and pyducklake's
            # projection interpolates identifiers without escaping embedded
            # quotes — refuse loudly rather than emit malformed SQL per poll.
            raise ValueError(
                f"Source column {col_name!r} embeds a double quote and cannot be projected "
                f"alongside excluded column(s) {excluded!r}; rename it or drop the excluded columns"
            )
        fid = field_id_counter[0]
        field_id_counter[0] += 1
        fields.append(NestedField(field_id=fid, name=col_name, field_type=dtype, required=is_nullable == "NO"))
    if not fields:
        raise ValueError(f"All columns of {namespace}.{name} were excluded ({excluded!r}); refusing an empty schema")
    return DucklakeTable(identifier=(namespace, name), schema=Schema(*fields), catalog=catalog)


def replicated_column_names(table: Table) -> tuple[str, ...] | None:
    """The source columns viaduck reads and replicates, in schema order.

    Derived from the (filtered) schema returned by load_table. Passed as the
    explicit projection on every CDC read so a column added upstream after
    startup — representable or not — is invisible until a restart re-derives
    the schema, instead of failing the read (VARIANT cannot convert to Arrow)
    or the positional destination append (column-count binder error).

    Returns None — reverting to unprojected SELECT * reads, the pre-existing
    behavior — when any column name embeds a double quote, which pyducklake's
    projection would interpolate into malformed SQL. (When exclusions make
    the projection load-bearing, load_table refuses such names outright.)
    """
    names = tuple(f.name for f in table.schema.fields)
    if any('"' in n for n in names):
        log.warning(
            "A source column name embeds a double quote; falling back to unprojected "
            "SELECT * reads — a mid-stream source column addition will fail reads until restart"
        )
        return None
    return names


def current_snapshot_id(table: Table) -> int | None:
    """Get the current (max) snapshot ID, or None if no snapshots exist.

    Queries MAX(snapshot_id) directly rather than delegating to pyducklake's
    Table.current_snapshot(), which loads every snapshot row via
    Table.snapshots() and returns the last. On a catalog with hundreds of
    thousands of snapshots, that materializes the whole table into DuckDB's
    sort pipeline + Python Snapshot objects on every call — the source
    connection's allocator arenas retain the freed extents and the process
    RSS climbs linearly per poll cycle. Same fix pattern as
    earliest_snapshot_id below.
    """
    catalog_name = table._catalog.name
    meta_schema = f"__ducklake_metadata_{catalog_name}".replace('"', '""')
    row = table._catalog.connection.execute(
        f'SELECT MAX(snapshot_id) FROM "{meta_schema}".ducklake_snapshot'
    ).fetchone()
    if row is None or row[0] is None:
        return None
    return int(row[0])


# Warn-once registry for cursors found older than snapshot retention: the
# clamp below keeps the gauge honest ("at least window age") but the state
# itself is an operational incident — the CDC range past that cursor may no
# longer be fully readable. One warning per cursor id, not one per 2s cycle.
_clamp_warned_cursors: set[int] = set()


def snapshot_times(table: Table, snapshot_ids: list[int]) -> dict[int, datetime]:
    """snapshot_id -> snapshot_time for the given ids, in one indexed lookup.

    Powers the exact time-lag gauge: unlike the snapshot-count lag, the
    wall-clock age of a destination's cursor needs no commit-rate assumption.

    Ids missing from ducklake_snapshot (a cursor older than snapshot
    retention — its row was expired) are CLAMPED to the oldest retained
    snapshot_time, so a badly-lagged destination reports "at least the
    window age" instead of silently disappearing from the gauge.

    Same direct-SQL pattern as current_snapshot_id/earliest_snapshot_id:
    never materialize the snapshot table through pyducklake.
    """
    if not snapshot_ids:
        return {}
    catalog_name = table._catalog.name
    meta_schema = f"__ducklake_metadata_{catalog_name}".replace('"', '""')
    id_list = ", ".join(str(int(s)) for s in snapshot_ids)
    rows = table._catalog.connection.execute(
        f'SELECT snapshot_id, snapshot_time FROM "{meta_schema}".ducklake_snapshot WHERE snapshot_id IN ({id_list})'
    ).fetchall()
    out = {int(r[0]): r[1] for r in rows}
    missing = [s for s in snapshot_ids if int(s) not in out]
    if missing:
        newly = [int(s) for s in missing if int(s) not in _clamp_warned_cursors]
        if newly:
            _clamp_warned_cursors.update(newly)
            log.warning(
                "cursor snapshot(s) %s older than %s's snapshot retention; clamping time-lag "
                "to the oldest retained snapshot — the CDC range past these cursors may no "
                "longer be fully readable",
                newly,
                catalog_name,
            )
        row = table._catalog.connection.execute(
            f'SELECT MIN(snapshot_time) FROM "{meta_schema}".ducklake_snapshot'
        ).fetchone()
        if row is not None and row[0] is not None:
            for s in missing:
                out[int(s)] = row[0]
    return out


def snapshot_bounds(table: Table) -> tuple[int, int] | None:
    """(earliest, current) snapshot ids in ONE statement, or None if the
    catalog has no snapshots.

    The poll cycle needs both every cycle (current for the read ceiling,
    earliest for the retention-edge clamp). DuckDB's postgres scanner does
    no aggregate pushdown — MIN or MAX each cost a full single-column pull
    of ducklake_snapshot — so issuing them separately doubles the per-cycle
    metadata-table tax for nothing. One scan yields both.
    """
    catalog_name = table._catalog.name
    meta_schema = f"__ducklake_metadata_{catalog_name}".replace('"', '""')
    row = table._catalog.connection.execute(
        f'SELECT MIN(snapshot_id), MAX(snapshot_id) FROM "{meta_schema}".ducklake_snapshot'
    ).fetchone()
    if row is None or row[0] is None or row[1] is None:
        return None
    return int(row[0]), int(row[1])


def earliest_snapshot_id(table: Table) -> int | None:
    """Get the earliest available snapshot ID, or None if no snapshots exist.

    Queries MIN(snapshot_id) directly rather than loading all snapshots —
    safe on large catalogs where table.snapshots() would OOM.
    """
    catalog_name = table._catalog.name
    meta_schema = f"__ducklake_metadata_{catalog_name}".replace('"', '""')
    row = table._catalog.connection.execute(
        f'SELECT MIN(snapshot_id) FROM "{meta_schema}".ducklake_snapshot'
    ).fetchone()
    if row is None or row[0] is None:
        return None
    return int(row[0])


def read_cdc_changes(
    table: Table,
    after_snapshot: int,
    end_snapshot: int,
    *,
    filter_expr: str | None = None,
    columns: tuple[str, ...] | None = None,
) -> pa.Table:
    """Read all CDC changes in the range (after_snapshot, end_snapshot].

    after_snapshot is the last already-delivered snapshot and is EXCLUDED
    (the inclusive-read phantom-row failure mode: re-reading the cursor
    # snapshot pairs a re-read insert with its later delete — both cancel).

    Uses table_changes which includes inserts, deletes, and update pre/post images.
    The result contains metadata columns: change_type, snapshot_id, rowid.
    For full CDC mode (key_columns configured).

    `columns` covers the data columns only (pyducklake prepends the CDC meta
    columns itself).
    """
    t0 = time.monotonic()

    kwargs: dict = {
        "start_snapshot": after_snapshot + 1,
        "end_snapshot": end_snapshot,
    }
    if filter_expr is not None:
        kwargs["filter_expr"] = filter_expr
    if columns is not None:
        kwargs["columns"] = columns

    if _CDC_SPLIT_READ:
        result = _read_cdc_changes_split(table, after_snapshot, end_snapshot, filter_expr=filter_expr, columns=columns)
    else:
        changeset: ChangeSet = table.table_changes(**kwargs)
        result = changeset.to_arrow()

    duration = time.monotonic() - t0
    metrics.cdc_read_seconds.observe(duration)
    metrics.cdc_rows_read_total.inc(result.num_rows)

    log.debug(
        "CDC read (changes): snapshots (%d, %d], %d rows in %.3fs%s",
        after_snapshot,
        end_snapshot,
        result.num_rows,
        duration,
        f" (filter: {filter_expr})" if filter_expr else "",
    )

    return result


def _read_cdc_changes_split(
    table: Table,
    after_snapshot: int,
    end_snapshot: int,
    *,
    filter_expr: str | None,
    columns: tuple[str, ...] | list[str] | None,
) -> pa.Table:
    """full_cdc read as two separate statements + Arrow concat — see
    _CDC_SPLIT_READ (the ducklake_table_changes executor stall workaround).

    Semantics identical to the macro: branch 1 = inserts + update
    postimages, branch 2 = deletes + update preimages, each change_type
    labeled; the filter distributes over UNION ALL so it applies per branch;
    concat preserves the macro's branch-then-branch row order. Proven against
    the wedged catalog state: join branches individually return fine where
    the union-of-joins plan never completes.
    """
    from pyducklake.catalog import escape_string_literal

    catalog = table._catalog
    namespace, table_name = table._identifier
    esc_cat = escape_string_literal(catalog.name)
    esc_ns = escape_string_literal(namespace)
    esc_tbl = escape_string_literal(table_name)
    start = after_snapshot + 1

    if columns is not None:

        def col_list(side: str) -> str:
            return ", ".join(f'{side}."{c}"' for c in columns)

    else:

        def col_list(side: str) -> str:
            return f"{side}.*"

    branch1 = f"""
SELECT i.snapshot_id AS snapshot_id, i.rowid AS rowid,
       CASE WHEN d.rowid IS NOT NULL THEN 'update_postimage' ELSE 'insert' END AS change_type,
       {col_list("i")}
FROM ducklake_table_insertions('{esc_cat}', '{esc_ns}', '{esc_tbl}', {start}::BIGINT, {end_snapshot}::BIGINT) i
LEFT JOIN ducklake_table_deletions('{esc_cat}', '{esc_ns}', '{esc_tbl}', {start}::BIGINT, {end_snapshot}::BIGINT) d
  ON i.snapshot_id = d.snapshot_id AND i.rowid = d.rowid
"""
    branch2 = f"""
SELECT d.snapshot_id AS snapshot_id, d.rowid AS rowid,
       CASE WHEN i.rowid IS NOT NULL THEN 'update_preimage' ELSE 'delete' END AS change_type,
       {col_list("d")}
FROM ducklake_table_deletions('{esc_cat}', '{esc_ns}', '{esc_tbl}', {start}::BIGINT, {end_snapshot}::BIGINT) d
LEFT JOIN ducklake_table_insertions('{esc_cat}', '{esc_ns}', '{esc_tbl}', {start}::BIGINT, {end_snapshot}::BIGINT) i
  ON d.snapshot_id = i.snapshot_id AND d.rowid = i.rowid
"""
    parts = []
    for sql in (branch1, branch2):
        if filter_expr is not None:
            # Post-join filter: the parenthesized branch is a single
            # namespace, so the bare column references stay unambiguous.
            sql = f"SELECT * FROM ({sql}) WHERE {filter_expr}"
        arrow_obj = catalog.connection.execute(sql).arrow()
        parts.append(arrow_obj if isinstance(arrow_obj, pa.Table) else arrow_obj.read_all())
    if parts[1].num_rows == 0:
        return parts[0]
    if parts[0].num_rows == 0:
        return parts[1]
    return pa.concat_tables(parts)


def strip_meta(table: pa.Table) -> pa.Table:
    """Remove CDC metadata columns (change_type, snapshot_id, rowid) from an Arrow table.

    Only drops columns that are actually present. Safe to call on tables
    that don't have metadata columns (e.g., already stripped).
    """
    cols_to_drop = [c for c in META_COLUMNS if c in table.column_names]
    if not cols_to_drop:
        return table
    return table.drop(cols_to_drop)
