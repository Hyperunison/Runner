import logging
import re
from typing import Dict, List, Optional, Tuple

import psycopg2
from sqlalchemy.engine.url import make_url

# error classes the supervisor reacts to
CONNECTION = 'connection'   # link lost: the server backend may still be running and may still commit
RETRY = 'retry'             # transient (cancelled by someone, deadlock, lock timeout, backend killed): run again
STOPPED = 'stopped'         # cancelled by us on purpose
DISK_FULL = 'disk_full'     # retrying will not help until someone frees space
FATAL = 'fatal'             # data or SQL error: retrying gives the same result

SETTING_NAME = re.compile(r'[A-Za-z_][A-Za-z0-9_.]*')
_RETRY_CODES = {'40001', '40P01', '55P03', '55006', '53200', '53300', '53400', '57P01', '57P02', '57P03', '25P02'}


def classify(e: BaseException, cancel_requested: bool) -> Tuple[str, str]:
    # SQLAlchemy (mapping download, SQL generation) wraps the driver error: judge the driver error
    if not isinstance(e, psycopg2.Error) and isinstance(getattr(e, 'orig', None), psycopg2.Error):
        e = e.orig
    code = getattr(e, 'pgcode', None)
    msg = (getattr(e, 'pgerror', None) or str(e) or e.__class__.__name__).strip().splitlines()[0][:1000]
    if not isinstance(e, psycopg2.Error):
        return RETRY, msg   # the platform API was unreachable mid-step, or a bug: try again, limited by max_retries
    if code is None and isinstance(e, (psycopg2.OperationalError, psycopg2.InterfaceError)):
        return CONNECTION, msg
    if code == '57014':
        return (STOPPED if cancel_requested else RETRY), msg
    if code == '53100':
        return DISK_FULL, msg
    if code in _RETRY_CODES or (code or '').startswith('08'):
        return RETRY, msg
    return FATAL, msg


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


class Db:
    """Connections to the target database built from the runner's SQLAlchemy DSN."""

    def __init__(self, dsn: str, session_settings: Dict[str, Optional[str]]):
        url = make_url(dsn)
        self.backend = url.get_backend_name()   # only postgresql is supported for now
        # query params of the DSN (sslmode, options, ...) win over these defaults
        self.params = {**dict(connect_timeout=10, keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=3),
                       **url.translate_connect_args(username='user', database='dbname'), **url.query}
        bad = [k for k in session_settings if not SETTING_NAME.fullmatch(k)]
        if bad:
            raise ValueError('materialization.session: invalid setting names {}'.format(bad))
        self.session_sql = ''.join('SET {} = {}; '.format(k, literal(v)) for k, v in session_settings.items() if v is not None)
        self._ctl = None

    def connect(self, app_name: str):
        conn = psycopg2.connect(**dict(self.params, application_name=app_name[:63]))   # steps are found by it
        conn.autocommit = True
        return conn

    # ---- short control queries on one reusable connection ---------------------------------------

    def ctl(self):
        if self._ctl is None or self._ctl.closed:
            self._ctl = self.connect('cdmm_ctl')
            with self._ctl.cursor() as cur:
                cur.execute("SET statement_timeout = '120s'; SET lock_timeout = '10s'")
        return self._ctl

    def has_ctl(self) -> bool:
        """An open control connection (advisory locks of own() live as long as it does)."""
        return self._ctl is not None and not self._ctl.closed

    def reset_ctl(self):
        try:
            if self._ctl is not None:
                self._ctl.close()
        except Exception:
            pass
        self._ctl = None

    def query(self, sql: str, params=None) -> List[tuple]:
        try:
            with self.ctl().cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchall() if cur.description else []
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            self.reset_ctl()
            raise

    def value(self, sql: str, params=None):
        rows = self.query(sql, params)
        return rows[0][0] if rows else None

    def own(self, build_id: int) -> bool:
        """Session advisory lock on the control connection: one supervisor per build, even if two runners share a token.
        Lost together with the connection, so another supervisor takes over when this one dies."""
        return bool(self.value('SELECT pg_try_advisory_lock(%s, %s)', (4242, build_id)))

    def backends(self, app_prefix: str) -> Dict[str, Dict]:
        rows = self.query(
            "SELECT application_name, pid, state, wait_event_type, wait_event, now() - query_start "
            "FROM pg_stat_activity WHERE application_name LIKE %s AND pid <> pg_backend_pid()",
            (app_prefix.replace('_', r'\_') + '%',))
        return {r[0]: {'pid': r[1], 'state': r[2], 'wait': '{}:{}'.format(r[3], r[4]) if r[3] else None,
                       'running_for': str(r[5]).split('.')[0] if r[5] else None} for r in rows}

    def cancel(self, app_names: List[str], terminate: bool = False) -> int:
        if not app_names:
            return 0
        fn = 'pg_terminate_backend' if terminate else 'pg_cancel_backend'
        return len(self.query('SELECT {}(pid) FROM pg_stat_activity WHERE application_name = ANY(%s) AND pid <> pg_backend_pid()'.format(fn),
                              (app_names,)))

    def exists(self, schema: str, name: str) -> bool:
        return self.value('SELECT to_regclass(%s) IS NOT NULL', (ident(schema) + '.' + ident(name),))

    def schema_exists(self, schema: str) -> bool:
        return bool(self.value('SELECT 1 FROM pg_namespace WHERE nspname = %s', (schema,)))

    def columns(self, schema: str, table: str) -> List[Tuple[str, str]]:
        return self.query(
            'SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute '
            'WHERE attrelid = to_regclass(%s) AND attnum > 0 AND NOT attisdropped ORDER BY attnum',
            (ident(schema) + '.' + ident(table),))

    def table_comment(self, schema: str, table: str) -> Optional[str]:
        return self.value('SELECT obj_description(to_regclass(%s), %s)', (ident(schema) + '.' + ident(table), 'pg_class'))

    def has_primary_key(self, schema: str, table: str) -> bool:
        return bool(self.value("SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass(%s) AND contype = 'p'",
                               (ident(schema) + '.' + ident(table),)))

    def index_valid(self, schema: str, index: str) -> bool:
        return bool(self.value('SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(%s)',
                               (ident(schema) + '.' + ident(index),)))

    def reltuples(self, schema: str, table: str) -> Optional[int]:
        v = self.value('SELECT reltuples::bigint FROM pg_class WHERE oid = to_regclass(%s)', (ident(schema) + '.' + ident(table),))
        return None if v is None or v < 0 else int(v)

    # Sizes come from pg_class.relpages (set by CREATE INDEX and ANALYZE, which every build step runs):
    # pg_total_relation_size() would wait behind the ACCESS EXCLUSIVE lock of a primary key being built.
    def relation_size(self, schema: str, table: str) -> Optional[int]:
        return self.value(
            "SELECT (c.relpages + coalesce((SELECT sum(i.relpages) FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid "
            "WHERE x.indrelid = c.oid), 0))::bigint * current_setting('block_size')::bigint FROM pg_class c WHERE c.oid = to_regclass(%s)",
            (ident(schema) + '.' + ident(table),))

    def schema_size(self, schema: str) -> int:
        return int(self.value(
            "SELECT coalesce(sum(c.relpages), 0)::bigint * current_setting('block_size')::bigint FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relkind IN ('r', 'm', 'i', 't')", (schema,)) or 0)

    SERVER_SETTINGS = ['max_parallel_workers', 'max_worker_processes', 'max_parallel_workers_per_gather',
                       'max_parallel_maintenance_workers', 'max_connections', 'shared_buffers', 'work_mem',
                       'maintenance_work_mem', 'server_version']

    def server_settings(self) -> Dict[str, str]:
        """Limits a build's threads x workers x memory must fit in (shown before a build is created)."""
        rows = self.query("SELECT name, CASE WHEN unit = '8kB' THEN pg_size_pretty(setting::bigint * 8192) "
                          "WHEN unit = 'kB' THEN pg_size_pretty(setting::bigint * 1024) ELSE setting END "
                          "FROM pg_settings WHERE name = ANY(%s)", (self.SERVER_SETTINGS,))
        return dict(rows)

    def disk_space(self) -> Optional[Tuple[int, int]]:
        """(free, total) bytes of the filesystem holding the data directory; None without the privilege to run df."""
        try:
            with self.ctl().cursor() as cur:
                cur.execute('CREATE TEMP TABLE IF NOT EXISTS __cdmm_df (line text); TRUNCATE __cdmm_df; '
                            "COPY __cdmm_df FROM PROGRAM 'df -B1 -P .'; SELECT line FROM __cdmm_df OFFSET 1")
                parts = cur.fetchone()[0].split()
                return int(parts[3]), int(parts[1])
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            self.reset_ctl()
            raise
        except psycopg2.Error as e:
            logging.debug('materialization: disk space unknown: {}'.format(e))
            return None
