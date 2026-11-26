"""
SQL of the four steps of one OMOP table (build -> key -> indexes -> checks) and how to tell, from the
server alone, that a step finished. Every step can be re-run: it first removes what an earlier attempt left.
Each step runs on its own connection with a unique application_name, so a backend that outlives its client
(network blip, runner restart) can be found and waited for.
"""
import logging
import re
from typing import Dict, List, Optional

from src.Api import Api
from src.Service.Materialization.Database import Db, classify, ident, literal

STEPS = ['build', 'key', 'indexes', 'checks']
OVERRIDE_TABLE = '__id_override'
# column types of the CDM definition go into CREATE TABLE as they are: words and an optional (n) or (p, s)
COLUMN_TYPE = re.compile(r'[a-z][a-z0-9_]*( [a-z][a-z0-9_]*)*( ?\(\d+( ?, ?\d+)?\))?', re.IGNORECASE)


class StepFatal(Exception):
    """The step cannot succeed by repeating it (policy 'fail', missing view, ...)."""


class StepContext:
    def __init__(self, db: Db, api: Api, build: Dict, task: Dict, step: str, attempt: int, sql=None):
        self.db = db
        self.api = api
        self.sql = sql   # BuildSql: generated SELECT of each mapped table
        self.build = build
        self.task = task
        self.step = step
        self.attempt = attempt
        self.table = task['tableName']
        self.target = build['targetSchema']
        self.app_name = app_name(build['id'], task['id'], step, attempt)

    @property
    def t(self) -> str:
        return ident(self.target) + '.' + ident(self.table)

    def marker(self) -> str:
        return 'cdmm:{}:{}:{}'.format(self.build['id'], self.task['id'], self.attempt)


def app_name(build_id: int, task_id: int, step: str, attempt: int) -> str:
    return 'cdmm_b{}_t{}_{}_a{}'.format(build_id, task_id, step, attempt)


def build_prefix(build_id: int) -> str:
    return 'cdmm_b{}_'.format(build_id)


def next_step(step: str) -> Optional[str]:
    i = STEPS.index(step)
    return STEPS[i + 1] if i + 1 < len(STEPS) else None


def column_names(db: Db, schema: str, table: str) -> List[str]:
    return [c for c, _ in db.columns(schema, table)]


def id_column(cols: List[str], cdm: Optional[List[Dict]] = None) -> Optional[str]:
    """Primary key column as the CDM definition declares it (omop_pk_column); none declared = no key."""
    declared = [c['name'] for c in (cdm or []) if c.get('pk') and c['name'] in cols]
    return declared[0] if declared else None


def cdm_columns(build: Dict, table: str) -> List[Dict]:
    return (build.get('_columns') or {}).get(table) or []


def index_plan(table: str, cols: List[str], cdm: Optional[List[Dict]] = None) -> List[tuple]:
    """(index name, column): person_id and the table's main concept column."""
    plan = []
    if 'person_id' in cols and id_column(cols, cdm) != 'person_id':
        plan.append(('{}_person_id_idx'.format(table)[:63], 'person_id'))
    concept = '{}_concept_id'.format(table.split('_')[0])
    if concept in cols:
        plan.append(('{}_concept_idx'.format(table)[:63], concept))
    return plan


# ---- run -----------------------------------------------------------------------------------------

def step_session(build: Dict, step: str) -> Dict[str, str]:
    """Resource settings of the build for one step (build settings 'db'; runner config when the build has none)."""
    db = (build.get('settings') or {}).get('db') or {}
    if step in ('key', 'indexes'):
        out = {'maintenance_work_mem': db.get('maintenanceWorkMem'), 'max_parallel_maintenance_workers': db.get('parallelMaintenanceWorkers')}
        if step == 'key':   # analysing duplicate keys groups the table
            out['work_mem'] = db.get('workMem')
    else:
        out = {'work_mem': db.get('workMem'), 'max_parallel_workers_per_gather': db.get('parallelWorkers')}
    return {k: str(v) for k, v in out.items() if v is not None}


def apply_session(db: Db, cur, build: Dict, step: str) -> Dict[str, str]:
    if db.session_sql:
        cur.execute(db.session_sql)
    settings = step_session(build, step)
    for k, v in settings.items():
        cur.execute('SELECT set_config(%s, %s, false)', (k, v))
    cur.execute('SELECT name, setting || coalesce(unit, \'\') FROM pg_settings WHERE name = ANY(%s)',
                (['work_mem', 'maintenance_work_mem', 'max_parallel_workers_per_gather', 'max_parallel_maintenance_workers'],))
    return dict(cur.fetchall())   # what the step really ran with


def run(ctx: StepContext, conn) -> Dict:
    with conn.cursor() as cur:
        session = apply_session(ctx.db, cur, ctx.build, ctx.step)
        result = {'build': _build, 'key': _key, 'indexes': _indexes, 'checks': _checks}[ctx.step](ctx, cur)
        result['details'] = dict(result.get('details') or {}, session=session)
        return result


def _build(ctx: StepContext, cur) -> Dict:
    if ctx.task.get('source') == 'empty':
        # not mapped: the CDM's table with its columns and no rows, so readers always find every table
        cols = (ctx.build.get('_columns') or {}).get(ctx.table)
        if not cols:
            raise StepFatal('the CDM has no column definitions for {}'.format(ctx.table))
        bad = [col['type'] for col in cols if not COLUMN_TYPE.fullmatch(col['type'])]
        if bad:
            raise StepFatal('unsupported column types in the CDM definition of {}: {}'.format(ctx.table, bad))
        cur.execute('BEGIN; DROP TABLE IF EXISTS {t}; CREATE TABLE {t} ({c}); COMMENT ON TABLE {t} IS {m}; COMMIT;'.format(
            t=ctx.t, c=', '.join('{} {}'.format(ident(col['name']), col['type']) for col in cols), m=literal(ctx.marker())))
        return {'status': 'success', 'rows': 0, 'details': {'source': 'empty: not mapped'}}
    select = ctx.sql.sql(ctx.table) if ctx.sql else None
    if not select:
        raise StepFatal('{} has no mapping query in this build'.format(ctx.table))
    # one simple-query string: the server runs it to COMMIT even if the client disappears meanwhile,
    # and the marker in the comment tells later which attempt produced the table
    cur.execute('BEGIN; DROP TABLE IF EXISTS {t}; CREATE TABLE {t} AS SELECT * FROM ({q}) __src; '
                'COMMENT ON TABLE {t} IS {m}; ANALYZE {t}; COMMIT;'.format(t=ctx.t, q=select, m=literal(ctx.marker())))
    return {'status': 'success', 'rows': ctx.db.reltuples(ctx.target, ctx.table)}


def _key(ctx: StepContext, cur) -> Dict:
    idcol = id_column(column_names(ctx.db, ctx.target, ctx.table), cdm_columns(ctx.build, ctx.table))
    if not idcol:
        return {'status': 'success', 'details': {'key': 'none: the CDM declares no primary key for this table'}}
    pkey, keyidx = ident('{}_pkey'.format(ctx.table)[:63]), ident('{}_keyidx'.format(ctx.table)[:63])
    cur.execute('ALTER TABLE {t} DROP CONSTRAINT IF EXISTS {p}; DROP INDEX IF EXISTS {s}.{k}'.format(
        t=ctx.t, p=pkey, s=ident(ctx.target), k=keyidx))
    try:
        _add_primary_key(ctx, cur, idcol, pkey)
        _check(ctx, 'pk_unique', 'warning', 'pass', 0)
        return {'status': 'success', 'details': {'key': 'primary key'}}
    except Exception as e:
        if getattr(e, 'pgcode', None) != '23505':
            raise
    return _duplicates(ctx, cur, idcol, pkey, keyidx)


def _add_primary_key(ctx: StepContext, cur, idcol: str, pkey: str):
    """
    PRIMARY KEY without holding ACCESS EXCLUSIVE for the whole build. A plain ADD PRIMARY KEY builds the index
    and checks NOT NULL over the whole table under ACCESS EXCLUSIVE, so the table is unreadable for the hour
    it takes on billions of rows. Here the long parts take weaker locks and the ACCESS EXCLUSIVE ones are
    catalog-only:
      1. CREATE UNIQUE INDEX           SHARE (reads go on); a duplicate fails here, nothing else changed
      2. CHECK (id IS NOT NULL) NOT VALID + VALIDATE   the scan runs under SHARE UPDATE EXCLUSIVE (reads go on)
      3. SET NOT NULL                  instant: PostgreSQL 12+ trusts the validated CHECK and skips the scan
      4. ADD PRIMARY KEY USING INDEX   instant: the index and NOT NULL are already there
    A valid unique index left by an earlier attempt on this table is reused, so a retry after a lost client
    does not rebuild it.
    """
    col, nn = ident(idcol), ident('{}_id_not_null'.format(ctx.table)[:63])
    if not ctx.db.index_valid(ctx.target, '{}_pkey'.format(ctx.table)[:63]):
        cur.execute('DROP INDEX IF EXISTS {s}.{p}'.format(s=ident(ctx.target), p=pkey))
        cur.execute('CREATE UNIQUE INDEX {p} ON {t} ({c})'.format(p=pkey, t=ctx.t, c=col))
    cur.execute('ALTER TABLE {t} DROP CONSTRAINT IF EXISTS {n}; ALTER TABLE {t} ADD CONSTRAINT {n} CHECK ({c} IS NOT NULL) NOT VALID'.format(
        t=ctx.t, n=nn, c=col))
    try:
        cur.execute('ALTER TABLE {t} VALIDATE CONSTRAINT {n}'.format(t=ctx.t, n=nn))
    except Exception as e:
        if getattr(e, 'pgcode', None) == '23514':
            raise StepFatal('{} has NULL values, a primary key is impossible'.format(idcol))
        raise
    cur.execute('BEGIN; ALTER TABLE {t} ALTER COLUMN {c} SET NOT NULL; ALTER TABLE {t} DROP CONSTRAINT {n}; '
                'ALTER TABLE {t} ADD CONSTRAINT {p} PRIMARY KEY USING INDEX {p}; COMMIT;'.format(t=ctx.t, c=col, n=nn, p=pkey))


def _duplicates(ctx: StepContext, cur, idcol: str, pkey: str, keyidx: str) -> Dict:
    col = ident(idcol)
    cur.execute('SELECT {c} FROM {t} GROUP BY 1 HAVING count(*) > 1 ORDER BY 1 LIMIT 1000'.format(c=col, t=ctx.t))
    dup_ids = [r[0] for r in cur.fetchall()]
    use_overrides = (ctx.build.get('settings') or {}).get('idOverrides', True)
    keys_sql = ctx.sql.sql(ctx.table, keys=True) if ctx.sql and use_overrides else None
    collisions: Dict[int, List[str]] = {}
    if keys_sql:
        cur.execute('SELECT {c}, array_agg(DISTINCT {k}) FROM ({q}) __keys WHERE {c} = ANY(%s) GROUP BY 1'.format(
            c=col, k=ident(idcol + '__key'), q=keys_sql.replace('%', '%%')), (dup_ids,))
        collisions = {r[0]: sorted(k for k in r[1] if k is not None) for r in cur.fetchall()}
        collisions = {i: k for i, k in collisions.items() if len(k) > 1}
    details = {'duplicateIds': len(dup_ids), 'truncated': len(dup_ids) == 1000, 'collisions': len(collisions),
               'keysView': bool(collisions) or None}
    if collisions:
        field = idcol   # one id space per column name: see CreateSQLViews.build_view_sql
        assigned = {}
        for _, keys in collisions.items():
            assigned.update(ctx.api.assign_materialization_overrides(ctx.build['id'], field, keys, 'hash collision found by build #{}'.format(ctx.build['number'])))
        sync_overrides(cur, ctx.target, [{'fieldName': field, 'naturalKey': k, 'assignedId': i} for k, i in assigned.items()])
        _check(ctx, 'pk_unique', 'warning', 'warn', len(collisions), {'collisions': len(collisions), 'fixedWith': 'reserved ids, table rebuilt'})
        return {'status': 'restart', 'fromStep': 'build', 'column': idcol, 'details': dict(details, assigned=len(assigned))}

    policy = ctx.task.get('duplicatePolicy') or 'index_only'
    if policy == 'fail':
        _check(ctx, 'pk_unique', 'warning', 'fail', len(dup_ids), details)
        raise StepFatal('{} duplicate natural keys in {} (policy fail)'.format(len(dup_ids), idcol))
    if policy == 'dedupe':
        removed = 0
        while True:
            cur.execute('DELETE FROM {t} WHERE ctid IN (SELECT ctid FROM (SELECT ctid, row_number() OVER (PARTITION BY {c} ORDER BY ctid) rn '
                        'FROM {t} WHERE {c} IN (SELECT {c} FROM {t} GROUP BY 1 HAVING count(*) > 1 LIMIT 10000)) x WHERE rn > 1)'.format(t=ctx.t, c=col))
            if cur.rowcount <= 0:
                break
            removed += cur.rowcount
        _add_primary_key(ctx, cur, idcol, pkey)
        _check(ctx, 'pk_unique', 'warning', 'warn', removed, dict(details, removedRows=removed, policy=policy))
        return {'status': 'success', 'details': dict(details, key='primary key after dedupe', removedRows=removed)}
    cur.execute('CREATE INDEX {k} ON {t} ({c})'.format(k=keyidx, t=ctx.t, c=col))
    _check(ctx, 'pk_unique', 'warning', 'warn', len(dup_ids), dict(details, policy=policy))
    return {'status': 'success', 'details': dict(details, key='non-unique index (index_only)')}


def sync_overrides(cur, schema: str, overrides: List[Dict]):
    """The table is created with the build's mapping (BuildSql.load_mapping)."""
    for o in overrides:
        cur.execute('INSERT INTO {s}.{o} (field_name, str, id) VALUES (%s, %s, %s) '
                    'ON CONFLICT (field_name, str) DO UPDATE SET id = EXCLUDED.id'.format(s=ident(schema), o=OVERRIDE_TABLE),
                    (o['fieldName'], o['naturalKey'], o['assignedId']))


def _indexes(ctx: StepContext, cur) -> Dict:
    plan = index_plan(ctx.table, column_names(ctx.db, ctx.target, ctx.table), cdm_columns(ctx.build, ctx.table))
    for name, col in plan:
        cur.execute('DROP INDEX IF EXISTS {s}.{i}; CREATE INDEX {i} ON {t} ({c})'.format(
            s=ident(ctx.target), i=ident(name), t=ctx.t, c=ident(col)))
    return {'status': 'success', 'details': {'indexes': [n for n, _ in plan]}}


def _check(ctx: StepContext, code: str, severity: str, status: str, value=None, details=None):
    ctx.api.report_materialization_check(ctx.build['id'], taskId=ctx.task['id'], code=code, severity=severity, status=status,
                            value=value, details=details)


def _checks(ctx: StepContext, cur) -> Dict:
    cols = column_names(ctx.db, ctx.target, ctx.table)
    cdm = cdm_columns(ctx.build, ctx.table)
    idcol = id_column(cols, cdm)
    out = {}
    cur.execute('SELECT count(*) FROM {}'.format(ctx.t))
    out['rows'] = cur.fetchone()[0]

    if ctx.build.get('settings', {}).get('contentDupsCheck', True) and len(cols) > 1 and out['rows']:
        other = [ident(c) for c in cols if c != idcol]
        cur.execute('SELECT coalesce(sum(c - 1), 0) FROM (SELECT count(*) c FROM {t} GROUP BY md5(ROW({cols})::text) '
                    'HAVING count(*) > 1) x'.format(t=ctx.t, cols=', '.join(other)))
        n = int(cur.fetchone()[0])
        _check(ctx, 'content_dups', 'warning', 'pass' if n == 0 else 'warn', n, {'extraIdenticalRows': n, 'rows': out['rows']})
        out['content_dups'] = n
    return {'status': 'success', 'rows': out['rows'], 'details': out}


def foreign_keys(build: Dict, tasks: List[Dict]) -> List[tuple]:
    """(task, column, referenced table, its primary key) for every CDM foreign key between two tables built in this build."""
    built = {t['tableName']: t for t in tasks if t['status'] == 'success'}
    out = []
    for name, task in sorted(built.items()):
        for c in cdm_columns(build, name):
            ref = c.get('fk')
            if not ref or ref not in built:   # the referenced table is not built here (vocabulary, skipped)
                continue
            ref_pk = [x['name'] for x in cdm_columns(build, ref) if x.get('pk')]
            if ref_pk:
                out.append((task, c['name'], ref, ref_pk[0]))
    return out


def run_fk_checks(db: Db, api: Api, build: Dict, tasks: List[Dict], holder):
    """Thread body of the build-level check: rows whose foreign key points at nothing, per CDM foreign key."""
    conn = None
    try:
        conn = db.connect(build_prefix(build['id']) + 'fkchecks')
        with conn.cursor() as cur:
            apply_session(db, cur, build, 'checks')
            target = ident(build['targetSchema'])
            for task, col, ref, ref_pk in foreign_keys(build, tasks):
                cur.execute('SELECT count(*) FROM {s}.{t} x WHERE x.{c} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {s}.{r} p WHERE p.{k} = x.{c})'.format(
                    s=target, t=ident(task['tableName']), c=ident(col), r=ident(ref), k=ident(ref_pk)))
                n = cur.fetchone()[0]
                ref_empty = any(t['tableName'] == ref and t.get('source') == 'empty' for t in tasks)
                api.report_materialization_check(build['id'], taskId=task['id'], code=('fk:' + col)[:40], severity='warning',
                                    status='pass' if n == 0 else 'warn', value=n,
                                    details={'column': col, 'references': '{}.{}'.format(ref, ref_pk), 'rowsWithoutTarget': n,
                                             'referencedTableMapped': not ref_empty})
        holder.result = {'status': 'success'}
    except BaseException as e:  # noqa: B902
        holder.error = e
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


# ---- did the step finish? (the client is gone, the server knows) ----------------------------------

def verify(db: Db, build: Dict, task: Dict, step: str, attempt: int) -> Optional[bool]:
    """True: done, False: not done, None: cannot be told (re-run it)."""
    target, table = build['targetSchema'], task['tableName']
    if step == 'build':
        return db.table_comment(target, table) == 'cdmm:{}:{}:{}'.format(build['id'], task['id'], attempt)
    if step == 'key':
        if not id_column(column_names(db, target, table), cdm_columns(build, table)):
            return True
        return db.has_primary_key(target, table) or db.index_valid(target, '{}_keyidx'.format(table)[:63])
    if step == 'indexes':
        plan = index_plan(table, column_names(db, target, table), cdm_columns(build, table))
        return all(db.index_valid(target, name) for name, _ in plan)
    return None


def run_in_thread(ctx: StepContext, holder):
    """Thread body: fills holder.result or holder.error."""
    conn = None
    try:
        conn = ctx.db.connect(ctx.app_name)
        holder.result = run(ctx, conn)
    except BaseException as e:  # noqa: B902 - everything is reported to the supervisor
        holder.error = e
        logging.info('materialization: {} failed: {}'.format(ctx.app_name, classify(e, False)[1]))
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
