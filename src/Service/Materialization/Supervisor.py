"""
CDM materialization supervisor: a long-lived process of the runner that drives builds to completion.

Every poll it reads from the platform the builds of this agent (desired state = what people asked for,
status = what this supervisor reported last) and moves each one a step closer to the desired state.
Nothing lives only in memory: after a restart it finds its running SQL again by application_name in
pg_stat_activity and tells finished steps from unfinished ones by what is in the target database.
"""
import logging
import multiprocessing
import threading
import time
from typing import Dict, List, Optional

from src.Api import Api
from src.Service.Materialization import Steps
from src.Service.Materialization.BuildSql import BuildSql
from src.Service.Materialization.Database import CONNECTION, DISK_FULL, RETRY, STOPPED, Db, classify, ident, literal
from src.Service.Workflows.CreateSQLViews.CreateSQLViews import replace_view
from src.auto.auto_api_client.api.agent_api import AgentApi
from src.auto.auto_api_client.api_client import ApiClient
from src.auto.auto_api_client.configuration import Configuration

RUNNING_BUILD = {'running', 'pausing', 'stopping'}
SQL_NEEDED = RUNNING_BUILD | {'queued', 'promoting'}   # builds whose generated SQL is kept between polls
NO_API_POLL = 300   # seconds between polls of a platform that has no materialization API yet (404)


class Run:
    """One step of one task in flight: a local thread, or a backend left over from a lost client."""

    def __init__(self, build_id: int, task: Dict, step: str, attempt: int, detached: bool = False):
        self.build_id = build_id
        self.task_id = task['id']
        self.table = task['tableName']
        self.step = step
        self.attempt = attempt
        self.app_name = Steps.app_name(build_id, task['id'], step, attempt)
        self.detached = detached
        self.thread: Optional[threading.Thread] = None
        self.result: Optional[Dict] = None
        self.error: Optional[BaseException] = None
        self.cancel_reason: Optional[str] = None   # stop | skip | restart | build_stop
        self.started = time.time()

    def finished(self) -> bool:
        return self.thread is not None and not self.thread.is_alive()


class Supervisor:
    def __init__(self, config: Dict, configuration: Configuration):
        self.cfg = config['materialization']   # defaults: config.default.yaml
        self.api = Api(AgentApi(ApiClient(configuration)), config['api_version'], config['agent_token'], config['api_request_cookie'])
        self.db = Db(config['phenotypic_db']['dsn'], self.cfg['session'])
        self.runs: Dict[int, Run] = {}             # task id -> run
        self.retry_at: Dict[int, float] = {}        # task id -> not before
        self.retries: Dict[tuple, int] = {}         # (task id, step) -> automatic retries used
        self.last_report: Dict[str, float] = {}
        self.disk_privilege: Optional[bool] = None
        self.owned = set()
        self.config = config
        self.sql: Dict[int, BuildSql] = {}           # build id -> its generated SQL
        self.collision_rounds: Dict[int, int] = {}    # task id -> restarts caused by hash collisions
        self.fk_checked = set()                       # builds whose foreign keys were checked after every table was built
        self.fk_runs: Dict[int, threading.Thread] = {}
        self.fk_results: Dict[int, object] = {}
        self.api_missing = False

    # ---- loop -----------------------------------------------------------------------------------

    def loop(self):
        logging.info('materialization: supervisor started')
        while True:
            try:
                builds = self.api.get_materialization_builds()
                self.api_missing = False
            except Exception as e:
                if getattr(e, 'status', None) == 404:
                    # a backend older than this runner: not an error, ask again now and then
                    if not self.api_missing:
                        logging.info('materialization: the platform has no CDM materialization API, asking again every {}s'.format(NO_API_POLL))
                    self.api_missing = True
                    time.sleep(NO_API_POLL)
                    continue
                logging.warning('materialization: platform unreachable: {}'.format(e))
                time.sleep(self.cfg['poll_interval'])
                continue
            for detail in builds:
                try:
                    self.tick(detail)
                except Exception as e:
                    logging.exception('materialization: build {} tick failed: {}'.format(detail['build']['id'], e))
                    if classify(e, False)[0] == CONNECTION:
                        self.db.reset_ctl()
            self.release_sql({d['build']['id']: d['build'] for d in builds})
            time.sleep(self.cfg['poll_interval'])

    def build_sql(self, build: Dict) -> Optional[BuildSql]:
        """Generated SQL of the build, made on first use from its mapping snapshot (None without one)."""
        if build['id'] not in self.sql and build.get('_spec'):
            self.sql[build['id']] = BuildSql(self.config, build, build['_spec'], self.api)
        return self.sql.get(build['id'])

    def release_sql(self, builds: Dict[int, Dict]):
        """Closes the SQL of builds that are idle or gone (each holds a DB connection); it is made again when needed."""
        busy = {r.build_id for r in self.runs.values()}
        for bid in [b for b in self.sql if b not in busy and (b not in builds or builds[b]['status'] not in SQL_NEEDED)]:
            try:
                self.sql.pop(bid).close()
            except Exception as e:
                logging.warning('materialization: closing the SQL of build {} failed: {}'.format(bid, e))

    def tick(self, detail: Dict):
        build, tasks = detail['build'], detail['tasks']
        build['_tasks'] = tasks
        build['_columns'] = detail.get('columns') or {}
        build['_spec'] = detail.get('spec')
        bid = build['id']
        if not self.owns(bid):
            return

        if build['desiredState'] == 'delete':
            return self.delete(build, tasks)
        if build['promoteRequested'] and build['status'] in ('success', 'promoting'):
            return self.promote(build, tasks)

        self.collect(build, tasks)
        if build['status'] != 'queued':
            self.recover(build, tasks)
        for task in tasks:
            if task.get('desiredState'):
                self.task_desire(build, tasks, task)

        desired, status = build['desiredState'], build['status']
        mine = [r for r in self.runs.values() if r.build_id == bid]
        # a failed build whose failed tables were all skipped is finished
        if status == 'error' and not mine and all(t['status'] in ('success', 'skipped') for t in tasks):
            self.set_build(build, 'running', error=None)
            return self.finish_if_done(build, tasks)
        # a restarted table of a finished build whose return to running did not reach the platform
        if status == 'success' and desired == 'run' and any(t['status'] == 'queued' for t in tasks):
            self.set_build(build, 'running', error=None)
            status = 'running'

        if desired == 'stop':
            for r in mine:
                self.cancel(r, 'build_stop')
            if status not in ('stopped', 'error', 'success'):
                self.set_build(build, 'stopped' if not mine else 'stopping')
            return
        if desired == 'pause':
            # a build not started yet just stays queued: resuming it must still run start()
            if status in ('running', 'pausing'):
                self.set_build(build, 'pausing' if mine else 'paused')
            return

        # desired == run
        if status == 'queued':
            # a postponed start (database away, disk full) is tried again every 30 s, not on every poll
            if time.time() - self.last_report.get('start{}'.format(bid), 0) < 30:
                return
            if not self.start(build, tasks, detail.get('overrides') or []):
                return
        elif status in ('paused', 'pausing', 'stopped', 'stopping'):
            for t in tasks:
                if t['status'] == 'stopped' and not t.get('desiredState'):
                    self.requeue(build, t, t['currentStep'], 'resume')
            self.set_build(build, 'running')

        if build['status'] != 'running':
            return
        self.schedule(build, tasks)
        self.heartbeat(build, tasks)
        self.finish_if_done(build, tasks)

    def owns(self, build_id: int) -> bool:
        try:
            if not self.db.has_ctl():
                self.owned = set()   # a new control connection holds no locks yet
            if build_id not in self.owned:
                if not self.db.own(build_id):
                    logging.info('materialization: build {} is driven by another supervisor'.format(build_id))
                    return False
                self.owned.add(build_id)
            return True
        except Exception as e:
            self.db.reset_ctl()
            logging.warning('materialization: database unreachable: {}'.format(_msg(e)))
            return False

    # ---- build lifecycle ------------------------------------------------------------------------

    def start(self, build: Dict, tasks: List[Dict], overrides: List[Dict]) -> bool:
        target = build['targetSchema']
        if self.db.backend != 'postgresql':
            self.set_build(build, 'error', error='CDM materialization supports PostgreSQL only; this biobank runs on {}'.format(self.db.backend))
            return False
        gen = self.build_sql(build)
        if gen is None:
            self.set_build(build, 'error', error='the build has no mapping snapshot (spec); create a new build')
            return False
        try:
            with self.db.ctl().cursor() as cur:
                cur.execute('CREATE SCHEMA IF NOT EXISTS {}'.format(ident(target)))
            # the mapping as it is now, frozen in the build's schema: what the generated SQL joins
            self.api.add_materialization_event(build['id'], 'mapping_download_started', {'schema': target})
            began = time.time()
            gen.load_mapping()
            rows = self.db.value('SELECT count(*) FROM {}.__semantic_mapping'.format(ident(target)))
            self.api.add_materialization_event(build['id'], 'mapping_downloaded', {'rows': rows, 'seconds': round(time.time() - began, 1),
                                                                 'table': '{}.__semantic_mapping'.format(target)})
            with self.db.ctl().cursor() as cur:
                Steps.sync_overrides(cur, target, overrides)
            # one source value mapped to several targets is allowed (each gives its own row); the same mapping written
            # twice only doubles rows: reported, never blocking
            dups, multi = self.db.query(
                'SELECT (SELECT count(*) FROM (SELECT 1 FROM {m} GROUP BY bridge_id, field_name, source_value, mapped_value '
                'HAVING count(*) > 1) a), (SELECT count(*) FROM (SELECT 1 FROM {m} GROUP BY bridge_id, field_name, source_value '
                'HAVING count(DISTINCT mapped_value) > 1) b)'.format(m=ident(target) + '.__semantic_mapping'))[0]
            self.api.report_materialization_check(build['id'], code='mapping_dups', severity='warning', status='pass' if not dups else 'warn',
                                     value=dups, details={'sameMappingTwice': dups, 'sourceValuesWithSeveralTargets': multi})
            manifest = self.manifest(build, overrides, gen)
        except Exception as e:
            cls, msg = classify(e, False)
            if cls in (CONNECTION, RETRY, DISK_FULL):
                if cls == CONNECTION:
                    self.db.reset_ctl()
                if cls == DISK_FULL:
                    msg = 'disk full: free space on the database server, the build starts by itself when there is room ({})'.format(msg)
                logging.warning('materialization: build {} start postponed: {}'.format(build['id'], msg))
                self.api.report_materialization_build(build['id'], error='waiting to start: {}'.format(msg))
                self.last_report['start{}'.format(build['id'])] = time.time()
                return False
            self.set_build(build, 'error', error='start failed: {}'.format(msg))
            return False
        self.api.report_materialization_build(build['id'], status='running', manifest=manifest, error=None)
        build['status'] = 'running'
        self.api.add_materialization_event(build['id'], 'started', {'targetSchema': target, 'tables': len(tasks)})
        return True

    def manifest(self, build: Dict, overrides: List[Dict], gen: BuildSql) -> Dict:
        target = build['targetSchema']
        row = self.db.query('SELECT count(*), md5(string_agg(bridge_id::text || chr(1) || field_name || chr(1) || coalesce(source_value, \'\') '
                            '|| chr(1) || coalesce(mapped_value, \'\'), chr(2) ORDER BY bridge_id, field_name, source_value, mapped_value)) '
                            'FROM {}.__semantic_mapping'.format(ident(target)))[0]
        return {'targetSchema': target, 'idAlgorithm': 'md5-62+1000', 'overrides': len(overrides),
                'mappedTables': len(gen.tables()), 'specHash': gen.spec_hash, 'mappingRows': row[0], 'mappingHash': row[1]}

    def finish_if_done(self, build: Dict, tasks: List[Dict]):
        if any(r.build_id == build['id'] for r in self.runs.values()):
            return
        statuses = [t['status'] for t in tasks]
        if any(s in ('queued', 'running') for s in statuses):
            if any(t['status'] == 'queued' and self.runnable(t, tasks) is None for t in tasks):
                return  # waiting for a retry timer
            if not any(t['status'] == 'queued' and self.runnable(t, tasks) for t in tasks) and 'running' not in statuses:
                failed = [t['tableName'] for t in tasks if t['status'] == 'error']
                self.set_build(build, 'error', error='blocked: {} failed and other tables depend on it'.format(', '.join(failed)))
            return
        if all(s in ('success', 'skipped') for s in statuses):
            if step_enabled(build, 'checks') and build['id'] not in self.fk_checked:
                return self.fk_checks(build, tasks)
            self.report_size(build, force=True)
            self.set_build(build, 'success', error=None)
        elif 'error' in statuses:
            failed = [t['tableName'] for t in tasks if t['status'] == 'error']
            self.set_build(build, 'error', error='failed tables: {}'.format(', '.join(failed)))

    def fk_checks(self, build: Dict, tasks: List[Dict]):
        """Once every table is built: rows whose CDM foreign key points at nothing. Re-run from scratch on any failure."""
        bid = build['id']
        holder = self.fk_results.get(bid)
        thread = self.fk_runs.get(bid)
        if thread is None:
            holder = SimpleHolder()
            self.fk_results[bid] = holder
            thread = threading.Thread(target=Steps.run_fk_checks, args=(self.db, self.api, build, tasks, holder),
                                      name='cdmm_b{}_fkchecks'.format(bid), daemon=True)
            self.fk_runs[bid] = thread
            thread.start()
            self.api.add_materialization_event(bid, 'fk_checks_started', {'foreignKeys': len(Steps.foreign_keys(build, tasks))})
            return
        if thread.is_alive():
            return
        self.fk_runs.pop(bid, None)
        self.fk_results.pop(bid, None)
        if holder.error is not None:
            self.api.add_materialization_event(bid, 'fk_checks_failed', {'error': _msg(holder.error), 'retry': True})
            return   # started again on the next poll
        self.fk_checked.add(bid)
        self.api.add_materialization_event(bid, 'fk_checks_done', None)
        self.finish_if_done(build, tasks)

    def promote(self, build: Dict, tasks: List[Dict]):
        if self.too_soon('promote{}'.format(build['id']), 60) and build['status'] == 'promoting':
            return
        if build['status'] != 'promoting':
            self.set_build(build, 'promoting')
        facade, target, gen = build['facadeSchema'], build['targetSchema'], self.build_sql(build)
        done = {t['tableName'] for t in tasks if t['status'] == 'success'}
        # built tables are read from the build; the rest (the vocabulary, skipped tables) through their generated SQL
        mapped = set(gen.tables()) if gen else set()
        names = sorted(done | mapped)
        try:
            conn = self.db.connect('cdmm_b{}_promote'.format(build['id']))
            try:
                conn.autocommit = False
                with conn.cursor() as cur:
                    cur.execute("SET lock_timeout = '30s'")
                    cur.execute('CREATE SCHEMA IF NOT EXISTS {}'.format(ident(facade)))
                    for name in names:
                        src = 'SELECT * FROM {}.{}'.format(ident(target), ident(name)) if name in done else gen.sql(name)
                        dst = ident(facade) + '.' + ident(name)
                        cur.execute('SAVEPOINT v')
                        replace_view(cur.execute, dst, src, undo=lambda: cur.execute('ROLLBACK TO SAVEPOINT v'))
                    cur.execute('COMMENT ON SCHEMA {} IS {}'.format(ident(facade), literal('cdmm: build {} ({})'.format(build['id'], target))))
                conn.commit()
            finally:
                conn.close()
        except Exception as e:
            self.api.add_materialization_event(build['id'], 'promote_failed', {'error': _msg(e)})
            self.api.report_materialization_build(build['id'], error='promote failed (retrying every minute): {}'.format(_msg(e)))
            return
        self.api.report_materialization_build(build['id'], status='promoted', error=None)
        self.api.add_materialization_event(build['id'], 'promoted', {'facadeSchema': facade, 'materialized': sorted(done), 'relations': len(names)})

    def delete(self, build: Dict, tasks: List[Dict]):
        if build['status'] != 'deleting':
            self.set_build(build, 'deleting')
        mine = [r for r in self.runs.values() if r.build_id == build['id']]
        for r in mine:
            self.cancel(r, 'build_stop')
        if self.too_soon('delete{}'.format(build['id']), 30):
            return
        try:
            live = self.db.backends(Steps.build_prefix(build['id']))
            if live:
                self.db.cancel(list(live), terminate=True)
                return
            target = build['targetSchema']
            if self.db.schema_exists(target):
                tables = [r[0] for r in self.db.query(
                    "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relkind = 'r'",
                    (target,))]
                with self.db.ctl().cursor() as cur:
                    for t in tables:
                        cur.execute('DROP TABLE IF EXISTS {}.{}'.format(ident(target), ident(t)))   # no CASCADE: never drop others' views
                    cur.execute('DROP SCHEMA {}'.format(ident(target)))
        except Exception as e:
            if classify(e, False)[0] == CONNECTION:
                self.db.reset_ctl()
                return
            self.api.report_materialization_build(build['id'], error='delete failed (retrying): {}'.format(_msg(e)))
            return
        for r in mine:
            self.runs.pop(r.task_id, None)
        self.api.report_materialization_build(build['id'], status='deleted', sizeBytes=0, error=None)

    # ---- tasks ----------------------------------------------------------------------------------

    def task_desire(self, build: Dict, tasks: List[Dict], task: Dict):
        desire, run = task['desiredState'], self.runs.get(task['id'])
        if run and not run.detached:
            self.cancel(run, desire)
            return  # handled when the cancelled run comes back
        if run and run.detached:
            self.cancel(run, desire)
            return  # handled when its backend is gone (watch_detached)
        if desire == 'stop':
            self.set_task(task, status='stopped', consumeDesired=True, note=None)
        elif desire == 'skip':
            self.set_task(task, status='skipped', consumeDesired=True, note=None)
        elif desire == 'restart':
            self.requeue(build, task, task.get('restartFromStep') or 'build', 'restart', consume=True)
            # a person asked to redo a table: a finished or failed build goes back to work
            if build['status'] in ('error', 'success') and build['desiredState'] == 'run':
                self.set_build(build, 'running', error=None)

    def requeue(self, build: Dict, task: Dict, step: str, why: str, consume: bool = False):
        attempt = int(task['attempt']) + 1
        self.retry_at.pop(task['id'], None)
        self.fk_checked.discard(build['id'])   # a table changes: foreign keys are checked again at the end
        for s in Steps.STEPS:
            self.retries.pop((task['id'], s), None)
        self.set_task(task, status='queued', currentStep=step, attempt=attempt, error=None, note=None,
                      backendAppName=None, consumeDesired=consume)
        self.api.add_materialization_event(build['id'], 'task_requeued', {'table': task['tableName'], 'step': step, 'why': why}, task['id'])

    def runnable(self, task: Dict, tasks: List[Dict]) -> Optional[bool]:
        """True: can start now; False: waits for a dependency; None: waits for a retry timer."""
        if time.time() < self.retry_at.get(task['id'], 0):
            return None
        by_name = {t['tableName']: t for t in tasks}
        return all(by_name.get(d) is None or by_name[d]['status'] in ('success', 'skipped') for d in task.get('dependsOn') or [])

    def schedule(self, build: Dict, tasks: List[Dict]):
        threads = threads_of(build)
        busy = sum(1 for r in self.runs.values() if r.build_id == build['id'])
        for task in sorted(tasks, key=lambda t: (t['queuePosition'], t['id'])):
            if busy >= threads:
                return
            if task['status'] != 'queued' or task['id'] in self.runs or task.get('desiredState') or not self.runnable(task, tasks):
                continue
            busy += 1
            self.launch(build, task, task['currentStep'], int(task['attempt']))

    def launch(self, build: Dict, task: Dict, step: str, attempt: int):
        if not step_enabled(build, step):
            nxt = next_enabled_step(build, step)
            if nxt is None:
                self.set_task(task, status='success', backendAppName=None, note='steps after {} are switched off'.format(step))
                return
            step = nxt
        run = Run(build['id'], task, step, attempt)
        ctx = Steps.StepContext(self.db, self.api, build, task, step, attempt, self.build_sql(build))
        run.thread = threading.Thread(target=Steps.run_in_thread, args=(ctx, run), name=run.app_name, daemon=True)
        self.runs[task['id']] = run
        self.set_task(task, status='running', currentStep=step, attempt=attempt, backendAppName=run.app_name, note=None, error=None)
        self.api.report_materialization_step(task['id'], step=step, attempt=attempt, status='running')
        run.thread.start()

    def collect(self, build: Dict, tasks: List[Dict]):
        by_id = {t['id']: t for t in tasks}
        for run in [r for r in self.runs.values() if r.build_id == build['id']]:
            task = by_id.get(run.task_id)
            if task is None:
                self.runs.pop(run.task_id, None)
                continue
            if run.detached:
                self.watch_detached(build, task, run)
            elif run.finished():
                self.runs.pop(run.task_id, None)
                self.outcome(build, tasks, task, run)

    def outcome(self, build: Dict, tasks: List[Dict], task: Dict, run: Run):
        if run.error is None and run.result:
            return self.step_done(build, tasks, task, run, run.result)
        e = run.error
        if isinstance(e, Steps.StepFatal):
            return self.fail(build, task, run, str(e))
        cls, msg = classify(e, run.cancel_reason is not None)
        if cls == STOPPED or run.cancel_reason:
            return self.cancelled(build, tasks, task, run, msg)
        if cls == CONNECTION:
            # the client lost the server; the backend may still run and commit: watch it from the server side
            self.api.add_materialization_event(build['id'], 'connection_lost', {'table': task['tableName'], 'step': run.step, 'error': msg}, task['id'])
            run.detached = True
            run.thread = None
            self.runs[task['id']] = run
            self.set_task(task, note='connection lost: watching the server-side backend')
            return
        if cls == DISK_FULL:
            self.fail(build, task, run, msg)
            self.set_build(build, 'error', error='disk full: free space on the database server, then retry the failed tables')
            return
        if cls == RETRY:
            return self.retry(build, task, run, msg)
        return self.fail(build, task, run, msg)

    def step_done(self, build: Dict, tasks: List[Dict], task: Dict, run: Run, result: Dict):
        if result.get('status') == 'restart':
            self.api.report_materialization_step(task['id'], step=run.step, attempt=run.attempt, status='restart', details=result.get('details'))
            n = self.collision_rounds.get(task['id'], 0) + 1
            self.collision_rounds[task['id']] = n
            if n > 3:   # reserved ids did not remove the duplicates: something else produces them
                return self.fail(build, task, run, 'hash collisions remain after {} rounds of reserved ids'.format(n - 1))
            self.requeue(build, task, result['fromStep'], 'hash collision: reserved ids assigned')
            # every other table carrying that id column must take the reserved ids too, or foreign keys break
            column = result.get('column')
            for t in tasks:
                if t['id'] == task['id'] or t['status'] not in ('success', 'running', 'error', 'stopped'):
                    continue
                # tables not built yet will take the reserved ids anyway
                if column in [c for c, _ in self.db.columns(build['targetSchema'], t['tableName'])]:
                    r = self.runs.get(t['id'])
                    if r:
                        self.cancel(r, 'restart')
                    self.requeue(build, t, 'build', 'reserved ids for {}'.format(column))
            return
        self.api.report_materialization_step(task['id'], step=run.step, attempt=run.attempt, status='success',
                                rowsCount=result.get('rows'), details=result.get('details'))
        fields = {}
        if result.get('rows') is not None:
            fields['rowsCount'] = result['rows']
        nxt = next_enabled_step(build, run.step)
        try:
            fields['sizeBytes'] = self.db.relation_size(build['targetSchema'], task['tableName'])
        except Exception:
            pass
        if nxt is None:
            self.set_task(task, status='success', backendAppName=None, note=None, **fields)
            self.api.add_materialization_event(build['id'], 'task_done', {'table': task['tableName'], 'rows': task.get('rowsCount')}, task['id'])
            return
        self.set_task(task, **fields)
        if build['desiredState'] != 'run':
            self.set_task(task, status='stopped', currentStep=nxt, backendAppName=None, note='stopped before {}'.format(nxt))
            return
        self.launch(build, task, nxt, run.attempt)

    def cancelled(self, build: Dict, tasks: List[Dict], task: Dict, run: Run, msg: str):
        why = run.cancel_reason or 'external'
        self.api.report_materialization_step(task['id'], step=run.step, attempt=run.attempt, status='stopped', error=msg)
        if why == 'external':
            return self.retry(build, task, run, msg)
        desire = task.get('desiredState')
        if desire == 'skip':
            self.set_task(task, status='skipped', consumeDesired=True, backendAppName=None, note=None)
        elif desire == 'restart':
            self.requeue(build, task, task.get('restartFromStep') or 'build', 'restart', consume=True)
        elif why == 'restart':
            pass  # already requeued by a collision on the table it depends on
        else:
            self.set_task(task, status='stopped', consumeDesired=desire == 'stop', backendAppName=None, note='stopped at {}'.format(run.step))

    def retry(self, build: Dict, task: Dict, run: Run, msg: str):
        key = (task['id'], run.step)
        used = self.retries.get(key, 0)
        self.api.report_materialization_step(task['id'], step=run.step, attempt=run.attempt, status='error', error=msg)
        if used >= int(self.cfg['max_retries']):
            return self.fail(build, task, run, '{} (gave up after {} retries)'.format(msg, used))
        self.retries[key] = used + 1
        backoff = self.cfg['retry_backoff'][min(used, len(self.cfg['retry_backoff']) - 1)]
        self.retry_at[task['id']] = time.time() + backoff
        self.set_task(task, status='queued', attempt=run.attempt + 1, backendAppName=None, error=msg,
                      note='retry {} of {} in {}s: {}'.format(used + 1, self.cfg['max_retries'], backoff, msg[:200]))
        self.api.add_materialization_event(build['id'], 'retry', {'table': task['tableName'], 'step': run.step, 'error': msg, 'inSeconds': backoff}, task['id'])

    def fail(self, build: Dict, task: Dict, run: Run, msg: str):
        self.api.report_materialization_step(task['id'], step=run.step, attempt=run.attempt, status='error', error=msg)
        self.set_task(task, status='error', error=msg, backendAppName=None, note=None)
        self.api.add_materialization_event(build['id'], 'task_failed', {'table': task['tableName'], 'step': run.step, 'error': msg}, task['id'])

    def cancel(self, run: Run, reason: str):
        if run.cancel_reason is None:
            run.cancel_reason = reason
        try:
            self.db.cancel([run.app_name])
        except Exception as e:
            logging.warning('materialization: cannot cancel {} yet: {}'.format(run.app_name, e))

    # ---- lost clients and restarts --------------------------------------------------------------

    def recover(self, build: Dict, tasks: List[Dict]):
        """Tasks the platform thinks are running but this process does not run (it restarted)."""
        for task in tasks:
            if task['status'] != 'running' or task['id'] in self.runs:
                continue
            run = Run(build['id'], task, task['currentStep'], int(task['attempt']), detached=True)
            self.runs[task['id']] = run
            self.api.add_materialization_event(build['id'], 'recovered', {'table': task['tableName'], 'step': run.step}, task['id'])
            self.watch_detached(build, task, run)

    def watch_detached(self, build: Dict, task: Dict, run: Run):
        try:
            live = self.db.backends(run.app_name)
        except Exception as e:
            self.db.reset_ctl()
            self.set_task(task, note='database unreachable, waiting: {}'.format(_msg(e)[:200]))
            return
        if run.app_name in live:
            b = live[run.app_name]
            self.set_task(task, note='client lost; backend {} still running ({}, {})'.format(b['pid'], b['wait'] or b['state'], b['running_for']),
                          throttle=True)
            return
        self.runs.pop(task['id'], None)
        if run.cancel_reason:
            return self.cancelled(build, build['_tasks'], task, run, 'cancelled while the client was away')
        try:
            done = Steps.verify(self.db, build, task, run.step, run.attempt)
        except Exception as e:
            self.runs[task['id']] = run   # cannot tell yet: keep watching
            self.db.reset_ctl()
            self.set_task(task, note='database unreachable, waiting: {}'.format(_msg(e)[:200]))
            return
        if done:
            self.api.add_materialization_event(build['id'], 'orphan_committed', {'table': task['tableName'], 'step': run.step}, task['id'])
            rows = None
            if run.step == 'build':
                try:
                    rows = self.db.reltuples(build['targetSchema'], task['tableName'])
                except Exception:
                    pass
            self.step_done(build, build['_tasks'], task, run, {'status': 'success', 'rows': rows, 'details': {'recovered': True}})
        else:
            # the backend died without finishing: not a fault of the step, do not spend a retry on it
            self.api.report_materialization_step(task['id'], step=run.step, attempt=run.attempt, status='error', error='backend lost before commit')
            self.set_task(task, status='queued', attempt=run.attempt + 1, backendAppName=None,
                          note='backend lost before commit, running {} again'.format(run.step))

    # ---- reporting ------------------------------------------------------------------------------

    def heartbeat(self, build: Dict, tasks: List[Dict]):
        if self.too_soon('hb{}'.format(build['id']), self.cfg['report_interval']):
            return
        try:
            live = self.db.backends(Steps.build_prefix(build['id']))
        except Exception:
            self.db.reset_ctl()
            return
        by_id = {t['id']: t for t in tasks}
        for r in self.runs.values():
            if r.build_id == build['id'] and not r.detached and r.app_name in live and r.task_id in by_id:
                b = live[r.app_name]
                self.set_task(by_id[r.task_id], note='{}: {} for {}'.format(r.step, b['wait'] or b['state'], b['running_for']))
        self.report_size(build)

    def report_size(self, build: Dict, force: bool = False):
        if not force and self.too_soon('size{}'.format(build['id']), 60):
            return
        try:
            fields = {'sizeBytes': self.db.schema_size(build['targetSchema']), 'serverSettings': self.db.server_settings()}
            if self.disk_privilege is not False:
                space = self.db.disk_space()
                self.disk_privilege = space is not None
                if space:
                    fields['diskFreeBytes'], fields['diskTotalBytes'] = space
            self.api.report_materialization_build(build['id'], **fields)
        except Exception as e:
            logging.debug('materialization: size report failed: {}'.format(e))

    def set_build(self, build: Dict, status: str, **fields):
        if build['status'] == status and not fields:
            return
        self.api.report_materialization_build(build['id'], status=status, **fields)
        build['status'] = status

    def set_task(self, task: Dict, throttle: bool = False, **fields):
        if throttle and self.too_soon('note{}'.format(task['id']), self.cfg['report_interval']):
            return
        self.api.report_materialization_task(task['id'], **fields)
        for k in ('status', 'currentStep', 'attempt', 'rowsCount'):
            if k in fields:
                task[k] = fields[k]
        if fields.get('consumeDesired'):
            task['desiredState'] = None

    def too_soon(self, key: str, seconds: float) -> bool:
        now = time.time()
        if now - self.last_report.get(key, 0) < seconds:
            return True
        self.last_report[key] = now
        return False


class SimpleHolder:
    result = None
    error = None


def threads_of(build: Dict) -> int:
    s = build.get('settings') or {}
    return max(1, int(s.get('threads') or (int(s.get('heavySlots', 2)) + int(s.get('lightSlots', 2)))))


def step_enabled(build: Dict, step: str) -> bool:
    return step == 'build' or bool(((build.get('settings') or {}).get('steps') or {}).get(step, True))


def next_enabled_step(build: Dict, step: str) -> Optional[str]:
    nxt = Steps.next_step(step)
    while nxt is not None and not step_enabled(build, nxt):
        nxt = Steps.next_step(nxt)
    return nxt


def _msg(e: BaseException) -> str:
    return classify(e, False)[1]


class SupervisorProcess(multiprocessing.Process):
    """Started and kept alive by main.py."""

    def __init__(self, config: Dict, configuration: Configuration):
        super().__init__(name='cdm-materialization', daemon=True)
        self.config = config
        self.configuration = configuration   # TCP keepalive and host from ConsoleApplicationManager

    def run(self):
        Supervisor(self.config, self.configuration).loop()


def enabled(config: Dict) -> bool:
    return bool(config['materialization']['enabled'])
