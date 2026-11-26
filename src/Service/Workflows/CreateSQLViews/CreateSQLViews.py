import csv
import logging
from typing import Callable, List, Dict, Optional, Set

from src.Message.StartCreateSQLViewsWorkflow import StartCreateSQLViewsWorkflow
from src.Service.SqlBuilder import get_field_type
from src.Service.Workflows.WorkflowBase import WorkflowBase
from src.Api import Api
from src.Message.partial.CohortDefinition import CohortDefinition
from src.Service.UCDMResolver import UCDMResolver
from src.UCDM.DataSchema import DataSchema, VariableMapper, escape_string
from src.Service.ApiLogger import ApiLogger
from src.Service.HashId import hash_id_sql

KEYS_VIEW_PREFIX = '__unison_keys_'


class CreateSQLViews(WorkflowBase):
    resolver: UCDMResolver
    api: Api

    def execute(self, message: StartCreateSQLViewsWorkflow, api: Api):
        views_schema: str = message.schema

        api_logger = ApiLogger(self.api)
        if isinstance(message.queries, List) and len(message.queries) == 0:
            api_logger.write(message.id, "No queries provided")
            return
        length = len(message.queries.items())
        step = 0
        cdm_id = message.cdm_id

        self.schema.execute_sql("create schema if not exists {}".format(views_schema))
        self.create_id_override_table(self.schema, views_schema)
        self.fill_semantic_mapping_table(self.schema, cdm_id, views_schema)

        for table_name, val in message.queries.items():
            try:
                api_logger.write(message.id, "Start exporting {}".format(table_name))
                step += 1
                sql = self.table_sql(message, table_name, val)
                keys_sql = self.table_sql(message, table_name, val, keys=True)

                self.replace_view(views_schema, table_name, sql)
                # natural keys behind the hashed ids: read only to tell a hash collision from a duplicate key
                self.schema.execute_sql('DROP VIEW IF EXISTS {}.{}{}'.format(views_schema, KEYS_VIEW_PREFIX, table_name))
                if keys_sql:
                    self.schema.execute_sql('CREATE VIEW {}.{}{} AS {}'.format(views_schema, KEYS_VIEW_PREFIX, table_name, keys_sql))
                logging.debug("View for table {} created".format(table_name))

            except Exception as e:
                logging.debug("Can't create view for table {}".format(table_name))
                api_logger.write(message.id, "ERROR: Can't create view for table {}, sending error {}".format(
                    table_name,
                    ','.join(e.args)
                ))
                self.send_notification_to_api(message.id, length, step, 'error')
                raise e

    def table_sql(self, message: StartCreateSQLViewsWorkflow, table_name: str, val: Dict[str, any], keys: bool = False) -> Optional[str]:
        """
        SELECT of one OMOP table from its mapping query (val = message.queries[table_name]), reading the mapping
        tables of message.schema. keys=True: the same rows with the natural key behind each hashed id, or None
        when the table has no hashed ids. Used for SQL views and, without views, by CDM materialization.
        """
        key_fields = self.get_key_fields(message, val)
        if keys and not key_fields:
            return None
        if val.get('bridgeQueries'):
            return self.build_bridge_union_sql(message, table_name, val, key_fields if keys else None)
        query = CohortDefinition(val['query'])
        # every row: the cohort-preview LIMIT must not cap a full table (the bridge-union path clears it too)
        query.limit = None
        sql_source = self.get_sql_final(query, False)
        return self.build_view_sql(message, table_name, val['fieldsMap'], val['bridgeIds'], sql_source,
                                   key_fields=key_fields if keys else None)

    def build_view_sql(
            self,
            message: StartCreateSQLViewsWorkflow,
            table_name: str,
            fields_map: Dict[str, Dict[str, any]],
            bridge_ids: List[int],
            sql_source: str,
            column=lambda var_name: '"{}"'.format(escape_string(var_name)),
            bridge_ref: str = '"c.__bridge_id"',
            key_fields: Optional[Set[str]] = None,
    ) -> str:
        """
        key_fields=None: the OMOP view. key_fields={var names}: the same rows, but only those id fields,
        each with its natural key string next to it (the keys view).
        """
        sql = "WITH __unison_source AS ({})\n\n".format(sql_source)
        sql += 'SELECT\n'
        joins: List[JoinDefinition] = []
        serial_joins: List[JoinDefinition] = []
        select: List[str] = []
        where_filters: List[str] = []
        index = 0
        for var_name, field in fields_map.items():
            index += 1
            field_name = field['name']
            is_required = field['isRequired']
            data_type = get_field_type(field['type'])
            col = column(var_name)
            strategies = self.get_strategies(message, var_name, bridge_ids)

            for strategy_name, strategy in strategies.items():
                if strategy_name == 'conceptId':
                    alias = "__unison_concept_" + str(index)
                    bridge_ids_sql = ', '.join([str(bid) for bid in strategy.bridge_ids])
                    # Use LEFT JOIN when multiple strategies exist: rows from plain/none/serial
                    # bridges have no entry in __semantic_mapping and would be dropped by INNER JOIN
                    use_inner = is_required and len(strategies) == 1
                    joins.append(JoinDefinition(
                        "{}.__semantic_mapping".format(message.schema),
                        alias,
                        '{a}.bridge_id={bridge} AND {a}.field_name=\'{field}\' AND {a}.source_value={col} AND {bridge}::bigint IN ({bridge_ids})'.format(
                            field=escape_string(table_name + "." + field_name),
                            a=escape_string(alias),
                            col=col,
                            bridge=bridge_ref,
                            bridge_ids=bridge_ids_sql,
                        ),
                        use_inner
                    ))
                    # LEFT JOIN is used for mixed strategies, but is_required semantics
                    # must still filter unmapped conceptId rows
                    if is_required and not use_inner:
                        where_filters.append(
                            '({bridge}::bigint NOT IN ({bridge_ids}) OR {a}.mapped_value IS NOT NULL)'.format(
                                bridge=bridge_ref,
                                bridge_ids=bridge_ids_sql,
                                a=alias,
                            )
                        )
                    strategy.select = '{a}.mapped_value'.format(
                        field_name=escape_string(field_name),
                        var=escape_string(var_name),
                        a=alias
                    )
                elif strategy_name == 'none':
                    strategy.select = col
                else:
                    # id = hash of the natural key (parallel-safe, deterministic). convertStringToInt: the value.
                    # serial (a new id per row, like the row_number() it replaces): the bridge, the whole source row and
                    # the mapped concepts (one source row gives several rows when a value maps to several concepts);
                    # the concepts are known only after the loop, so the key is a placeholder filled in below
                    # cut-corner: rows identical in source and concepts share an id (content_dups flags them) — upgrade:
                    # a __row_id assigned at load
                    alias = 'ov_{}_{}'.format(index, len(joins) + len(serial_joins))
                    strategy.key = '{}::text'.format(col) if strategy_name != 'serial' else SERIAL_KEY
                    # keyed by column, not table.column: person_id is one id space in every table,
                    # so a reserved id given to a key must replace its hash everywhere the key appears
                    (joins if strategy_name != 'serial' else serial_joins).append(JoinDefinition(
                        inner=False,
                        tbl='{}.__id_override'.format(message.schema),
                        alias=alias,
                        on="{a}.field_name = '{f}' AND {a}.str = {key}".format(
                            a=alias, f=escape_string(field_name), key=strategy.key),
                    ))
                    strategy.select = hash_id_sql(strategy.key, alias)
            if key_fields is not None:
                if var_name in key_fields:
                    select.append(self.by_bridge(strategies, bridge_ref, 'text', lambda st: st.key or 'NULL')
                                  + ' AS "{}__key"'.format(field_name))
                    select.append(self.by_bridge(strategies, bridge_ref, data_type, lambda st: st.select) + ' AS ' + field_name)
                continue
            select.append(self.by_bridge(strategies, bridge_ref, data_type, lambda st: st.select) + ' AS ' + field_name)

        sql += ',\n\t'.join(select) + '\n'
        sql += 'FROM __unison_source\n'
        # serial keys read the concept joins, so their override joins come after them
        for join in joins + serial_joins:
            if not join.inner:
                sql += 'LEFT '
            sql += 'JOIN {} AS {} ON {}\n'.format(join.tbl, join.alias, join.on)
        if where_filters:
            sql += 'WHERE ' + ' AND '.join(where_filters) + '\n'

        concepts = ''.join(" || '-' || coalesce({}.mapped_value::text, '')".format(j.alias)
                           for j in joins if j.alias.startswith('__unison_concept_'))
        return sql.replace(SERIAL_KEY, "({}::text || '-' || md5(__unison_source::text){})".format(bridge_ref, concepts))

    @staticmethod
    def by_bridge(strategies: Dict[str, 'Strategy'], bridge_ref: str, data_type: str, expr) -> str:
        """One field's expression: the strategy's own when there is one, a CASE by bridge when several."""
        if len(strategies) == 0:
            return 'NULL::{}'.format(data_type)
        if len(strategies) == 1:
            return '({})::{}'.format(expr(next(iter(strategies.values()))), data_type)
        s = '(CASE\n'
        for name, strategy in strategies.items():
            s += ' WHEN {bridge} IN ({ids}) THEN ({s})::{data_type}\n'.format(
                bridge=bridge_ref,
                ids=', '.join([str(val) for val in strategy.bridge_ids]),
                s=expr(strategy),
                data_type=data_type,
            )
        return s + 'END)::{}'.format(data_type)

    def get_strategies(self, message: StartCreateSQLViewsWorkflow, var_name: str, bridge_ids: List[int]) -> Dict[str, 'Strategy']:
        strategies: Dict[str, Strategy] = {}
        for bridge_id, var_settings in message.automation_strategies_map.items():
            if not var_name in var_settings or not int(bridge_id) in bridge_ids:
                continue
            setting: Dict[str, str] = var_settings[var_name]

            strategy_name: str = 'conceptId' if setting['valueMappingType'] == 'conceptId' else setting['automationStrategy']
            if not strategy_name in strategies:
                strategies[strategy_name] = Strategy(strategy_name)
            strategies[strategy_name].bridge_ids.append(bridge_id)
        return strategies

    def get_key_fields(self, message: StartCreateSQLViewsWorkflow, val: Dict[str, any]) -> Set[str]:
        """Var names whose values are hashed ids in at least one bridge of the table."""
        return {
            var_name for var_name in val['fieldsMap']
            if set(self.get_strategies(message, var_name, val['bridgeIds']).keys()) - {'conceptId', 'none'}
        }

    def build_bridge_union_sql(
            self,
            message: StartCreateSQLViewsWorkflow,
            table_name: str,
            val: Dict[str, any],
            key_fields: Optional[Set[str]] = None,
    ) -> str:
        """
        Same rows as build_view_sql over the multi-bridge source, but UNION ALL is on top:
        each bridge is a plain query with its own constant strategies (no CASE by bridge, no union subquery to join).
        DISTINCT per bridge equals the global one, as rows of different bridges never coincide (__bridge_id differs).
        Source CTEs are shared by all bridges and declared once on top, so they are not evaluated per bridge.
        """
        branches: List[str] = []
        ctes: Dict[str, str] = {}
        for bridge_query in val['bridgeQueries']:
            bridge_id = int(bridge_query['bridgeId'])
            query = CohortDefinition(bridge_query['query'])
            query.limit = None
            sql_source, query_ctes = self.schema.build_cohort_definition_sql_query_internal(
                VariableMapper(query.fields),
                query,
                False,
            )
            ctes.update(query_ctes)
            branches.append('(\n{}\n)'.format(self.build_view_sql(
                message,
                table_name,
                val['fieldsMap'],
                [bridge_id],
                self.schema.transform_sql_to_specific_database(sql_source),
                column=lambda var_name: '"{}"'.format(escape_string(var_name.split('.', 1)[-1])),
                bridge_ref=str(bridge_id),
                key_fields=key_fields,
            )))
        sql = '\nUNION ALL\n'.join(branches)

        cte_sql = self.schema.get_cte_sql(ctes)
        return '{}\n{}'.format(cte_sql, sql) if cte_sql else sql

    def create_semantic_mapping_table(self, schema: DataSchema, cdm_id: int, views_schema: str):
        logging.info("Creating table for semantic mappings")
        sql = "CREATE TABLE IF NOT EXISTS {schema}.__semantic_mapping (\n".format(schema=views_schema)
        sql += " bridge_id bigint not null,"
        sql += " field_name varchar(64) not null,"
        sql += " source_value varchar(1024),"
        sql += " mapped_value varchar(1024)"
        sql += ")"

        schema.execute_sql(sql)
        sql = "CREATE INDEX IF NOT EXISTS __semantic_mapping_uniq on {schema}.__semantic_mapping (bridge_id, field_name, source_value)".format(schema=views_schema)
        schema.execute_sql(sql)

    def replace_view(self, views_schema: str, table_name: str, sql: str):
        replace_view(self.schema.execute_sql, '{}.{}'.format(views_schema, table_name), sql)

    def create_id_override_table(self, schema: DataSchema, views_schema: str):
        """Reserved ids for natural keys whose hashes collided; filled by CDM materialization from the platform."""
        schema.execute_sql(
            'CREATE TABLE IF NOT EXISTS {}.__id_override (field_name varchar(130) NOT NULL, str text NOT NULL, '
            'id bigint NOT NULL, PRIMARY KEY (field_name, str))'.format(views_schema)
        )

    def fill_semantic_mapping_table(self, schema: DataSchema, cdm_id: int, views_schema: str):
        self.create_semantic_mapping_table(schema, cdm_id, views_schema)
        response = self.api.export_mapping(cdm_id)
        with open(response.name, newline='') as csvfile:
            reader = csv.reader(csvfile, delimiter=',', quotechar='"')
            header = next(reader)

            schema.execute_sql("BEGIN TRANSACTION;")

            schema.execute_sql("TRUNCATE TABLE {}.__semantic_mapping".format(views_schema))
            to_insert = []
            for line in reader:
                row = dict(zip(header, line))
                if row['exportValue'] == '':
                    # Skip not mapped values
                    continue

                to_insert.append({
                    "bridge_id": row['unisonBridgeId'],
                    "field_name": row['fieldName'],
                    "source_value": row['sourceCode'],
                    "mapped_value": row['exportValue'],
                })
                if len(to_insert) >= 1000:
                    self.insert_into_samantic(to_insert, schema, views_schema)
                    to_insert = []
            if len(to_insert) > 0:
                self.insert_into_samantic(to_insert, schema, views_schema)

            schema.execute_sql("COMMIT")

    def insert_into_samantic(self, to_insert: List[Dict[str, str]], schema: DataSchema, views_schema: str) -> None:
        logging.debug("inserting next {} rows into {}.__semantic_mapping".format(len(to_insert), views_schema))
        sql = (
            "INSERT INTO {}.__semantic_mapping "
            "VALUES (:bridge_id, :field_name, :source_value, :mapped_value)".format(views_schema)
        )
        schema.execute_sql_params(sql, to_insert)



    def send_notification_to_api(self, id: int, length: int, step: int, state: str):
        percent = int(round(step / length * 100, 0))
        self.api.set_job_state(run_id=str(id), state=state, percent=percent, path='')


SERIAL_KEY = '__unison_serial_key__'


class JoinDefinition:
    tbl: str
    alias: str
    on: str
    inner: bool
    def __init__(self, tbl: str, alias: str, on: str, inner: False):
        self.tbl = tbl
        self.alias = alias
        self.on = on
        self.inner = inner


class Strategy:
    name: str
    bridge_ids: List[int]
    select: str
    key: Optional[str]
    def __init__(self, name: str):
        self.name = name
        self.bridge_ids = []
        self.key = None


def replace_view(execute: Callable[[str], None], name: str, sql: str, undo: Callable[[], None] = lambda: None):
    """
    CREATE OR REPLACE keeps the views that read this one (the materialization facade, users' own views);
    only a changed column list needs DROP + CREATE, which fails while such views exist.
    undo: inside a transaction, what makes it usable again after the failed statement (ROLLBACK TO SAVEPOINT).
    """
    try:
        execute('CREATE OR REPLACE VIEW {} AS {}'.format(name, sql))
    except Exception as e:
        logging.info('View {} cannot be replaced in place ({}), recreating it'.format(name, (str(e).strip() or type(e).__name__).splitlines()[0]))
        undo()
        execute('DROP VIEW IF EXISTS {}'.format(name))
        execute('CREATE VIEW {} AS {}'.format(name, sql))
