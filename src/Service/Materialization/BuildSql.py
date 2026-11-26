"""
SQL of the OMOP tables of a build, generated from the mapping snapshot frozen in the build (its "spec") by the same
code that generates SQL views - but the result is never stored as a view: steps select from it directly. The mapping
tables it reads (__semantic_mapping, __id_override) live in the build's own schema, loaded when the build starts.
"""
import hashlib
import json
from types import SimpleNamespace
from typing import Dict, List, Optional

from src.Api import Api
from src.Message.StartCreateSQLViewsWorkflow import StartCreateSQLViewsWorkflow
from src.Service.Workflows.CreateSQLViews.CreateSQLViews import CreateSQLViews
from src.UCDM.DataSchema import DataSchema


class BuildSql:
    def __init__(self, config: Dict, build: Dict, spec: Dict, api: Api):
        db = config['phenotypic_db']
        self.schema = DataSchema(db['dsn'], db['min_count'], db['materialization_view_prefix'])
        self.generator = CreateSQLViews(api, None, self.schema)
        self.message = StartCreateSQLViewsWorkflow(SimpleNamespace(id=0, data=dict(spec, schema=build['targetSchema'])))
        self.spec_hash = hashlib.md5(json.dumps(spec, sort_keys=True).encode()).hexdigest()
        self._cache: Dict[tuple, Optional[str]] = {}

    def close(self):
        conn = self.schema.schema.engine   # an SQLAlchemy Connection (UCDM/Schema/Postgres.py)
        conn.close()
        conn.engine.dispose()

    def tables(self) -> List[str]:
        return list((self.message.queries or {}).keys())

    def sql(self, table: str, keys: bool = False) -> Optional[str]:
        """SELECT of the table (None if it has no mapping); keys=True: natural keys behind its hashed ids."""
        if table not in (self.message.queries or {}):
            return None
        if (table, keys) not in self._cache:
            self._cache[(table, keys)] = self.generator.table_sql(self.message, table, self.message.queries[table], keys)
        return self._cache[(table, keys)]

    def load_mapping(self):
        """Snapshot of the semantic mapping into the build's schema, and the reserved-id table next to it."""
        target = self.message.schema
        self.generator.create_id_override_table(self.schema, target)
        self.generator.fill_semantic_mapping_table(self.schema, self.message.cdm_id, target)
