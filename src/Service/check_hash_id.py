"""
Cross-language check of HashId: ids computed in Python (CSV export) must equal the SQL ones (views, builds).
    python -m src.Service.check_hash_id [sqlalchemy-dsn]    (default: phenotypic_db.dsn of config.yaml)
Exits 1 on any mismatch.
"""
import sys
from datetime import date
from decimal import Decimal

from sqlalchemy import create_engine, text

from src.Service.ConfigurationLoader import ConfigurationLoader
from src.Service.HashId import hash_id, hash_id_expr, pg_text

# (value as the driver returns it, its PostgreSQL type)
SAMPLES = [
    (0, 'bigint'), (1, 'int'), (-7, 'int'), (2 ** 40, 'bigint'),
    ('abc', 'text'), ('', 'text'), ("it's", 'varchar'), ('Ünïcødé ✓ 日本 😀', 'text'), ('5-p0001', 'text'),
    (True, 'boolean'), (False, 'boolean'),
    (1.0, 'float8'), (0.1, 'float8'), (-0.0, 'float8'), (123456.789, 'float8'), (1.5e-05, 'float8'),
    (0.00025, 'float8'), (1e15, 'float8'), (1e16, 'float8'), (123456789012345.6, 'float8'), (-2.5e100, 'float8'),
    (Decimal('1.0'), 'numeric'), (Decimal('10.50'), 'numeric'), (Decimal('-0.001'), 'numeric'),
    (date(2020, 1, 2), 'date'),
]


def main(dsn: str) -> int:
    bad = 0
    with create_engine(dsn).connect() as conn:
        for value, pg_type in SAMPLES:
            row = conn.execute(text('SELECT CAST(:v AS {t})::text, {h}'.format(
                t=pg_type, h=hash_id_expr('CAST(:v AS {})::text'.format(pg_type)))), # a float goes as its repr: psycopg2 would send -0.0 as a numeric literal, and numeric has no -0
                {'v': repr(value) if isinstance(value, float) else value}).one()
            ok = row[0] == pg_text(value) and row[1] == hash_id(value)
            bad += not ok
            print('{} {:8} {!r:24} pg={!r:24} py={!r:24} {}'.format('ok ' if ok else 'BAD', pg_type, value, row[0], pg_text(value), row[1]))
    print('{} of {} samples differ'.format(bad, len(SAMPLES)))
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else ConfigurationLoader('config.yaml').get_config()['phenotypic_db']['dsn']))
