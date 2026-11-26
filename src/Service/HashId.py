import hashlib
from decimal import Decimal

# Deterministic OMOP ids: 1000 + the low 62 bits of md5(natural key). 0..999 is reserved for ids given by hand
# to keys whose hashes collided (__id_override). SQL and Python must give the same number for the same key:
# python -m src.Service.check_hash_id compares them on a live PostgreSQL.
ID_MASK = (1 << 62) - 1
RESERVED = 1000


def pg_text(value) -> str:
    """value::text as PostgreSQL prints it (the SQL side hashes col::text)."""
    # cut-corner: bool, float and the str() of everything else (int, str, Decimal, date) only; datetime with
    # fractional seconds, time zones, intervals and arrays print differently — upgrade: add them here and to the check
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, float):
        return _float8_text(value)
    return str(value)


def _float8_text(value: float) -> str:
    """float8out of PostgreSQL 12+: shortest round-trip digits, exponent form below 1e-4 and from 1e15."""
    if value != value:
        return 'NaN'
    if value in (float('inf'), float('-inf')):
        return 'Infinity' if value > 0 else '-Infinity'
    d = Decimal(repr(value))
    exp = d.adjusted()
    if -4 <= exp < 15:
        s = format(d, 'f')
        return s.rstrip('0').rstrip('.') if '.' in s else s
    sign, digits, _ = d.normalize().as_tuple()
    mantissa = str(digits[0]) + ('.' + ''.join(map(str, digits[1:])) if len(digits) > 1 else '')
    return '{}{}e{}{:02d}'.format('-' if sign else '', mantissa, '-' if exp < 0 else '+', abs(exp))


def hash_id(key) -> int:
    return RESERVED + (int(hashlib.md5(pg_text(key).encode('utf-8')).hexdigest()[:16], 16) & ID_MASK)


def hash_id_expr(key_sql: str) -> str:
    return "({r} + (('x' || substr(md5({k}), 1, 16))::bit(64)::bigint & {m}))".format(r=RESERVED, k=key_sql, m=ID_MASK)


def hash_id_sql(key_sql: str, override_alias: str) -> str:
    return 'COALESCE({}.id, {})'.format(override_alias, hash_id_expr(key_sql))
