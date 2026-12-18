"""The captured queries, grid queries and ``\\d`` patterns, with what Python pipedb makes of them.

The Rust unit tests read ``compat_cases.json``. After a change, write it again with
``python -m tests.parity.compat_cases``.
"""

import json
from pathlib import Path

from pipedb.errors import ValidationError
from pipedb.pg import compat

from .. import psql_queries as psql
from .. import test_pg_compat as captured

PATH = Path(__file__).with_name("compat_cases.json")

# Names a pattern can be matched against.
NAMES = ["events", "Events", "users", "user_2", "public", "pipedb", "a b", "é²", "a\n", "[", "a{,}"]

# Patterns that Python's ``re`` reads differently from Rust's, besides the captured ones.
PATTERNS = [
    "ev.*",
    "e.ents|users",
    "[e-f]vents",
    "[]a]|[^]a]vents",
    "a{,}",
    "a{}",
    "a{|[{]",
    "[a{]{,}",
    "[e[]vents",
    "a$\\n",
    "a b$",
    "\\w\\w",
    "a\\sb",
    "\\S+",
    "[\\w-]+",
    "(e|u)\\w*\\1.*",
    "(?P<n>.)(?P=n).*",
    "(?=e)*.*",
    "(?=(e))?\\1vents",
    "(?:)*users",
    "(?#\\)x)users",
    "(?>a|ab)c|users++",
    "\\busers\\b",
    "\\x75sers|\\u0065vents|\\165sers",
    "a{2,1}",
    "a**",
    "(a",
    "a)",
    "[a",
    "[z-a]",
    "*a",
    "\\q",
    "\\2(a)",
    "a{99999999999}",
    "users{1000000}",
    "[[:alpha:]].*",
    "it's",
]


def queries():
    """Return each captured query and the values of its parameters."""
    found = [(sql, params) for _, sql, params, *_ in captured.CASES]
    found.append((captured.COLUMNS + " AND c.oid=$1\nORDER BY a.attnum", (16385,)))
    plain = [psql.TABLE, psql.TABLE_VERBOSE, psql.COLUMNS, psql.COLUMNS_VERBOSE]
    plain += [psql.PUBLICATIONS_OF_SCHEMA, *psql.DETAILS.values()]
    for query in (psql.RELATIONS, psql.RELATIONS_VERBOSE):
        for filters in (psql.NO_PATTERN, "", psql.named("'^(ev.*)$'").replace("WHERE", "  AND")):
            plain += [query.format(kinds=kinds, filters=filters) for kinds in ("'r','p',''", "'v'")]
    for query in (psql.SCHEMAS, psql.SCHEMAS_VERBOSE):
        for filters in (psql.NO_SCHEMA_PATTERN, "", psql.matching("n.nspname", "'^(pub.*)$'")):
            plain.append(query.format(filters=filters))
    for query in (psql.ROLES, psql.ROLES_VERBOSE):
        for filters in (psql.NO_ROLE_PATTERN, "", psql.matching("r.rolname", "'^(a.*)$'")):
            plain.append(query.format(filters=filters))
    plain += [psql.DATABASES.format(filters=""), psql.DATABASES_VERBOSE.format(filters="")]
    plain.append(psql.FIND.format(filters=psql.in_schema("'^(users)$'", "'^(pub.*)$'")))
    for literal in ("'^(events)$'", "E'^(\\\\w+s)$'", "'^(a()$'", "'^([[:alpha:]].*)$'"):
        plain.append(psql.FIND.format(filters=psql.named(literal)))
    found += [(sql, ()) for sql in plain]
    for test in (
        captured.test_query_with_other_conditions_has_no_rule,
        captured.test_unknown_catalog_query_returns_no_rows_and_is_logged,
        captured.test_other_failures_are_still_errors,
        captured.test_data_grid_query,
    ):
        for case in _parameters(test):
            if isinstance(case, str):
                found.append((case, ()))
            else:
                found.append((case[0], case[1] if isinstance(case[1], tuple) else ()))
    found.append(("SELECT u.* FROM public.users u WHERE u.email = 'u.x'", ()))
    found.append(("SELECT e.* FROM public.events e WHERE e.ts ~ 1", ()))
    return found


def _parameters(test):
    [mark] = [mark for mark in test.pytestmark if mark.name == "parametrize"]
    return mark.args[1]


def _rule(sql):
    rule = compat.find_rule(sql)
    return None if rule is None else rule.name


def _grid(sql):
    rewritten, offset = compat._rewrite_grid_query(sql)
    return {"sql": sql, "rewritten": rewritten, "offset": str(offset)}


def _pattern(literal):
    try:
        matched = [name for name in NAMES if compat._Psql._matches(literal, name)]
    except ValidationError:
        return {"literal": literal, "matched": None}
    return {"literal": literal, "matched": matched}


def build():
    grid = [sql for sql, _ in _parameters(captured.test_data_grid_query)]
    grid += [
        'select E.* from "events" e where e."e.x" = \'e.\' and E.ts=1 limit 1 offset 2',
        "SELECT i.* FROM events İ WHERE ı.ts = İ.ts",
        "SELECT é.*\nFROM public.events É\nWHERE É.ts = 1 LIMIT 5 OFFSET 5;",
        "SELECT e.* FROM events ee",
        "SELECT e.* FROM events e WHERE x.e.ts = 1 /* e. */ LIMIT 9 OFFSET 9999999999999999999",
    ]
    literals = [literal for literal, _ in _parameters(captured.test_psql_pattern)]
    literals += ["'^(" + pattern.replace("'", "''") + ")$'" for pattern in PATTERNS]
    literals += ["E'^(ev\\\\w+)$'".lower(), "e'^(a\\\\$)$'"]
    return {
        "names": NAMES,
        "rules": [{"sql": sql, "rule": _rule(sql)} for sql, _ in queries()],
        "grid": [_grid(sql) for sql in grid],
        "patterns": [_pattern(literal.replace("E'", "e'", 1)) for literal in literals],
    }


if __name__ == "__main__":
    PATH.write_text(json.dumps(build(), indent=1) + "\n", encoding="utf-8")
