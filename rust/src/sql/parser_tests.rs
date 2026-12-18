//! Ports `test_sql_statement_parser.py` and `test_sql_expression_parser.py`.

use super::*;

/// Each statement with the error that the Python parser gives for it.
const MESSAGES: &[(&str, &str)] = &[
    (
        "SELECT * FROM t LIMIT 1 2",
        "[SQL_SYNTAX] expected end of input, found 2 at position 24",
    ),
    (
        "SELECT * FROM t WHERE a = 1 b",
        "[SQL_SYNTAX] expected end of input, found 'b' at position 28",
    ),
    (
        "SELECT * FROM t; SELECT * FROM u",
        "[SQL_SYNTAX] expected end of input, found SELECT at position 17",
    ),
    (
        "SELECT * FROM t;;",
        "[SQL_SYNTAX] expected end of input, found ';' at position 16",
    ),
    (
        "COMMIT; COMMIT",
        "[SQL_SYNTAX] expected end of input, found COMMIT at position 8",
    ),
    (
        "SELECT * FROM t WHERE",
        "[SQL_SYNTAX] expected an expression, found end of input at position 21",
    ),
    (
        "SELECT FROM t",
        "[SQL_SYNTAX] expected a column name, found FROM at position 7",
    ),
    (
        "SELECT * t",
        "[SQL_SYNTAX] expected FROM, found 't' at position 9",
    ),
    (
        "SELECT * FROM t LIMIT -1",
        "[SQL_SYNTAX] expected a non-negative integer after LIMIT, found '-' at position 22",
    ),
    (
        "SELECT * FROM t LIMIT 1.5",
        "[SQL_SYNTAX] expected a non-negative integer after LIMIT, found 1.5 at position 22",
    ),
    (
        "SELECT * FROM t ORDER a",
        "[SQL_SYNTAX] expected BY, found 'a' at position 22",
    ),
    (
        "CREATE TABLE t (a INT)",
        "[SQL_SYNTAX] expected ORDER, found end of input at position 22",
    ),
    (
        "CREATE TABLE t (a INT) ORDER BY a",
        "[SQL_SYNTAX] expected '(', found 'a' at position 32",
    ),
    (
        "INSERT INTO t (a, b) VALUES (1)",
        "[SQL_SYNTAX] row has 1 values but 2 columns were named at position 28",
    ),
    (
        "INSERT INTO t (a) VALUES (b)",
        "[SQL_SYNTAX] expected a constant or parameter, found 'b' at position 26",
    ),
    (
        "INSERT INTO t (a) VALUES (begin)",
        "[SQL_SYNTAX] expected a constant or parameter, found BEGIN at position 26",
    ),
    (
        "SET x",
        "[SQL_SYNTAX] expected '=' or TO, found end of input at position 5",
    ),
    (
        "SET x = 1,",
        "[SQL_SYNTAX] expected a value, found end of input at position 10",
    ),
    (
        "SET x \"to\" 1",
        "[SQL_SYNTAX] expected '=' or TO, found 'to' at position 6",
    ),
    (
        "BEGIN \"work\"",
        "[SQL_SYNTAX] expected a transaction mode, found 'work' at position 6",
    ),
    (
        "BEGIN READ",
        "[SQL_SYNTAX] expected a transaction mode, found 'read' at position 6",
    ),
    (
        "BEGIN READ ONLY,",
        "[SQL_SYNTAX] expected a transaction mode, found end of input at position 16",
    ),
    (
        "BEGIN ISOLATION LEVEL READ",
        "[SQL_SYNTAX] expected an isolation level, found 'read' at position 22",
    ),
    (
        "SELECT * FROM t WHERE a = 1 = 2",
        "[SQL_SYNTAX] comparisons cannot be chained; use AND, found '=' at position 28",
    ),
    (
        "SELECT a, FROM t",
        "[SQL_SYNTAX] expected a column name, found FROM at position 10",
    ),
    (
        "SELECT * FROM a.",
        "[SQL_SYNTAX] expected a table name, found end of input at position 16",
    ),
    (
        "CREATE TABLE t (id INT, current_user TEXT) ORDER BY (id)",
        "[SQL_SYNTAX] current_user is reserved; quote it to use it as a name at position 24",
    ),
    (
        "CREATE TABLE t (a INT) ORDER BY (session_user)",
        "[SQL_SYNTAX] session_user is reserved; quote it to use it as a name at position 33",
    ),
    (
        "CREATE TABLE current_catalog (a INT) ORDER BY (a)",
        "[SQL_SYNTAX] current_catalog is reserved; quote it to use it as a name at position 13",
    ),
    (
        "INSERT INTO t (id, current_schema) VALUES (1, 'x')",
        "[SQL_SYNTAX] current_schema is reserved; quote it to use it as a name at position 19",
    ),
    (
        "SELECT * FROM current_user",
        "[SQL_SYNTAX] current_user is reserved; quote it to use it as a name at position 14",
    ),
    (
        "SELECT version(),",
        "[SQL_SYNTAX] expected a column name, found end of input at position 17",
    ),
    (
        "SELECT version(1)",
        "[SQL_SYNTAX] expected ')', found 1 at position 15",
    ),
    (
        "SELECT current_user()",
        "[SQL_SYNTAX] expected end of input, found '(' at position 19",
    ),
    (
        "SELECT current_user.version()",
        "[SQL_SYNTAX] expected end of input, found '.' at position 19",
    ),
    (
        "",
        "[SQL_SYNTAX] expected a statement, found end of input at position 0",
    ),
    (
        "hello",
        "[SQL_SYNTAX] expected a statement, found 'hello' at position 0",
    ),
    (
        "EXPLAIN",
        "[SQL_SYNTAX] expected SELECT, found end of input at position 7",
    ),
    (
        "EXPLAIN ANALYZE",
        "[SQL_SYNTAX] expected SELECT, found end of input at position 15",
    ),
    (
        "EXPLAIN hello",
        "[SQL_SYNTAX] expected SELECT, found 'hello' at position 8",
    ),
    (
        "EXPLAIN SELECT a FROM t; SELECT a FROM t",
        "[SQL_SYNTAX] expected end of input, found SELECT at position 25",
    ),
    (
        "SELECT * FROM t JOIN u ON t.a = u.a",
        "[SQL_UNSUPPORTED] JOIN is not supported at position 16",
    ),
    (
        "SELECT * FROM t INNER JOIN u ON t.a = u.a",
        "[SQL_UNSUPPORTED] INNER is not supported at position 16",
    ),
    (
        "SELECT * FROM t LEFT JOIN u ON t.a = u.a",
        "[SQL_UNSUPPORTED] LEFT is not supported at position 16",
    ),
    (
        "SELECT * FROM t, u",
        "[SQL_UNSUPPORTED] selecting from several tables is not supported at position 15",
    ),
    (
        "SELECT a FROM t GROUP BY a",
        "[SQL_UNSUPPORTED] GROUP is not supported at position 16",
    ),
    (
        "SELECT a FROM t WHERE a = 1 GROUP BY a",
        "[SQL_UNSUPPORTED] GROUP is not supported at position 28",
    ),
    (
        "SELECT a FROM t GROUP BY a HAVING a > 1",
        "[SQL_UNSUPPORTED] GROUP is not supported at position 16",
    ),
    (
        "SELECT * FROM t UNION SELECT * FROM u",
        "[SQL_UNSUPPORTED] UNION is not supported at position 16",
    ),
    (
        "SELECT * FROM t LIMIT 1 OFFSET 2",
        "[SQL_UNSUPPORTED] OFFSET is not supported at position 24",
    ),
    (
        "SELECT DISTINCT a FROM t",
        "[SQL_UNSUPPORTED] SELECT DISTINCT is not supported at position 7",
    ),
    (
        "SELECT count(a) FROM t",
        "[SQL_UNSUPPORTED] functions are not supported at position 12",
    ),
    (
        "SELECT a AS b FROM t",
        "[SQL_UNSUPPORTED] column aliases are not supported at position 9",
    ),
    (
        "SELECT 1",
        "[SQL_UNSUPPORTED] only column names can be selected at position 7",
    ),
    (
        "SELECT t.a FROM t",
        "[SQL_UNSUPPORTED] qualified names are not supported at position 8",
    ),
    (
        "SELECT * FROM t x",
        "[SQL_UNSUPPORTED] table aliases are not supported at position 16",
    ),
    (
        "SELECT * FROM t ORDER BY 1",
        "[SQL_UNSUPPORTED] ORDER BY takes only column names at position 25",
    ),
    (
        "UPDATE t SET a = 1",
        "[SQL_UNSUPPORTED] UPDATE is not supported at position 0",
    ),
    (
        "DELETE FROM t",
        "[SQL_UNSUPPORTED] DELETE is not supported at position 0",
    ),
    (
        "DROP TABLE t",
        "[SQL_UNSUPPORTED] DROP is not supported at position 0",
    ),
    (
        "EXPLAIN INSERT INTO t (a) VALUES (1)",
        "[SQL_UNSUPPORTED] EXPLAIN supports only SELECT at position 8",
    ),
    (
        "EXPLAIN CREATE TABLE t (a INT) ORDER BY (a)",
        "[SQL_UNSUPPORTED] EXPLAIN supports only SELECT at position 8",
    ),
    (
        "EXPLAIN ANALYZE INSERT INTO t (a) VALUES (1)",
        "[SQL_UNSUPPORTED] EXPLAIN supports only SELECT at position 16",
    ),
    (
        "EXPLAIN ANALYZE CREATE TABLE t (a INT) ORDER BY (a)",
        "[SQL_UNSUPPORTED] EXPLAIN supports only SELECT at position 16",
    ),
    (
        "EXPLAIN DELETE FROM t",
        "[SQL_UNSUPPORTED] EXPLAIN supports only SELECT at position 8",
    ),
    (
        "EXPLAIN WITH x AS (SELECT a FROM t) SELECT a FROM x",
        "[SQL_UNSUPPORTED] EXPLAIN supports only SELECT at position 8",
    ),
    (
        "EXPLAIN VERBOSE SELECT * FROM t",
        "[SQL_UNSUPPORTED] EXPLAIN VERBOSE is not supported at position 8",
    ),
    (
        "EXPLAIN (ANALYZE) SELECT * FROM t",
        "[SQL_UNSUPPORTED] parentheses after EXPLAIN are not supported at position 8",
    ),
    (
        "EXPLAIN SELECT * FROM t JOIN u ON a = b",
        "[SQL_UNSUPPORTED] JOIN is not supported at position 24",
    ),
    (
        "EXPLAIN SELECT version()",
        "[SQL_UNSUPPORTED] EXPLAIN needs a SELECT from a table at position 8",
    ),
    (
        "CREATE INDEX i ON t (a)",
        "[SQL_UNSUPPORTED] only CREATE TABLE is supported at position 7",
    ),
    (
        "INSERT INTO t (a) SELECT a FROM u",
        "[SQL_UNSUPPORTED] INSERT ... SELECT is not supported at position 18",
    ),
    (
        "INSERT INTO t (a) VALUES (NULL)",
        "[SQL_UNSUPPORTED] NULL is not supported at position 26",
    ),
    (
        "ANALYZE t",
        "[SQL_UNSUPPORTED] ANALYZE is not supported at position 0",
    ),
    (
        "ALTER TABLE t ADD COLUMN b INT",
        "[SQL_UNSUPPORTED] ALTER is not supported at position 0",
    ),
    (
        "TRUNCATE t",
        "[SQL_UNSUPPORTED] TRUNCATE is not supported at position 0",
    ),
    (
        "WITH x AS (SELECT a FROM t) SELECT a FROM x",
        "[SQL_UNSUPPORTED] WITH is not supported at position 0",
    ),
    (
        "START TRANSACTION",
        "[SQL_UNSUPPORTED] START is not supported at position 0",
    ),
    (
        "END",
        "[SQL_UNSUPPORTED] END is not supported at position 0",
    ),
    (
        "ABORT",
        "[SQL_UNSUPPORTED] ABORT is not supported at position 0",
    ),
    (
        "COPY t FROM STDIN",
        "[SQL_UNSUPPORTED] COPY is not supported at position 0",
    ),
    (
        "SAVEPOINT PGJDBC_AUTOSAVE",
        "[SQL_UNSUPPORTED] SAVEPOINT is not supported at position 0",
    ),
    (
        "VALUES (1)",
        "[SQL_UNSUPPORTED] VALUES is not supported at position 0",
    ),
    (
        "ROLLBACK TO SAVEPOINT s",
        "[SQL_UNSUPPORTED] ROLLBACK TO is not supported at position 9",
    ),
    (
        "COMMIT AND CHAIN",
        "[SQL_UNSUPPORTED] COMMIT AND is not supported at position 7",
    ),
    (
        "SET ROLE admin",
        "[SQL_UNSUPPORTED] SET ROLE is not supported at position 4",
    ),
    (
        "SET TRANSACTION SNAPSHOT 'x'",
        "[SQL_UNSUPPORTED] SNAPSHOT is not supported at position 16",
    ),
    (
        "SELECT * FROM t WHERE t.a = 1",
        "[SQL_UNSUPPORTED] qualified names are not supported at position 23",
    ),
    (
        "SELECT * FROM t WHERE a IS NULL",
        "[SQL_UNSUPPORTED] IS is not supported at position 24",
    ),
    (
        "SELECT * FROM t WHERE a = NULL",
        "[SQL_UNSUPPORTED] NULL is not supported at position 26",
    ),
    (
        "SELECT * FROM t WHERE a IN (1)",
        "[SQL_UNSUPPORTED] IN is not supported at position 24",
    ),
    (
        "SELECT * FROM t WHERE a NOT IN (1)",
        "[SQL_UNSUPPORTED] NOT IN is not supported at position 24",
    ),
    (
        "SELECT * FROM t WHERE a LIKE 'x'",
        "[SQL_UNSUPPORTED] LIKE is not supported at position 24",
    ),
    (
        "SELECT * FROM t WHERE a BETWEEN 1 AND 2",
        "[SQL_UNSUPPORTED] BETWEEN is not supported at position 24",
    ),
    (
        "SELECT * FROM t WHERE lower(a) = 'x'",
        "[SQL_UNSUPPORTED] functions are not supported at position 27",
    ),
    (
        "SELECT * FROM t WHERE a + 1 = 2",
        "[SQL_UNSUPPORTED] arithmetic is not supported at position 24",
    ),
    (
        "SELECT a::text FROM t",
        "[SQL_UNSUPPORTED] '::' is not supported at position 8",
    ),
    (
        "SELECT * FROM t WHERE a / 2 = 1",
        "[SQL_UNSUPPORTED] '/' is not supported at position 24",
    ),
    (
        "SELECT * FROM t WHERE a || 'x' = 'y'",
        "[SQL_UNSUPPORTED] '||' is not supported at position 24",
    ),
    (
        "CREATE TABLE t (a INT[])",
        "[SQL_UNSUPPORTED] '[' is not supported at position 21",
    ),
    (
        "SELECT * FROM t WHERE a = (SELECT 1)",
        "[SQL_UNSUPPORTED] subqueries are not supported at position 26",
    ),
    (
        "SELECT * FROM t ORDER BY lower(a)",
        "[SQL_UNSUPPORTED] functions are not supported at position 30",
    ),
    (
        "SELECT * FROM t ORDER BY a NULLS LAST",
        "[SQL_UNSUPPORTED] NULLS is not supported at position 27",
    ),
    (
        "SELECT * FROM t ORDER BY a DESC NULLS LAST",
        "[SQL_UNSUPPORTED] NULLS is not supported at position 32",
    ),
    (
        "SELECT * FROM t ORDER BY -a",
        "[SQL_UNSUPPORTED] ORDER BY takes only column names at position 25",
    ),
    (
        "SELECT * FROM (SELECT a FROM t)",
        "[SQL_UNSUPPORTED] subqueries are not supported at position 14",
    ),
    (
        "CREATE TABLE IF NOT EXISTS t (a INT) ORDER BY (a)",
        "[SQL_UNSUPPORTED] IF NOT EXISTS is not supported at position 13",
    ),
    (
        "CREATE TABLE t (a INT NOT NULL) ORDER BY (a)",
        "[SQL_UNSUPPORTED] column constraints are not supported at position 22",
    ),
    (
        "CREATE TABLE t (a INT DEFAULT 1) ORDER BY (a)",
        "[SQL_UNSUPPORTED] column constraints are not supported at position 22",
    ),
    (
        "CREATE TABLE t (a INT, PRIMARY KEY (a)) ORDER BY (a)",
        "[SQL_UNSUPPORTED] table constraints are not supported at position 23",
    ),
    (
        "CREATE TABLE t AS SELECT * FROM u",
        "[SQL_UNSUPPORTED] CREATE TABLE AS is not supported at position 15",
    ),
    (
        "CREATE TABLE t (a INT) PARTITION BY (a) ORDER BY (a)",
        "[SQL_UNSUPPORTED] PARTITION is not supported at position 23",
    ),
    (
        "INSERT INTO t (a) VALUES (1) RETURNING a",
        "[SQL_UNSUPPORTED] RETURNING is not supported at position 29",
    ),
    (
        "INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING",
        "[SQL_UNSUPPORTED] ON is not supported at position 29",
    ),
    (
        "INSERT INTO t (a) VALUES (DEFAULT)",
        "[SQL_UNSUPPORTED] DEFAULT is not supported at position 26",
    ),
    (
        "INSERT INTO t DEFAULT VALUES",
        "[SQL_UNSUPPORTED] DEFAULT is not supported at position 14",
    ),
    (
        "INSERT INTO t SELECT * FROM u",
        "[SQL_UNSUPPORTED] INSERT ... SELECT is not supported at position 14",
    ),
    (
        "INSERT INTO t (SELECT * FROM u)",
        "[SQL_UNSUPPORTED] INSERT ... SELECT is not supported at position 15",
    ),
    (
        "INSERT INTO t VALUES (1)",
        "[SQL_UNSUPPORTED] INSERT without a column list is not supported at position 14",
    ),
    (
        "INSERT INTO t (a) VALUES (1 = 1)",
        "[SQL_UNSUPPORTED] expressions are not supported in VALUES at position 28",
    ),
    (
        "INSERT INTO t (a) VALUES (1 + 1)",
        "[SQL_UNSUPPORTED] arithmetic is not supported at position 28",
    ),
    (
        "INSERT INTO t (a) VALUES (now())",
        "[SQL_UNSUPPORTED] functions are not supported at position 29",
    ),
    (
        "SELECT * FROM t CROSS JOIN u",
        "[SQL_UNSUPPORTED] CROSS is not supported at position 16",
    ),
    (
        "SELECT * FROM t FULL JOIN u ON a = b",
        "[SQL_UNSUPPORTED] FULL is not supported at position 16",
    ),
    (
        "SELECT * FROM t NATURAL JOIN u",
        "[SQL_UNSUPPORTED] NATURAL is not supported at position 16",
    ),
    (
        "SELECT a FROM t WHERE a = 1 EXCEPT SELECT a FROM u",
        "[SQL_UNSUPPORTED] EXCEPT is not supported at position 28",
    ),
    (
        "SELECT a FROM t INTERSECT SELECT a FROM u",
        "[SQL_UNSUPPORTED] INTERSECT is not supported at position 16",
    ),
    (
        "SELECT a FROM t FETCH FIRST 1 ROWS ONLY",
        "[SQL_UNSUPPORTED] FETCH is not supported at position 16",
    ),
    (
        "SELECT a FROM t LIMIT 1 FOR UPDATE",
        "[SQL_UNSUPPORTED] FOR is not supported at position 24",
    ),
    (
        "SELECT -1",
        "[SQL_UNSUPPORTED] only column names can be selected at position 7",
    ),
    (
        "SELECT $1",
        "[SQL_UNSUPPORTED] only column names can be selected at position 7",
    ),
    (
        "SELECT ?",
        "[SQL_UNSUPPORTED] only column names can be selected at position 7",
    ),
    (
        "SELECT NULL",
        "[SQL_UNSUPPORTED] only column names can be selected at position 7",
    ),
    (
        "SELECT (a) FROM t",
        "[SQL_UNSUPPORTED] only column names can be selected at position 7",
    ),
    (
        "SELECT a + 1 FROM t",
        "[SQL_UNSUPPORTED] arithmetic is not supported at position 9",
    ),
    (
        "SELECT a = 1 FROM t",
        "[SQL_UNSUPPORTED] only column names can be selected at position 9",
    ),
    (
        "SELECT *, a FROM t",
        "[SQL_UNSUPPORTED] selecting '*' with other columns is not supported at position 8",
    ),
    (
        "SELECT * FROM a.b.c",
        "[SQL_UNSUPPORTED] qualified names are not supported at position 17",
    ),
    (
        "SELECT version() FROM t",
        "[SQL_UNSUPPORTED] selecting functions from a table is not supported at position 17",
    ),
    (
        "SELECT version() LIMIT 1",
        "[SQL_UNSUPPORTED] selecting functions from a table is not supported at position 17",
    ),
    (
        "SELECT version() AS v",
        "[SQL_UNSUPPORTED] column aliases are not supported at position 17",
    ),
    (
        "SELECT version() = 'x'",
        "[SQL_UNSUPPORTED] only functions and column names can be selected at position 17",
    ),
    (
        "SELECT version(), a",
        "[SQL_UNSUPPORTED] selecting functions with columns is not supported at position 18",
    ),
    (
        "SELECT a, version() FROM t",
        "[SQL_UNSUPPORTED] only column names can be selected at position 10",
    ),
    (
        "SELECT * FROM t ORDER BY current_user",
        "[SQL_UNSUPPORTED] ORDER BY takes only column names at position 25",
    ),
    (
        "INSERT INTO t (a) VALUES (current_user)",
        "[SQL_UNSUPPORTED] expressions are not supported in VALUES at position 26",
    ),
    (
        "INSERT INTO a.b.c (a) VALUES (1)",
        "[SQL_UNSUPPORTED] qualified names are not supported at position 15",
    ),
    (
        "CREATE TABLE s.t (a INT) ORDER BY (a)",
        "[SQL_UNSUPPORTED] CREATE TABLE in schema 's' is not supported at position 13",
    ),
    (
        "CREATE TABLE pg_catalog.pg_type (a INT) ORDER BY (a)",
        "[SQL_UNSUPPORTED] CREATE TABLE in schema 'pg_catalog' is not supported at position 13",
    ),
    (
        "SELECT * FROM t WHERE a = ? AND b = $1",
        "[SQL_SYNTAX] cannot mix '?' and '$n' parameters, found '$1' at position 36",
    ),
    (
        "SET x = 'a' 'it''s'",
        "[SQL_SYNTAX] expected end of input, found string \"it's\" at position 12",
    ),
    (
        "SELECT a FROM t LIMIT TRUE",
        "[SQL_SYNTAX] expected a non-negative integer after LIMIT, found TRUE at position 22",
    ),
    (
        "SELECT a FROM t LIMIT 1.5e300",
        "[SQL_SYNTAX] expected a non-negative integer after LIMIT, found 1.5e+300 at position 22",
    ),
    (
        "SELECT a FROM t LIMIT 1 007",
        "[SQL_SYNTAX] expected end of input, found 7 at position 24",
    ),
    (
        "SELECT a FROM t ? ",
        "[SQL_SYNTAX] expected end of input, found '?' at position 16",
    ),
    (
        "SELECT a FROM t LIMIT 1 $2",
        "[SQL_SYNTAX] expected end of input, found '$2' at position 24",
    ),
    (
        "SELECT * FROM t WHERE a = - 'x'",
        "[SQL_SYNTAX] expected a number after '-', found string 'x' at position 28",
    ),
    (
        "CREATE TABLE \"S\".t (a INT) ORDER BY (a)",
        "[SQL_UNSUPPORTED] CREATE TABLE in schema 'S' is not supported at position 13",
    ),
    (
        "CREATE TABLE t (a date) ORDER BY (a)",
        "[SCHEMA_INVALID] Unknown column type 'date'",
    ),
    (
        "CREATE TABLE t (a \"int\") ORDER BY (a)",
        "[SCHEMA_INVALID] Unknown column type 'int'; type names are not quoted",
    ),
    (
        "SELECT DISTINCT a FROM t",
        "[SQL_UNSUPPORTED] SELECT DISTINCT is not supported at position 7",
    ),
    (
        "SELECT ALL a FROM t",
        "[SQL_UNSUPPORTED] SELECT ALL is not supported at position 7",
    ),
    (
        "ROLLBACK PREPARED x",
        "[SQL_UNSUPPORTED] ROLLBACK PREPARED is not supported at position 9",
    ),
    (
        "SELECT \u{e9} FROM t",
        "[SQL_SYNTAX] unexpected character '\u{e9}' at position 7",
    ),
    (
        "SELECT * FROM t WHERE a = 1 is",
        "[SQL_UNSUPPORTED] IS is not supported at position 28",
    ),
    (
        "DEALLOCATE",
        "[SQL_SYNTAX] expected a prepared statement name, found end of input at position 10",
    ),
    (
        "SELECT * FROM t LIMIT ALL",
        "[SQL_UNSUPPORTED] LIMIT ALL is not supported at position 22",
    ),
    (
        "CREATE VIEW v",
        "[SQL_UNSUPPORTED] only CREATE TABLE is supported at position 7",
    ),
    (
        "INSERT INTO t (a) VALUES ((1))",
        "[SQL_UNSUPPORTED] expressions are not supported in VALUES at position 26",
    ),
    (
        "SELECT version(), 1",
        "[SQL_UNSUPPORTED] only functions and column names can be selected at position 18",
    ),
    (
        "SET local transaction x",
        "[SQL_SYNTAX] expected a transaction mode, found 'x' at position 22",
    ),
    (
        "CREATE TABLE t (a VARCHAR(x)) ORDER BY (a)",
        "[SQL_SYNTAX] expected a length, found 'x' at position 26",
    ),
];

const SYNTAX_ERRORS: &[(&str, usize)] = &[
    ("SELECT * FROM t LIMIT 1 2", 24),
    ("SELECT * FROM t WHERE a = 1 b", 28),
    ("SELECT * FROM t; SELECT * FROM u", 17),
    ("SELECT * FROM t;;", 16),
    ("COMMIT; COMMIT", 8),
    ("SELECT * FROM t WHERE", 21),
    ("SELECT FROM t", 7),
    ("SELECT * t", 9),
    ("SELECT * FROM t LIMIT -1", 22),
    ("SELECT * FROM t LIMIT 1.5", 22),
    ("SELECT * FROM t ORDER a", 22),
    ("CREATE TABLE t (a INT)", 22),
    ("CREATE TABLE t (a INT) ORDER BY a", 32),
    ("INSERT INTO t (a, b) VALUES (1)", 28),
    ("INSERT INTO t (a) VALUES (b)", 26),
    ("INSERT INTO t (a) VALUES (begin)", 26),
    ("SET x", 5),
    ("SET x = 1,", 10),
    ("SET x \"to\" 1", 6),
    ("BEGIN \"work\"", 6),
    ("BEGIN READ", 6),
    ("BEGIN READ ONLY,", 16),
    ("BEGIN ISOLATION LEVEL READ", 22),
    ("SELECT * FROM t WHERE a = 1 = 2", 28),
    ("SELECT a, FROM t", 10),
    ("SELECT * FROM a.", 16),
    (
        "CREATE TABLE t (id INT, current_user TEXT) ORDER BY (id)",
        24,
    ),
    ("CREATE TABLE t (a INT) ORDER BY (session_user)", 33),
    ("CREATE TABLE current_catalog (a INT) ORDER BY (a)", 13),
    ("INSERT INTO t (id, current_schema) VALUES (1, 'x')", 19),
    ("SELECT * FROM current_user", 14),
    ("SELECT version(),", 17),
    ("SELECT version(1)", 15),
    ("SELECT current_user()", 19),
    ("SELECT current_user.version()", 19),
    ("", 0),
    ("hello", 0),
    ("EXPLAIN", 7),
    ("EXPLAIN ANALYZE", 15),
    ("EXPLAIN hello", 8),
    ("EXPLAIN SELECT a FROM t; SELECT a FROM t", 25),
];

const UNSUPPORTED: &[(&str, usize)] = &[
    ("SELECT * FROM t JOIN u ON t.a = u.a", 16),
    ("SELECT * FROM t INNER JOIN u ON t.a = u.a", 16),
    ("SELECT * FROM t LEFT JOIN u ON t.a = u.a", 16),
    ("SELECT * FROM t, u", 15),
    ("SELECT a FROM t GROUP BY a", 16),
    ("SELECT a FROM t WHERE a = 1 GROUP BY a", 28),
    ("SELECT a FROM t GROUP BY a HAVING a > 1", 16),
    ("SELECT * FROM t UNION SELECT * FROM u", 16),
    ("SELECT * FROM t LIMIT 1 OFFSET 2", 24),
    ("SELECT DISTINCT a FROM t", 7),
    ("SELECT count(a) FROM t", 12),
    ("SELECT a AS b FROM t", 9),
    ("SELECT 1", 7),
    ("SELECT t.a FROM t", 8),
    ("SELECT * FROM t x", 16),
    ("SELECT * FROM t ORDER BY 1", 25),
    ("UPDATE t SET a = 1", 0),
    ("DELETE FROM t", 0),
    ("DROP TABLE t", 0),
    ("EXPLAIN INSERT INTO t (a) VALUES (1)", 8),
    ("EXPLAIN CREATE TABLE t (a INT) ORDER BY (a)", 8),
    ("EXPLAIN ANALYZE INSERT INTO t (a) VALUES (1)", 16),
    ("EXPLAIN ANALYZE CREATE TABLE t (a INT) ORDER BY (a)", 16),
    ("EXPLAIN DELETE FROM t", 8),
    ("EXPLAIN WITH x AS (SELECT a FROM t) SELECT a FROM x", 8),
    ("EXPLAIN VERBOSE SELECT * FROM t", 8),
    ("EXPLAIN (ANALYZE) SELECT * FROM t", 8),
    ("EXPLAIN SELECT * FROM t JOIN u ON a = b", 24),
    ("EXPLAIN SELECT version()", 8),
    ("CREATE INDEX i ON t (a)", 7),
    ("INSERT INTO t (a) SELECT a FROM u", 18),
    ("INSERT INTO t (a) VALUES (NULL)", 26),
    ("ANALYZE t", 0),
    ("ALTER TABLE t ADD COLUMN b INT", 0),
    ("TRUNCATE t", 0),
    ("WITH x AS (SELECT a FROM t) SELECT a FROM x", 0),
    ("START TRANSACTION", 0),
    ("END", 0),
    ("ABORT", 0),
    ("COPY t FROM STDIN", 0),
    ("SAVEPOINT PGJDBC_AUTOSAVE", 0),
    ("VALUES (1)", 0),
    ("ROLLBACK TO SAVEPOINT s", 9),
    ("COMMIT AND CHAIN", 7),
    ("SET ROLE admin", 4),
    ("SET TRANSACTION SNAPSHOT 'x'", 16),
    ("SELECT * FROM t WHERE t.a = 1", 23),
    ("SELECT * FROM t WHERE a IS NULL", 24),
    ("SELECT * FROM t WHERE a = NULL", 26),
    ("SELECT * FROM t WHERE a IN (1)", 24),
    ("SELECT * FROM t WHERE a NOT IN (1)", 24),
    ("SELECT * FROM t WHERE a LIKE 'x'", 24),
    ("SELECT * FROM t WHERE a BETWEEN 1 AND 2", 24),
    ("SELECT * FROM t WHERE lower(a) = 'x'", 27),
    ("SELECT * FROM t WHERE a + 1 = 2", 24),
    ("SELECT a::text FROM t", 8),
    ("SELECT * FROM t WHERE a / 2 = 1", 24),
    ("SELECT * FROM t WHERE a || 'x' = 'y'", 24),
    ("CREATE TABLE t (a INT[])", 21),
    ("SELECT * FROM t WHERE a = (SELECT 1)", 26),
    ("SELECT * FROM t ORDER BY lower(a)", 30),
    ("SELECT * FROM t ORDER BY a NULLS LAST", 27),
    ("SELECT * FROM t ORDER BY a DESC NULLS LAST", 32),
    ("SELECT * FROM t ORDER BY -a", 25),
    ("SELECT * FROM (SELECT a FROM t)", 14),
    ("CREATE TABLE IF NOT EXISTS t (a INT) ORDER BY (a)", 13),
    ("CREATE TABLE t (a INT NOT NULL) ORDER BY (a)", 22),
    ("CREATE TABLE t (a INT DEFAULT 1) ORDER BY (a)", 22),
    ("CREATE TABLE t (a INT, PRIMARY KEY (a)) ORDER BY (a)", 23),
    ("CREATE TABLE t AS SELECT * FROM u", 15),
    ("CREATE TABLE t (a INT) PARTITION BY (a) ORDER BY (a)", 23),
    ("INSERT INTO t (a) VALUES (1) RETURNING a", 29),
    ("INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING", 29),
    ("INSERT INTO t (a) VALUES (DEFAULT)", 26),
    ("INSERT INTO t DEFAULT VALUES", 14),
    ("INSERT INTO t SELECT * FROM u", 14),
    ("INSERT INTO t (SELECT * FROM u)", 15),
    ("INSERT INTO t VALUES (1)", 14),
    ("INSERT INTO t (a) VALUES (1 = 1)", 28),
    ("INSERT INTO t (a) VALUES (1 + 1)", 28),
    ("INSERT INTO t (a) VALUES (now())", 29),
    ("SELECT * FROM t CROSS JOIN u", 16),
    ("SELECT * FROM t FULL JOIN u ON a = b", 16),
    ("SELECT * FROM t NATURAL JOIN u", 16),
    ("SELECT a FROM t WHERE a = 1 EXCEPT SELECT a FROM u", 28),
    ("SELECT a FROM t INTERSECT SELECT a FROM u", 16),
    ("SELECT a FROM t FETCH FIRST 1 ROWS ONLY", 16),
    ("SELECT a FROM t LIMIT 1 FOR UPDATE", 24),
    ("SELECT -1", 7),
    ("SELECT $1", 7),
    ("SELECT ?", 7),
    ("SELECT NULL", 7),
    ("SELECT (a) FROM t", 7),
    ("SELECT a + 1 FROM t", 9),
    ("SELECT a = 1 FROM t", 9),
    ("SELECT *, a FROM t", 8),
    ("SELECT * FROM a.b.c", 17),
    ("SELECT version() FROM t", 17),
    ("SELECT version() LIMIT 1", 17),
    ("SELECT version() AS v", 17),
    ("SELECT version() = 'x'", 17),
    ("SELECT version(), a", 18),
    ("SELECT a, version() FROM t", 10),
    ("SELECT * FROM t ORDER BY current_user", 25),
    ("INSERT INTO t (a) VALUES (current_user)", 26),
    ("INSERT INTO a.b.c (a) VALUES (1)", 15),
    ("CREATE TABLE s.t (a INT) ORDER BY (a)", 13),
    ("CREATE TABLE pg_catalog.pg_type (a INT) ORDER BY (a)", 13),
];

const EXPRESSION_ERRORS: &[(&str, usize)] = &[
    ("a = ? AND b = $1", 14),
    ("a =", 3),
    ("a = 1 AND", 9),
    ("(a = 1", 6),
    ("a = 1)", 5),
    ("a = 1 b", 6),
    ("a < b < c", 6),
    ("a = - b", 6),
    ("a = + b", 6),
    ("order = 1", 0),
    ("AND a = 1", 0),
    ("a = 'x", 4),
];

fn column(name: &str) -> Expr {
    Expr::Column(name.into())
}

fn literal(value: i64) -> Expr {
    Expr::Literal(Literal::Int(value))
}

fn compare(op: CompareOp, left: Expr, right: Expr) -> Expr {
    Expr::Comparison(op, Box::new(left), Box::new(right))
}

fn eq(name: &str, value: i64) -> Expr {
    compare(CompareOp::Eq, column(name), literal(value))
}

fn select(table: &str, columns: Option<&[&str]>) -> Select {
    Select {
        table: table.into(),
        columns: columns.map(|names| names.iter().map(|name| (*name).into()).collect()),
        condition: None,
        order_by: Vec::new(),
        limit: None,
        schema: None,
    }
}

#[test]
fn errors_match_the_reference() {
    for (sql, expected) in MESSAGES {
        assert_eq!(parse(sql).unwrap_err().to_string(), *expected, "{sql:?}");
    }
}

#[test]
fn syntax_errors_carry_positions() {
    for (code, table) in [
        (Code::SqlSyntax, SYNTAX_ERRORS),
        (Code::SqlUnsupported, UNSUPPORTED),
    ] {
        for (sql, position) in table {
            let error = parse(sql).unwrap_err();
            assert_eq!(
                (error.code, error.position),
                (code, Some(*position)),
                "{sql:?}"
            );
        }
    }
    for (sql, position) in EXPRESSION_ERRORS {
        let error = parse_expression(sql).unwrap_err();
        assert_eq!(
            (error.code, error.position),
            (Code::SqlSyntax, Some(*position)),
            "{sql:?}"
        );
    }
}

#[test]
fn nesting_is_limited() {
    for (prefix, suffix, width) in [("(", ")", 1), ("NOT ", "", 4)] {
        let nested = |n: usize| format!("{}a{}", prefix.repeat(n), suffix.repeat(n));
        parse_expression(&nested(MAX_DEPTH)).unwrap();
        let error = parse_expression(&nested(250)).unwrap_err();
        assert_eq!(error.position, Some(MAX_DEPTH * width));
        assert!(error.message.contains("nested too deeply"));
    }
    let siblings = vec!["(NOT a)"; MAX_DEPTH + 1].join(" AND ");
    parse_expression(&siblings).unwrap();
}

#[test]
fn precedence_and_chains() {
    let expr = parse_expression("NOT a = 1 AND b = 2 OR c = 3").unwrap();
    let not = Expr::Not(Box::new(eq("a", 1)));
    assert_eq!(
        expr,
        Expr::Or(vec![Expr::And(vec![not, eq("b", 2)]), eq("c", 3)])
    );

    let chain = parse_expression("a AND b AND c").unwrap();
    assert_eq!(
        chain,
        Expr::And(vec![column("a"), column("b"), column("c")])
    );
    assert_eq!(parse_expression("(a AND b) AND c").unwrap(), chain);
    let grouped = parse_expression("a AND (b AND c)").unwrap();
    let inner = Expr::And(vec![column("b"), column("c")]);
    assert_eq!(grouped, Expr::And(vec![column("a"), inner]));
}

#[test]
fn literals_and_comparisons() {
    for (sql, op) in [
        ("a = 1", CompareOp::Eq),
        ("a <> 1", CompareOp::Ne),
        ("a != 1", CompareOp::Ne),
        ("a < 1", CompareOp::Lt),
        ("a <= 1", CompareOp::Le),
        ("a > 1", CompareOp::Gt),
        ("a >= 1", CompareOp::Ge),
    ] {
        assert_eq!(
            parse_expression(sql).unwrap(),
            compare(op, column("a"), literal(1))
        );
    }
    let value = |sql: &str| match parse_expression(sql).unwrap() {
        Expr::Literal(value) => value,
        other => panic!("{other:?}"),
    };
    assert_eq!(value("-3"), Literal::Int(-3));
    assert_eq!(value("- 2.5"), Literal::Float(-2.5));
    assert_eq!(value("+5"), Literal::Int(5));
    assert_eq!(value("-9223372036854775808"), Literal::Int(i64::MIN));
    assert_eq!(
        value("9223372036854775808"),
        Literal::BigInt("9223372036854775808".into())
    );
    for name in NON_RESERVED_KEYWORDS {
        let parsed = parse_expression(&format!("{name} = 1")).unwrap();
        assert_eq!(parsed, eq(&name.to_ascii_lowercase(), 1));
    }
}

#[test]
fn parameters_are_numbered() {
    let expr = parse_expression("a = ? AND b > ?").unwrap();
    let second = compare(CompareOp::Gt, column("b"), Expr::Param(2));
    let first = compare(CompareOp::Eq, column("a"), Expr::Param(1));
    assert_eq!(expr, Expr::And(vec![first, second]));
}

#[test]
fn selects() {
    assert_eq!(
        parse("SELECT * FROM t").unwrap(),
        Statement::Select(select("t", None))
    );
    let quoted = parse("select a, B, \"Mixed\" from T").unwrap();
    assert_eq!(
        quoted,
        Statement::Select(select("t", Some(&["a", "b", "Mixed"])))
    );

    let mut full = select("t", Some(&["a"]));
    full.condition = Some(compare(CompareOp::Eq, column("a"), Expr::Param(1)));
    full.order_by = vec![OrderItem {
        column: "a".into(),
        descending: true,
    }];
    full.limit = Some(Expr::Param(2));
    let sql = "SELECT a FROM t WHERE a = $1 ORDER BY a DESC LIMIT $2;";
    assert_eq!(parse(sql).unwrap(), Statement::Select(full));

    let mut schema = select("T", Some(&["a"]));
    schema.schema = Some("public".into());
    let parsed = parse("  -- hi\n SELECT a FROM Public.\"T\" /* x */ ;  -- bye").unwrap();
    assert_eq!(parsed, Statement::Select(schema));

    let explain = parse("explain analyze SELECT * FROM t;").unwrap();
    let query = select("t", None);
    assert_eq!(
        explain,
        Statement::Explain {
            query,
            analyze: true
        }
    );

    let functions = "SELECT version(), pg_catalog.current_database(), CURRENT_USER, current_schema";
    let names = [
        "version",
        "current_database",
        "current_user",
        "current_schema",
    ];
    let names = names.map(String::from).to_vec();
    assert_eq!(parse(functions).unwrap(), Statement::SelectFunctions(names));
}

#[test]
fn create_and_insert() {
    for (sql, type_name) in [
        ("INT", "int"),
        ("integer", "int"),
        ("BIGINT", "int"),
        ("double precision", "float"),
        ("FLOAT", "float"),
        ("REAL", "float"),
        ("TEXT", "str"),
        ("VARCHAR", "str"),
        ("VARCHAR(255)", "str"),
        ("BOOLEAN", "bool"),
    ] {
        let parsed = parse(&format!("CREATE TABLE t (values {sql}) ORDER BY (values)")).unwrap();
        let expected = Statement::CreateTable {
            table: "t".into(),
            columns: vec![("values".into(), type_name.into())],
            sort_key: vec!["values".into()],
            schema: None,
        };
        assert_eq!(parsed, expected);
    }
    for sql in ["DATE", "DOUBLE", "JSONB", "SERIAL", "\"int\""] {
        let error = parse(&format!("CREATE TABLE t (a {sql}) ORDER BY (a)")).unwrap_err();
        assert_eq!(error.code, Code::SchemaInvalid, "{sql}");
    }
    let expected = Statement::Insert {
        table: "t".into(),
        columns: vec!["a".into(), "b".into()],
        rows: vec![
            vec![literal(1), Expr::Literal(Literal::Str("x".into()))],
            vec![Expr::Param(1), Expr::Param(2)],
        ],
        schema: None,
    };
    assert_eq!(
        parse("INSERT INTO t (a, b) VALUES (1, 'x'), (?, ?)").unwrap(),
        expected
    );
}

#[test]
fn session_and_transaction_statements() {
    let set = |name: &str, values: &[Literal], local| Statement::Set {
        name: name.into(),
        values: values.to_vec(),
        local,
    };
    let text = |value: &str| Literal::Str(value.into());
    let modes = |modes: &[&str]| {
        modes
            .iter()
            .map(|mode| (*mode).into())
            .collect::<Vec<String>>()
    };
    for (sql, expected) in [
        (
            "SET extra_float_digits = 3",
            set("extra_float_digits", &[Literal::Int(3)], false),
        ),
        (
            "SET datestyle = ISO, MDY",
            set("datestyle", &[text("iso"), text("mdy")], false),
        ),
        (
            "set my.option = -1;",
            set("my.option", &[Literal::Int(-1)], false),
        ),
        ("SET x = ON", set("x", &[text("on")], false)),
        ("SET LOCAL x = 1", set("x", &[Literal::Int(1)], true)),
        ("SET session = 1", set("session", &[Literal::Int(1)], false)),
        (
            "SET TIME ZONE 'UTC'",
            set("timezone", &[text("UTC")], false),
        ),
        (
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED",
            Statement::SetTransaction {
                modes: modes(&["isolation level read committed"]),
                session: true,
            },
        ),
        (
            "BEGIN WORK ISOLATION LEVEL REPEATABLE READ, READ WRITE NOT DEFERRABLE",
            Statement::Begin(modes(&[
                "isolation level repeatable read",
                "read write",
                "not deferrable",
            ])),
        ),
        (
            "SHOW TRANSACTION ISOLATION LEVEL",
            Statement::Show("transaction_isolation".into()),
        ),
        ("SHOW TIME ZONE", Statement::Show("timezone".into())),
        ("SHOW ALL", Statement::Show("all".into())),
        ("begin transaction;", Statement::Begin(Vec::new())),
        ("COMMIT WORK", Statement::Commit),
        ("ROLLBACK;", Statement::Rollback),
        (
            "deallocate prepare \"S\";",
            Statement::Deallocate(Some("S".into())),
        ),
        ("DEALLOCATE ALL", Statement::Deallocate(None)),
        (
            "DEALLOCATE prepare",
            Statement::Deallocate(Some("prepare".into())),
        ),
    ] {
        assert_eq!(parse(sql).unwrap(), expected, "{sql}");
    }
}
