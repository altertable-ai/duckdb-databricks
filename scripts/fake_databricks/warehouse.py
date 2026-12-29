"""An SQLite database that runs the Databricks SQL the extension generates."""

import re
import sqlite3
from decimal import Decimal

SETUP = """
CREATE TABLE `information_schema.schemata` (`schema_name` TEXT STRING PRIMARY KEY, `comment` TEXT STRING);
INSERT INTO `information_schema.schemata` (schema_name) VALUES ('default'), ('information_schema'), ('sales'), ('views');
CREATE VIEW `information_schema.catalogs` AS SELECT 'main' AS catalog_name;
CREATE VIEW `information_schema.tables` AS
    SELECT substr(name, 1, instr(name, '.') - 1) AS table_schema, substr(name, instr(name, '.') + 1) AS table_name,
           NULL AS comment, name AS sqlite_name
    FROM sqlite_master WHERE type = 'table' AND name LIKE '%.%';
CREATE VIEW `information_schema.columns` AS
    SELECT table_schema, table_name, c.name AS column_name, iif(listing = 'untyped', NULL, replace(c.type, 'TEXT ', '')) AS full_data_type,
           iif(c.`notnull`, 'NO', 'YES') AS is_nullable, NULL AS comment, c.cid AS ordinal_position
    FROM `information_schema.tables` JOIN pragma_table_info(sqlite_name) c LEFT JOIN incomplete USING (sqlite_name)
    WHERE listing IS NOT 'none';
-- Unity Catalog omits the columns of some views from information_schema ('none') or their types ('untyped')
CREATE TABLE incomplete (sqlite_name TEXT, listing TEXT);
INSERT INTO incomplete VALUES
    ('views.void_repro', 'none'), ('views.untyped_repro', 'untyped'), ('views.unparsable_repro', 'none');
CREATE TABLE `views.void_repro` (`id` INT, `always_null` VOID);
INSERT INTO `views.void_repro` VALUES (1, NULL);
CREATE TABLE `views.untyped_repro` (`id` INT, `always_null` VOID);
INSERT INTO `views.untyped_repro` VALUES (1, NULL);
-- DESCRIBE TABLE does not quote field names, so this type cannot be parsed
CREATE TABLE `views.unparsable_repro` (`s` "STRUCT<first name:STRING>", `always_null` VOID);
CREATE TABLE recorded (`statement` TEXT STRING);
CREATE TABLE stats (`token_requests` BIGINT, `cancels` BIGINT);
INSERT INTO stats VALUES (0, 0);
CREATE TABLE `sales.orders` (`id` INT NOT NULL, `region` TEXT STRING, `amount` DECIMAL(10,2), `note` TEXT VARIANT);
INSERT INTO `sales.orders` VALUES
    (1, 'east', 10.50, '{"a": 1}'), (2, 'west', 20.00, NULL), (3, NULL, NULL, 'null');
"""

# Databricks syntax that SQLite spells differently. Strings and names are matched first, so nothing inside them changes.
TOKENS = re.compile(
    r"""(?:\b(?:DATE|TIMESTAMP|TIMESTAMP_NTZ))?'(?P<string>(?:[^'\\]|\\.)*)'
    |(?:`main`|\bsystem)\.(?P<info>information_schema\.\w+)
    |`main`\.`(?P<schema>[^`]+)`\.`(?P<table>[^`]+)`
    |`[^`]*`
    |\b(?P<number>\d+(?:\.\d+)?)(?:BD|D|F)\b
    |\b(?P<text>STRING|VARIANT)\b
    |\s*\bTBLPROPERTIES\s*\([^)]*\)""",
    re.X,
)


def to_sqlite(match):
    if match["string"] is not None:
        return "'" + re.sub(r"\\(.)", r"\1", match["string"], flags=re.S).replace("'", "''") + "'"
    if match["info"]:
        return f"`{match['info']}`"
    if match["schema"]:
        return f"`{match['schema']}.{match['table']}`"
    if match["number"]:
        return match["number"]
    if match["text"]:
        # TEXT gives the column text affinity
        return f"TEXT {match['text']}"
    return match[0] if match[0].startswith("`") else ""


class Warehouse:
    def __init__(self):
        self.db = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
        self.db.create_function("parse_json", 1, lambda text: text)
        self.db.executescript(SETUP)
        self.db.execute("PRAGMA case_sensitive_like = ON")

    def execute(self, sql, schema="default", parameters=()):
        """Runs one statement. Returns its columns as (name, Databricks type) pairs, and its rows."""
        sql = TOKENS.sub(to_sqlite, sql).strip()
        match = re.match(r"(CREATE|DROP) SCHEMA (?:IF (?:NOT )?EXISTS )?`main`\.`([^`]+)`", sql)
        if match:
            self.change_schema(*match.groups())
            return [], []
        if sql.startswith("("):
            # Only a query can be in parentheses. SQLite accepts them in FROM.
            sql = f"SELECT * FROM {sql}"
        if sql.startswith("DESCRIBE TABLE"):
            rows = [[column[1], column[2].replace("TEXT ", "").lower(), None] for column in self.table_info(sql)]
            rows += [["", "", ""], ["# Detailed Table Information", "", ""], ["Catalog", "main", ""]]
            return [("col_name", "STRING"), ("data_type", "STRING"), ("comment", "STRING")], rows
        sql = re.sub(r"RENAME TO `([^`]+)`$", rf"RENAME TO `{schema}.\1`", sql)
        if sql.startswith("UPDATE"):
            sql = re.sub(r"`([^`]+)` = DEFAULT\b", lambda m: f"`{m[1]}` = {self.default(sql, m[1])}", sql)
        cursor = self.db.execute(sql, dict(parameters))
        if cursor.description is None:
            if cursor.rowcount < 0:
                return [], []
            return [("num_affected_rows", "BIGINT")], [[cursor.rowcount]]
        rows = [list(row) for row in cursor]
        declared = {column[1]: column[2].replace("TEXT ", "") for column in self.table_info(sql)}
        columns = []
        for index, (name, *_) in enumerate(cursor.description):
            cast = re.fullmatch(r"CAST\(.* AS (\w+)\)", name)
            is_int = any(isinstance(row[index], int) for row in rows)
            columns.append((name, declared.get(name) or (cast and cast[1]) or ("INT" if is_int else "STRING")))
        for index, (_, type_text) in enumerate(columns):
            decimal = re.fullmatch(r"DECIMAL\(\d+,\s*(\d+)\)", type_text)
            for row in rows:
                if decimal and row[index] is not None:
                    row[index] = Decimal(str(row[index])).quantize(Decimal(1).scaleb(-int(decimal[1])))
        return columns, rows

    def table_info(self, sql):
        """(cid, name, type, notnull, default, pk) for each column of the table a translated statement uses"""
        table = re.search(r"(?:FROM|UPDATE|DESCRIBE TABLE) (?:`([^`]+)`|(\w+))", sql)
        return (
            self.db.execute("SELECT * FROM pragma_table_info(?)", (table[1] or table[2],)).fetchall() if table else []
        )

    def default(self, sql, name):
        return next(column[4] for column in self.table_info(sql) if column[1] == name) or "NULL"

    def change_schema(self, action, schema):
        if action == "CREATE":
            self.db.execute("INSERT OR IGNORE INTO `information_schema.schemata` (schema_name) VALUES (?)", (schema,))
            return
        self.db.execute("DELETE FROM `information_schema.schemata` WHERE schema_name = ?", (schema,))
        tables = "SELECT sqlite_name FROM `information_schema.tables` WHERE table_schema = ?"
        for (table,) in self.db.execute(tables, (schema,)).fetchall():
            self.db.execute(f"DROP TABLE `{table}`")
