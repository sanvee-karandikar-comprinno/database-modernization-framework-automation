#!/usr/bin/env python3
"""
type_map.py — MSSQL source type → target dialect type mapping rules.

Consumed exclusively by TargetDriver subclasses (drivers.py).
All public helpers accept a `dialect` argument so the module stays
completely decoupled from any specific target database.

Public surface
--------------
  CAST_TYPES          : set[str]  — source types that need CAST before streaming
  map_column_type()   : MSSQL → target DDL type string
  translate_default() : MSSQL DEFAULT expr → target DEFAULT expr (or None)
"""

from __future__ import annotations

import re

# ── Source types that must be CAST AS NVARCHAR(MAX) before extraction ─────────
# These types cannot be streamed cleanly by pyodbc; they require a string cast
# on the SELECT side so the Python connector receives a plain Unicode string.
CAST_TYPES: set[str] = {
    "xml",
    "geography",
    "geometry",
    "hierarchyid",
    "sql_variant",
    "timestamp",
    "rowversion",
}

# ─────────────────────────────────────────────────────────────────────────────
#  Exact-match type lookup tables (no precision / length handling needed)
# ─────────────────────────────────────────────────────────────────────────────

_MYSQL_EXACT: dict[str, str] = {
    "bigint":           "BIGINT",
    "int":              "INT",
    "integer":          "INT",
    "smallint":         "SMALLINT",
    "tinyint":          "TINYINT",
    "bit":              "TINYINT(1)",
    "boolean":          "TINYINT(1)",
    "float":            "DOUBLE",
    "real":             "FLOAT",
    "money":            "DECIMAL(19,4)",
    "smallmoney":       "DECIMAL(10,4)",
    "date":             "DATE",
    # MySQL max fractional-seconds precision is 6 (not 7 as in MSSQL)
    "time":             "TIME(6)",
    "datetime":         "DATETIME(3)",
    "datetime2":        "DATETIME(6)",
    "smalldatetime":    "DATETIME",
    # datetimeoffset has no native MySQL equivalent; store as VARCHAR
    "datetimeoffset":   "VARCHAR(40)",
    "uniqueidentifier": "CHAR(36)",
    "text":             "LONGTEXT",
    "ntext":            "LONGTEXT",
    "image":            "LONGBLOB",
    "xml":              "LONGTEXT",
    "geography":        "TEXT",
    "geometry":         "TEXT",
    "hierarchyid":      "VARCHAR(255)",
    "sql_variant":      "TEXT",
    # timestamp / rowversion are 8-byte internal counters, not datetime
    "timestamp":        "BIGINT",
    "rowversion":       "BIGINT",
    "sysname":          "VARCHAR(128)",
    # Cross-dialect normalisation: tolerate MySQL type names arriving from a
    # shared manifest that was originally built against a MySQL target.
    "longtext":         "LONGTEXT",
    "mediumtext":       "MEDIUMTEXT",
    "tinytext":         "TEXT",
    "longblob":         "LONGBLOB",
    "mediumblob":       "MEDIUMBLOB",
    "blob":             "BLOB",
}

_PG_EXACT: dict[str, str] = {
    "bigint":           "BIGINT",
    "int":              "INTEGER",
    "integer":          "INTEGER",
    "smallint":         "SMALLINT",
    # MSSQL tinyint is 0-255; PG has no unsigned byte, SMALLINT is the safe choice
    "tinyint":          "SMALLINT",
    "bit":              "BOOLEAN",
    "boolean":          "BOOLEAN",
    "float":            "DOUBLE PRECISION",
    "real":             "REAL",
    "money":            "NUMERIC(19,4)",
    "smallmoney":       "NUMERIC(10,4)",
    "date":             "DATE",
    "time":             "TIME",
    "datetime":         "TIMESTAMP",
    "datetime2":        "TIMESTAMP",
    "smalldatetime":    "TIMESTAMP",
    "datetimeoffset":   "TIMESTAMPTZ",
    "uniqueidentifier": "UUID",
    "text":             "TEXT",
    "ntext":            "TEXT",
    "image":            "BYTEA",
    "xml":              "TEXT",
    "geography":        "TEXT",
    "geometry":         "TEXT",
    "hierarchyid":      "VARCHAR(255)",
    "sql_variant":      "TEXT",
    "timestamp":        "BIGINT",
    "rowversion":       "BIGINT",
    "sysname":          "VARCHAR(128)",
    # Cross-dialect normalisation: tolerate MySQL type names arriving in a
    # shared manifest when reusing an audit built against MySQL.
    "longtext":         "TEXT",
    "mediumtext":       "TEXT",
    "tinytext":         "TEXT",
    "longblob":         "BYTEA",
    "mediumblob":       "BYTEA",
    "blob":             "BYTEA",
    # Normalise MySQL bool sentinel back to PG native
    "tinyint(1)":       "BOOLEAN",
}


# ─────────────────────────────────────────────────────────────────────────────
#  Public API
# ─────────────────────────────────────────────────────────────────────────────

def map_column_type(
    mssql_type: str,
    max_length:  str | None,
    precision:   str | None,
    scale:       str | None,
    dialect:     str = "mysql",
) -> str:
    """
    Translate a MSSQL column DATA_TYPE string into a DDL type for the target.

    Parameters
    ----------
    mssql_type : str
        Raw MSSQL DATA_TYPE value, e.g. ``"nvarchar"``, ``"decimal"``.
    max_length : str | None
        CHARACTER_MAXIMUM_LENGTH from INFORMATION_SCHEMA.COLUMNS.
        Pass ``"-1"`` for ``MAX`` length columns.
    precision : str | None
        NUMERIC_PRECISION.
    scale : str | None
        NUMERIC_SCALE.
    dialect : str
        Target dialect — ``"mysql"`` or ``"postgres"``.

    Returns
    -------
    str
        A complete DDL type token suitable for use in a CREATE TABLE statement,
        e.g. ``"VARCHAR(255)"``, ``"DECIMAL(10,2)"``, ``"LONGTEXT"``.
    """
    if not mssql_type:
        return "TEXT" if dialect == "postgres" else "LONGTEXT"

    # Normalise: lowercase and strip any precision suffix already present
    # e.g. "datetime(3)" → "datetime", "tinyint(1)" kept for PG lookup only
    t_raw = mssql_type.strip().lower()

    # Keep "tinyint(1)" intact for the PG exact-match table; strip others
    t = t_raw if t_raw == "tinyint(1)" else re.sub(r'\(.*', '', t_raw).strip()

    lookup = _MYSQL_EXACT if dialect == "mysql" else _PG_EXACT

    # ── 1. Exact-match lookup (covers most types) ─────────────────────────────
    if t in lookup:
        return lookup[t]

    # ── 2. Variable-length character types ───────────────────────────────────
    if t in ("varchar", "nvarchar", "char", "nchar"):
        if max_length and max_length not in ("-1", "0"):
            try:
                length = int(max_length)
                if t.startswith("n") and dialect == "mysql":
                    # nvarchar/nchar store 2 bytes per char in utf8mb4;
                    # cap at 16 383 to stay within the 65 535-byte row limit.
                    length = min(length, 16_383)
                if length > 0:
                    return f"VARCHAR({length})"
            except ValueError:
                pass
        # MAX (-1) or unparsable → unbounded text
        return "LONGTEXT" if dialect == "mysql" else "TEXT"

    # ── 3. Binary / varbinary ─────────────────────────────────────────────────
    if t in ("binary", "varbinary"):
        if max_length and max_length not in ("-1", "0"):
            try:
                length = int(max_length)
                if 0 < length <= 65_535:
                    return f"VARBINARY({length})" if dialect == "mysql" else "BYTEA"
            except ValueError:
                pass
        return "LONGBLOB" if dialect == "mysql" else "BYTEA"

    # ── 4. Exact-precision numeric types ─────────────────────────────────────
    if t in ("decimal", "numeric"):
        try:
            p = min(int(precision), 65) if precision else 18
            s = min(int(scale),     30) if scale     else 0
        except (ValueError, TypeError):
            p, s = 18, 6
        num_t = "DECIMAL" if dialect == "mysql" else "NUMERIC"
        return f"{num_t}({p},{s})"

    # ── 5. Fallback ───────────────────────────────────────────────────────────
    return "LONGTEXT" if dialect == "mysql" else "TEXT"


def translate_default(
    mssql_default: str | None,
    target_type:   str,
    dialect:       str = "mysql",
) -> str | None:
    """
    Translate a raw MSSQL DEFAULT constraint expression to target dialect syntax.

    Returns ``None`` when the default cannot be safely represented (the column
    will receive no DEFAULT clause and the application must supply the value).

    Parameters
    ----------
    mssql_default : str | None
        Raw value from INFORMATION_SCHEMA.COLUMNS.COLUMN_DEFAULT.
    target_type : str
        The already-mapped target DDL type string (used to guide boolean handling).
    dialect : str
        ``"mysql"`` or ``"postgres"``.
    """
    if not mssql_default:
        return None

    d = mssql_default.strip()
    target_upper = target_type.upper()

    # ── Strip MSSQL redundant outer parentheses: ((0)) → 0 ───────────────────
    d = _strip_outer_parens(d)
    d_upper = d.upper()

    # ── Timestamp / date function defaults ───────────────────────────────────
    if d_upper in ("GETDATE()", "SYSDATETIME()", "CURRENT_TIMESTAMP", "GETUTCDATE()"):
        if any(k in target_upper for k in ("DATE", "TIME", "TIMESTAMP")):
            if dialect == "mysql":
                # Preserve fractional-second precision from the type, e.g.
                # DATETIME(6) → CURRENT_TIMESTAMP(6)
                m = re.search(r'\((\d+)\)', target_upper)
                if m:
                    return f"CURRENT_TIMESTAMP({m.group(1)})"
                return "CURRENT_TIMESTAMP"
            return "CURRENT_TIMESTAMP"   # PostgreSQL
        return None

    # ── Boolean / bit columns ─────────────────────────────────────────────────
    is_bool_target = any(k in target_upper for k in
                         ("TINYINT(1)", "BOOLEAN", "BOOL"))
    if is_bool_target:
        if d in ("1", "0"):
            if dialect == "postgres":
                return "TRUE" if d == "1" else "FALSE"
            return d  # MySQL: 1 / 0
        if d_upper in ("TRUE", "FALSE"):
            if dialect == "postgres":
                return d_upper
            return "1" if d_upper == "TRUE" else "0"
        return None

    # ── Plain numeric literal ─────────────────────────────────────────────────
    try:
        float(d)
        return d
    except ValueError:
        pass

    # ── String literals ───────────────────────────────────────────────────────
    if d.startswith("N'") and d.endswith("'"):
        # Strip MSSQL Unicode prefix N'…' → '…'
        return "'" + d[2:-1].replace("'", "''") + "'"
    if d.startswith("'") and d.endswith("'"):
        return d

    # ── NEWID() → UUID function ───────────────────────────────────────────────
    if d_upper == "NEWID()":
        return "(UUID())"         if dialect == "mysql"    else "gen_random_uuid()"

    # Unknown / complex expression — omit rather than emit broken SQL
    return None

def translate_check_expression(expr: str, dialect: str) -> str:
    """
    Translate a SQL Server CHECK expression into a target-safe expression.

    Important fixes:
    - SQL Server columns are created in the manifest as lower-case target names,
      so [SellEndDate] must become `sellenddate` / "sellenddate".
    - GETDATE() inside CHECK constraints is non-deterministic for MySQL and is
      skipped by returning an empty string.
    - Common date functions are translated for PostgreSQL.
    """
    if not expr:
        return expr

    dialect_lower = dialect.lower()

    # Remove redundant wrapping parentheses first.
    expr_clean = _strip_outer_parens(str(expr).strip())

    # MySQL does not allow non-deterministic functions in CHECK constraints.
    if dialect_lower == "mysql" and re.search(r"\b(GETDATE|SYSDATETIME|CURRENT_TIMESTAMP)\s*\(", expr_clean, re.I):
        return ""

    quote = '"' if dialect_lower in ("postgres", "pg") else '`'

    # [ColumnName] -> quoted lower-case target column name.
    expr_clean = re.sub(
        r'\[([^\]]+)\]',
        lambda m: f'{quote}{m.group(1).lower()}{quote}',
        expr_clean,
    )

    # N'X' -> 'X'
    expr_clean = re.sub(r"\bN'([^']*)'", r"'\1'", expr_clean)

    if dialect_lower in ("postgres", "pg"):
        expr_clean = re.sub(r"\bGETDATE\s*\(\s*\)", "CURRENT_TIMESTAMP", expr_clean, flags=re.I)
        expr_clean = re.sub(r"\bSYSDATETIME\s*\(\s*\)", "CURRENT_TIMESTAMP", expr_clean, flags=re.I)
        expr_clean = re.sub(r"\bYEAR\(([^)]+)\)", r"EXTRACT(YEAR FROM \1)", expr_clean, flags=re.I)
        expr_clean = re.sub(r"\bMONTH\(([^)]+)\)", r"EXTRACT(MONTH FROM \1)", expr_clean, flags=re.I)
        expr_clean = re.sub(r"\bDAY\(([^)]+)\)", r"EXTRACT(DAY FROM \1)", expr_clean, flags=re.I)

    return expr_clean.strip()

# ─────────────────────────────────────────────────────────────────────────────
#  Internal helpers
# ─────────────────────────────────────────────────────────────────────────────

def _strip_outer_parens(s: str) -> str:
    """
    Remove balanced outermost parentheses added by MSSQL DEFAULT storage.

    ``((0))`` → ``0``,  ``(N'hello')`` → ``N'hello'``,  ``(1+2)`` stays as-is.
    """
    while s.startswith("(") and s.endswith(")"):
        inner = s[1:-1]
        # Verify the parens are truly wrapping the whole expression
        depth = 0
        balanced = True
        for ch in inner:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            if depth < 0:
                balanced = False
                break
        if balanced and depth == 0:
            s = inner.strip()
        else:
            break
    return s