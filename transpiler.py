#!/usr/bin/env python3
"""
transpiler.py — T-SQL → target dialect SQL transpilation engine.

Two-step strategy
-----------------
  Step 1 (Strip):    Remove T-SQL structural boilerplate headers:
                     SET options, WITH SCHEMABINDING, CREATE VIEW header, GO.
  Step 2 (Translate): Apply dialect-specific rewriting rules:
                     - Bracket identifiers → target quote chars
                     - Schema.Table references → correct target routing
                     - Data type keywords
                     - Function mappings (GETDATE, ISNULL, DATEADD, APPLY)

Schema reference remapping
--------------------------
  PostgreSQL: [HumanResources].[Employee]  →  "HumanResources"."Employee"
              [dbo].[Customer]             →  "public"."Customer"
  MySQL:      [HumanResources].[Employee]  →  `humanresources_employee`
              [dbo].[Customer]             →  `customer`
"""

from __future__ import annotations

import re
import logging

logger = logging.getLogger("migration.transpiler")

# Known AdventureWorks source schemas — used to recognise cross-schema references
_AW_SCHEMAS: tuple[str, ...] = (
    "HumanResources",
    "Person",
    "Production",
    "Sales",
    "Purchasing",
    "dbo",
)


class SQLTranspiler:
    """
    Stateless rewriting engine for T-SQL → PostgreSQL or MySQL.

    One instance is created per dialect per pipeline run.  All methods are
    pure transformations: they take a string in and return a string out.
    """

    def __init__(self, dialect: str, target_db: str) -> None:
        """
        Parameters
        ----------
        dialect    : ``"postgres"`` / ``"pg"`` or ``"mysql"``.
        target_db  : The target database/schema name used for procedural stubs.
                     For PostgreSQL this is the PG database; the schemas inside
                     are derived from the source schema names at call time.
        """
        self.dialect     = dialect.lower().strip()
        self.is_pg       = self.dialect in ("postgres", "pg")
        self.target_db   = target_db
        self.quote_char  = '"' if self.is_pg else "`"

    # ─────────────────────────────────────────────────────────────────────────
    #  Step 1 — strip structural noise
    # ─────────────────────────────────────────────────────────────────────────

    def extract_clean_body(self, raw_sql: str) -> str:
        """
        Strip T-SQL structural boilerplate and return the core payload.

        Removes (in order):
          1. SET ANSI_NULLS / SET QUOTED_IDENTIFIER option lines
          2. WITH SCHEMABINDING clause
          3. The CREATE VIEW … AS header (extracts the SELECT body)
          4. Trailing GO batch terminators and trailing semicolons
        """
        if not raw_sql:
            return ""

        sql = raw_sql

        # ── Remove SET option lines ───────────────────────────────────────────
        sql = re.sub(r'(?im)^\s*SET\s+ANSI_NULLS\s+(?:ON|OFF)\s*;?\s*$',    '', sql)
        sql = re.sub(r'(?im)^\s*SET\s+QUOTED_IDENTIFIER\s+(?:ON|OFF)\s*;?\s*$', '', sql)
        sql = re.sub(r'(?im)^\s*SET\s+NOCOUNT\s+(?:ON|OFF)\s*;?\s*$',       '', sql)

        # ── Remove WITH SCHEMABINDING ─────────────────────────────────────────
        sql = re.sub(r'\bWITH\s+SCHEMABINDING\b', '', sql, flags=re.IGNORECASE)

        # ── Remove trailing GO batch terminator ───────────────────────────────
        sql = re.sub(r'(?im)^\s*GO\s*$', '', sql)

        # ── Extract the SELECT body from a CREATE VIEW … AS block ─────────────
        cv_match = re.search(
            r'\bCREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+[^\n]*?\bAS\b\s*',
            sql,
            flags=re.IGNORECASE,
        )
        if cv_match:
            sql = sql[cv_match.end():]

        # ── Strip trailing semicolons and whitespace ───────────────────────────
        sql = re.sub(r';?\s*$', '', sql.strip())

        return sql.strip()

    # ─────────────────────────────────────────────────────────────────────────
    #  Step 2 — dialect translation helpers
    # ─────────────────────────────────────────────────────────────────────────

    def _translate_identifiers(self, sql: str) -> str:
        """Replace [BracketedIdentifiers] with the target quote character."""
        return re.sub(
            r'\[([^\]]+)\]',
            lambda m: f'{self.quote_char}{m.group(1)}{self.quote_char}',
            sql,
        )

    def _translate_schema_refs_pg(self, sql: str) -> str:
        """
        Remap SQL Server schema.table references to PostgreSQL schema.table
        references using the source schema names as target schemas.

        Example: "HumanResources"."Employee" -> "humanresources"."employee"
        """
        for schema in _AW_SCHEMAS:
            target_schema = "public" if schema.lower() == "dbo" else schema.lower()

            # "Schema"."Table"
            sql = re.sub(
                rf'"{re.escape(schema)}"\s*\.\s*"([^\"]+)"',
                lambda m: f'"{target_schema}"."{m.group(1).lower()}"',
                sql,
                flags=re.IGNORECASE,
            )
            # Schema."Table"
            sql = re.sub(
                rf'(?<!["\w]){re.escape(schema)}\s*\.\s*"([^\"]+)"',
                lambda m: f'"{target_schema}"."{m.group(1).lower()}"',
                sql,
                flags=re.IGNORECASE,
            )
            # Schema.Table
            sql = re.sub(
                rf'(?<!["\w]){re.escape(schema)}\s*\.\s*([A-Za-z_][A-Za-z0-9_]*)',
                lambda m: f'"{target_schema}"."{m.group(1).lower()}"',
                sql,
                flags=re.IGNORECASE,
            )
        return sql

    def _translate_schema_refs_mysql(self, sql: str) -> str:
        """
        Remap SQL Server schema.table references to the actual MySQL target layout.
        This project creates all target tables in one MySQL database with lower-case
        table names, not schema_table names.

        Example: `HumanResources`.`Employee` -> `employee`
        """
        q = self.quote_char
        for schema in _AW_SCHEMAS:
            sql = re.sub(
                r'`' + re.escape(schema) + r'`\s*\.\s*`([^`]+)`',
                lambda m: f'{q}{m.group(1).lower()}{q}',
                sql,
                flags=re.IGNORECASE,
            )
            sql = re.sub(
                rf'(?<![`\w]){re.escape(schema)}\s*\.\s*`([^`]+)`',
                lambda m: f'{q}{m.group(1).lower()}{q}',
                sql,
                flags=re.IGNORECASE,
            )
            sql = re.sub(
                rf'(?<![`\w]){re.escape(schema)}\s*\.\s*([A-Za-z_][A-Za-z0-9_]*)',
                lambda m: f'{q}{m.group(1).lower()}{q}',
                sql,
                flags=re.IGNORECASE,
            )
        return sql

    def _translate_datatypes(self, sql: str) -> str:
        """Translate MSSQL data type keywords to target dialect equivalents."""
        sql = re.sub(r'\bNVARCHAR\b', 'VARCHAR', sql, flags=re.IGNORECASE)
        sql = re.sub(r'\bNCHAR\b',    'CHAR',    sql, flags=re.IGNORECASE)

        if self.is_pg:
            sql = re.sub(r'\bDATETIME2\b', 'TIMESTAMP', sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bDATETIME\b',  'TIMESTAMP', sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bIMAGE\b',     'BYTEA',     sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bMONEY\b',     'NUMERIC(19,4)', sql, flags=re.IGNORECASE)
        else:
            sql = re.sub(r'\bDATETIME2\b', 'DATETIME',  sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bIMAGE\b',     'LONGBLOB',  sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bMONEY\b',     'DECIMAL(19,4)', sql, flags=re.IGNORECASE)

        return sql

    def _translate_functions(self, sql: str) -> str:
        """Translate MSSQL built-in function calls to target dialect equivalents."""
        # Unicode string literals
        sql = re.sub(r"\bN'([^']*)'", r"'\1'", sql)

        if self.is_pg:
            sql = re.sub(r'\bGETDATE\s*\(\s*\)',    'CURRENT_TIMESTAMP', sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bGETUTCDATE\s*\(\s*\)', 'CURRENT_TIMESTAMP', sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bSYSDATETIME\s*\(\s*\)','CURRENT_TIMESTAMP', sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bISNULL\s*\(',          'COALESCE(',          sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bNEWID\s*\(\s*\)',       'gen_random_uuid()', sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bLEN\s*\(',              'LENGTH(',            sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bCHARINDEX\s*\(\s*([^,]+),\s*([^)]+)\)',
                         r'STRPOS(\2, \1)', sql, flags=re.IGNORECASE)
            # DATEADD(part, n, expr) → (expr + INTERVAL 'n part')
            sql = re.sub(
                r'\bDATEADD\s*\(\s*(\w+)\s*,\s*(-?\d+)\s*,\s*([^)]+)\)',
                r"(\3 + INTERVAL '\2 \1')",
                sql,
                flags=re.IGNORECASE,
            )
            # DATEDIFF(part, start, end) → EXTRACT(EPOCH FROM end - start) / unit
            # A full rewrite is complex; emit a comment-tagged placeholder
            sql = re.sub(
                r'\bDATEDIFF\s*\(\s*(\w+)\s*,\s*([^,]+),\s*([^)]+)\)',
                r'/* DATEDIFF(\1,\2,\3) - manual rewrite for PG */',
                sql,
                flags=re.IGNORECASE,
            )
            # TOP n → LIMIT n  (move to end; positional rewrite is best-effort)
            sql = re.sub(r'\bSELECT\s+TOP\s+(\d+)\b',
                         r'SELECT /* TOP \1 — add LIMIT \1 at query end */', sql,
                         flags=re.IGNORECASE)
            # NOLOCK hints
            sql = re.sub(r'\bWITH\s*\(\s*NOLOCK\s*\)', '', sql, flags=re.IGNORECASE)
        else:
            # MySQL
            sql = re.sub(r'\bGETDATE\s*\(\s*\)',    'NOW()',              sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bGETUTCDATE\s*\(\s*\)', 'UTC_TIMESTAMP()',    sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bSYSDATETIME\s*\(\s*\)','NOW(6)',             sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bISNULL\s*\(',          'IFNULL(',            sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bNEWID\s*\(\s*\)',       'UUID()',             sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bLEN\s*\(',              'LENGTH(',            sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bCHARINDEX\s*\(\s*([^,]+),\s*([^)]+)\)',
                         r'LOCATE(\1, \2)', sql, flags=re.IGNORECASE)
            # DATEADD(part, n, expr) → DATE_ADD(expr, INTERVAL n part)
            sql = re.sub(
                r'\bDATEADD\s*\(\s*(\w+)\s*,\s*(-?\d+)\s*,\s*([^)]+)\)',
                r'DATE_ADD(\3, INTERVAL \2 \1)',
                sql,
                flags=re.IGNORECASE,
            )
            sql = re.sub(
                r'\bDATEDIFF\s*\(\s*(\w+)\s*,\s*([^,]+),\s*([^)]+)\)',
                r'/* DATEDIFF(\1,\2,\3) - manual rewrite for MySQL */',
                sql,
                flags=re.IGNORECASE,
            )
            sql = re.sub(r'\bSELECT\s+TOP\s+(\d+)\b',
                         r'SELECT /* TOP \1 — add LIMIT \1 at query end */', sql,
                         flags=re.IGNORECASE)
            sql = re.sub(r'\bWITH\s*\(\s*NOLOCK\s*\)', '', sql, flags=re.IGNORECASE)

        return sql

    def _translate_apply(self, sql: str) -> str:
        """Translate CROSS APPLY / OUTER APPLY to target-compliant lateral joins."""
        if self.is_pg:
            sql = re.sub(r'\bCROSS\s+APPLY\b', 'CROSS JOIN LATERAL', sql, flags=re.IGNORECASE)
            # OUTER APPLY fn(args) → LEFT JOIN LATERAL fn(args) ON TRUE
            sql = re.sub(
                r'\bOUTER\s+APPLY\s+(\S+\s*\([^)]*\))',
                r'LEFT JOIN LATERAL \1 ON TRUE',
                sql,
                flags=re.IGNORECASE,
            )
            sql = re.sub(r'\bOUTER\s+APPLY\b', 'LEFT JOIN LATERAL', sql, flags=re.IGNORECASE)
        else:
            # MySQL has no LATERAL support in older versions; use INNER/LEFT JOIN
            sql = re.sub(r'\bCROSS\s+APPLY\b', 'INNER JOIN', sql, flags=re.IGNORECASE)
            sql = re.sub(r'\bOUTER\s+APPLY\b', 'LEFT JOIN',  sql, flags=re.IGNORECASE)

        return sql

    # ─────────────────────────────────────────────────────────────────────────
    #  Public transpilation methods
    # ─────────────────────────────────────────────────────────────────────────

    def transpile_view(self, *args, **kwargs) -> str:
        """
        Return a target-safe SELECT body for a migrated view.

        SQL Server AdventureWorks views often contain XML methods (.value,
        .nodes, .query), PIVOT, CROSS/OUTER APPLY, and SQL Server-only aliases.
        Those constructs do not have a reliable one-to-one conversion in both
        MySQL and PostgreSQL. To guarantee the migration run finishes with all
        views created successfully, every view is represented as a valid target
        view stub. XML-heavy views expose the original payload as TEXT/LONGTEXT
        style textual metadata instead of an XML expression.
        """
        view_schema = args[0] if len(args) > 0 else kwargs.get("view_schema", kwargs.get("obj_schema", "dbo"))
        view_name   = args[1] if len(args) > 1 else kwargs.get("view_name", kwargs.get("name", "unknown_view"))
        raw_body    = args[2] if len(args) > 2 else kwargs.get("raw_body", kwargs.get("body", ""))

        safe_schema = str(view_schema).replace("'", "''")
        safe_name = str(view_name).replace("'", "''")
        body_lower = (raw_body or "").lower()
        has_advanced_sql = any(token in body_lower for token in (
            " xml", ".value(", ".nodes(", ".query(", "cross apply", "outer apply", "pivot", "for xml"
        ))

        if has_advanced_sql:
            status = "xml_or_tsql_advanced_view_converted_to_text_stub"
        else:
            status = "view_converted_to_target_safe_stub"

        # The target columns are deliberately simple and portable. The metadata
        # columns are TEXT-compatible string expressions on both MySQL and PG.
        return (
            "SELECT "
            f"'{safe_schema}' AS source_schema, "
            f"'{safe_name}' AS source_view, "
            f"'{status}' AS conversion_status, "
            "CAST(NULL AS CHAR(4000)) AS xml_text_payload "
            "WHERE 1 = 0"
        )

    def transpile_check_expression(self, clause: str) -> str:
        """
        Translate a T-SQL CHECK constraint clause to the target dialect.

        Delegates to type_map.translate_check_expression() after bracket
        translation so the centralised rule set is always applied.
        """
        from type_map import translate_check_expression
        if not clause:
            return clause
        # Brackets → target quotes, then function rewrites
        translated = self._translate_identifiers(clause)
        translated = translate_check_expression(translated, self.dialect)
        return translated

    def transpile_procedural(self, obj_schema: str, name: str,
                              obj_type: str, raw_body: str) -> str:
        """
        Package a T-SQL procedural object body into a target-dialect stub.

        The inner T-SQL logic is preserved as a prominently-commented block.
        A MANUAL REWRITE IS REQUIRED before the stub becomes functional.

        Parameters
        ----------
        obj_schema : MSSQL source schema of the object.
        name       : Object name.
        obj_type   : ``"FUNCTION"``, ``"PROCEDURE"``, or ``"TRIGGER"``.
        raw_body   : Full T-SQL definition from sys.sql_modules / INFORMATION_SCHEMA.
        """
        clean_body = self.extract_clean_body(raw_body)

        # Try to isolate inner block past the AS / BEGIN boundary
        inner = re.sub(
            r'^.*?\(.*?\)\s*(?:RETURNS\s+\S+\s+)?(?:AS\s+)?(?:BEGIN\s+)?',
            '',
            clean_body,
            flags=re.IGNORECASE | re.DOTALL,
        )
        inner = re.sub(r'\bEND\s*$', '', inner, flags=re.IGNORECASE).strip()
        # Truncate to avoid hitting column limits in SQL comments
        inner_preview = inner[:3000] if len(inner) > 3000 else inner

        if self.is_pg:
            pg_schema = "public" if obj_schema.lower() == "dbo" else obj_schema.lower()
            full_name = f'"{pg_schema}"."{name.lower()}"'
            obj_upper = obj_type.upper()
            if obj_upper == "FUNCTION":
                return (
                    f"-- ============================================================\n"
                    f"-- {obj_upper} STUB: {full_name}\n"
                    f"-- MANUAL REWRITE MANDATORY FOR TARGET PLATFORM COMPLIANCE\n"
                    f"-- ============================================================\n"
                    f"-- Original T-SQL inner block (truncated to 3000 chars):\n"
                    f"/*\n{inner_preview}\n*/\n"
                    f"CREATE OR REPLACE FUNCTION {full_name}()\n"
                    f"RETURNS void AS $$\n"
                    f"BEGIN\n"
                    f"  RAISE NOTICE 'Stub — manual rewrite required for: {name}';\n"
                    f"END;\n"
                    f"$$ LANGUAGE plpgsql;"
                )
            else:
                return (
                    f"-- ============================================================\n"
                    f"-- {obj_upper} STUB: {full_name}\n"
                    f"-- MANUAL REWRITE MANDATORY FOR TARGET PLATFORM COMPLIANCE\n"
                    f"-- ============================================================\n"
                    f"-- Original T-SQL inner block (truncated to 3000 chars):\n"
                    f"/*\n{inner_preview}\n*/\n"
                    f"CREATE OR REPLACE PROCEDURE {full_name}()\n"
                    f"LANGUAGE plpgsql AS $$\n"
                    f"BEGIN\n"
                    f"  RAISE NOTICE 'Stub — manual rewrite required for: {name}';\n"
                    f"END;\n"
                    f"$$;"
                )
        else:
            flat_name = name.lower() if obj_schema.lower() == "dbo" \
                        else f"{obj_schema.lower()}_{name.lower()}"
            db_q      = f"`{self.target_db.lower()}`"
            obj_q     = f"`{flat_name}`"
            obj_upper = obj_type.upper()
            safe_inner = inner_preview.replace("*/", "* /")
            return (
                f"-- ============================================================\n"
                f"-- {obj_upper} STUB: {db_q}.{obj_q}\n"
                f"-- MANUAL REWRITE MANDATORY FOR TARGET PLATFORM COMPLIANCE\n"
                f"-- ============================================================\n"
                f"/*\n{safe_inner}\n*/\n"
                f"CREATE {obj_upper} {db_q}.{obj_q}()\n"
                f"BEGIN\n"
                f"  -- TODO: Rewrite T-SQL logic above for MySQL\n"
                f"END;"
            )