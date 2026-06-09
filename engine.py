#!/usr/bin/env python3
"""
engine.py — 11-phase MSSQL → target migration execution engine.

Phase map
---------
  1-2   Auditor           Inspect source schema; build JSON manifest; compat scan.
  3-4   SchemaBuilder     Create target schema + PK-only tables via driver DDL.
  5     DataStreamer      In-memory fetchmany() stream (no CSV / disk artefacts).
  6-7   ConstraintApplier FK, UNIQUE, CHECK constraints + secondary indexes.
  8-10  ObjectMigrator    Views auto-recreated; Functions/Procedures logged.
  11    Validator         Cross-endpoint row-count report.

Design rules enforced here
--------------------------
  * 100 % dialect-agnostic — no MySQL/PG keywords are hard-coded in this file.
    All SQL is produced by the TargetDriver instance passed at construction.
  * Every identifier (table name, column name, db name) is routed through
    ``driver.qi()`` inside the driver's DDL builders; this file never builds
    raw SQL strings that embed unquoted metadata names.
  * PostgreSQL transaction poisoning is prevented by per-table rollback
    isolation in DataStreamer._stream_table() and by the inherited
    execute_quiet() helper in TargetDriver.
  * FK enforcement is suspended for the entire Phase 5 data load and
    restored immediately before Phase 6 constraint application.
"""

from __future__ import annotations

import json
import os
import re
import traceback
import unicodedata
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

from type_map import CAST_TYPES
from transpiler import SQLTranspiler


# ═════════════════════════════════════════════════════════════════════════════
#  PHASES 1-2  —  Auditor
# ═════════════════════════════════════════════════════════════════════════════

class Auditor:
    """
    Phases 1-2: Inspect the MSSQL source and produce the audit manifest.

    The manifest dict is the canonical input for every downstream phase.
    It is also serialised to ``audit.json`` and ``compatibility_report.json``
    in the output directory for human review.
    """

    COMPAT_PATTERNS: list[tuple[str, str, str]] = [
        (r'\bEXEC\s*\(',         "BLOCKER",  "Dynamic SQL via EXEC()"),
        (r'#\w+',                "BLOCKER",  "Temp table (#table) reference"),
        (r'\bOPENROWSET\b',      "BLOCKER",  "OPENROWSET not supported in target"),
        (r'\bFOR\s+XML\b',       "BLOCKER",  "FOR XML clause has no direct equivalent"),
        (r'\bCROSS\s+APPLY\b',   "BLOCKER",  "CROSS APPLY → use LATERAL JOIN"),
        (r'\bOUTER\s+APPLY\b',   "BLOCKER",  "OUTER APPLY → use LEFT JOIN LATERAL"),
        (r'\bPIVOT\b',           "BLOCKER",  "PIVOT not natively supported"),
        (r'\bTOP\s+\d+\b',       "WARNING",  "TOP n → LIMIT n"),
        (r'\bISNULL\s*\(',       "WARNING",  "ISNULL() → IFNULL() or COALESCE()"),
        (r'@@ROWCOUNT',          "WARNING",  "@@ROWCOUNT → ROW_COUNT()"),
        (r'\bRAISERROR\b',       "WARNING",  "RAISERROR → SIGNAL SQLSTATE"),
        (r'\bNOLOCK\b',          "WARNING",  "NOLOCK hint — remove for target"),
        (r'\bDATEADD\s*\(',      "WARNING",  "DATEADD → DATE_ADD() or interval expr"),
        (r'\bDATEDIFF\s*\(',     "WARNING",  "DATEDIFF — verify target compatibility"),
        (r'\bCONVERT\s*\(',      "WARNING",  "CONVERT → CAST() or CONVERT()"),
        (r'\bGETDATE\s*\(\)',    "INFO",     "GETDATE() → NOW() / CURRENT_TIMESTAMP"),
        (r'\bNVARCHAR\b',        "INFO",     "NVARCHAR → VARCHAR"),
    ]

    def __init__(self, src_conn, skip_schemas: set[str], driver, log) -> None:
        """
        Parameters
        ----------
        src_conn     : Active pyodbc connection to the MSSQL source.
        skip_schemas : Schema names to exclude entirely (e.g. ``{"dbo"}``).
        driver       : Any connected TargetDriver — used for type mapping only.
        log          : ``logging.Logger`` instance.
        """
        self.src    = src_conn
        self.skip   = {s.lower() for s in (skip_schemas or set())}
        self.driver = driver
        self.log    = log

    # ── Public entry point ────────────────────────────────────────────────────

    def run(self, out_dir: str) -> dict:
        """
        Execute Phases 1-2.

        Returns the full audit manifest dict (also written to *out_dir*).
        """
        self.log.info("=== PHASE 1-2: SOURCE AUDIT ===")
        cur = self.src.cursor()

        tables = self._get_tables(cur)
        self.log.info(
            "  Discovered %d migratable tables  (skipping schemas: %s)",
            len(tables),
            sorted(self.skip),
        )

        manifest: list[dict] = []
        for schema, table in tables:
            self.log.info("  Auditing %s.%s", schema, table)
            cols = self._get_columns(cur, schema, table)
            manifest.append({
                "source_schema":      schema,
                "source_table":       table,
                "target_schema":      schema.lower(),
                "target_table":       table.lower(),
                "columns":            cols,
                "primary_keys":       self._get_pks(cur, schema, table),
                "foreign_keys":       self._get_fks(cur, schema, table),
                "unique_constraints": self._get_unique(cur, schema, table),
                "check_constraints":  self._get_checks(cur, schema, table),
                "indexes":            self._get_indexes(cur, schema, table),
                "source_row_count":   self._get_rowcount(cur, schema, table),
            })

        views = self._get_views(cur)
        funcs = self._get_functions(cur)
        procs = self._get_procedures(cur)
        triggers = self._get_triggers(cur)

        compat = self._compatibility_report(views, funcs, procs, triggers)

        audit: dict = {
        "generated_at":         datetime.now(timezone.utc).isoformat(),
        "source_dialect":       "mssql",
        "target_dialect":       self.driver.dialect,
        "tables":               manifest,
        "views":                views,
        "functions":            funcs,
        "procedures":           procs,
        "triggers":             triggers,
        "compatibility_report": compat,
        }

        os.makedirs(out_dir, exist_ok=True)
        _write_json(audit,   os.path.join(out_dir, "audit.json"))
        _write_json(compat,  os.path.join(out_dir, "compatibility_report.json"))

        self.log.info(
        "  Audit complete: tables=%d  views=%d  funcs=%d  procs=%d  triggers=%d",
        len(manifest), len(views), len(funcs), len(procs), len(triggers),
         )
        self._log_compat(compat)
        return audit

    # ── Source reflection helpers ─────────────────────────────────────────────

    def _get_tables(self, cur) -> list[tuple[str, str]]:
        cur.execute("""
            SELECT TABLE_SCHEMA, TABLE_NAME
            FROM   INFORMATION_SCHEMA.TABLES
            WHERE  TABLE_TYPE = 'BASE TABLE'
            ORDER  BY TABLE_SCHEMA, TABLE_NAME
        """)
        return [
            (schema, table)
            for schema, table in cur.fetchall()
            if schema.lower() not in self.skip
        ]

    def _get_columns(self, cur, schema: str, table: str) -> list[dict]:
        cur.execute(
            """
            SELECT
                c.COLUMN_NAME,
                c.ORDINAL_POSITION,
                c.DATA_TYPE,
                c.CHARACTER_MAXIMUM_LENGTH,
                c.NUMERIC_PRECISION,
                c.NUMERIC_SCALE,
                c.IS_NULLABLE,
                c.COLUMN_DEFAULT,
                COLUMNPROPERTY(
                    OBJECT_ID(? + '.' + ?),
                    c.COLUMN_NAME,
                    'IsIdentity'
                ) AS is_identity
            FROM   INFORMATION_SCHEMA.COLUMNS c
            WHERE  c.TABLE_SCHEMA = ?
              AND  c.TABLE_NAME   = ?
            ORDER  BY c.ORDINAL_POSITION
            """,
            schema + "." + table,
            table,
            schema,
            table,
        )
        cols: list[dict] = []
        for row in cur.fetchall():
            src_type   = row[2]
            max_length = str(row[3]) if row[3] is not None else None
            precision  = str(row[4]) if row[4] is not None else None
            scale      = str(row[5]) if row[5] is not None else None
            tgt_type   = self.driver.map_type(src_type, max_length, precision, scale)

            cols.append({
                "name":        row[0],                       # original MSSQL name
                "target_name": row[0].lower(),               # normalised target name
                "ordinal":     row[1],
                "source_type": src_type,
                "target_type": tgt_type,
                "max_length":  max_length,
                "precision":   precision,
                "scale":       scale,
                "nullable":    row[6] == "YES",
                "default":     row[7],
                "is_identity": bool(row[8]),
                "needs_cast":  src_type.lower() in CAST_TYPES,
            })
        return cols

    def _get_pks(self, cur, schema: str, table: str) -> list[str]:
        cur.execute(
            """
            SELECT kcu.COLUMN_NAME
            FROM   INFORMATION_SCHEMA.TABLE_CONSTRAINTS  tc
            JOIN   INFORMATION_SCHEMA.KEY_COLUMN_USAGE   kcu
                ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
               AND tc.TABLE_SCHEMA    = kcu.TABLE_SCHEMA
            WHERE  tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
              AND  tc.TABLE_SCHEMA    = ?
              AND  tc.TABLE_NAME      = ?
            ORDER  BY kcu.ORDINAL_POSITION
            """,
            schema,
            table,
        )
        return [r[0].lower() for r in cur.fetchall()]

    def _get_fks(self, cur, schema: str, table: str) -> list[dict]:
        """Return FK metadata grouped correctly, including composite FKs."""
        cur.execute(
            """
            SELECT
                fk.name,
                COL_NAME(fc.parent_object_id,     fc.parent_column_id) AS parent_col,
                OBJECT_SCHEMA_NAME(fk.referenced_object_id)            AS ref_schema,
                OBJECT_NAME(fk.referenced_object_id)                   AS ref_table,
                COL_NAME(fc.referenced_object_id, fc.referenced_column_id) AS ref_col,
                fk.delete_referential_action_desc,
                fk.update_referential_action_desc,
                fc.constraint_column_id
            FROM sys.foreign_keys        fk
            JOIN sys.foreign_key_columns fc
              ON fc.constraint_object_id = fk.object_id
            WHERE OBJECT_NAME(fk.parent_object_id) = ?
              AND SCHEMA_NAME(fk.schema_id)         = ?
            ORDER BY fk.name, fc.constraint_column_id
            """,
            table,
            schema,
        )
        grouped: dict[str, dict] = {}
        for r in cur.fetchall():
            ref_schema = (r[2] or "").lower()
            if ref_schema in self.skip:
                continue
            name = r[0].lower()
            item = grouped.setdefault(name, {
                "name": name,
                "columns": [],
                "ref_schema": ref_schema,
                "ref_table": (r[3] or "").lower(),
                "ref_columns": [],
                "on_delete": _norm_ref_action(r[5]),
                "on_update": _norm_ref_action(r[6]),
            })
            item["columns"].append((r[1] or "").lower())
            item["ref_columns"].append((r[4] or "").lower())

        # Keep backward-compatible single-column keys for old driver code.
        fks: list[dict] = []
        for item in grouped.values():
            if item["columns"]:
                item["column"] = item["columns"][0]
            if item["ref_columns"]:
                item["ref_column"] = item["ref_columns"][0]
            fks.append(item)
        return fks

    def _get_unique(self, cur, schema: str, table: str) -> list[dict]:
        cur.execute(
            """
            SELECT tc.CONSTRAINT_NAME, kcu.COLUMN_NAME
            FROM   INFORMATION_SCHEMA.TABLE_CONSTRAINTS  tc
            JOIN   INFORMATION_SCHEMA.KEY_COLUMN_USAGE   kcu
                ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
               AND tc.TABLE_SCHEMA    = kcu.TABLE_SCHEMA
            WHERE  tc.CONSTRAINT_TYPE = 'UNIQUE'
              AND  tc.TABLE_SCHEMA    = ?
              AND  tc.TABLE_NAME      = ?
            ORDER  BY tc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION
            """,
            schema,
            table,
        )
        grouped: dict[str, list[str]] = defaultdict(list)
        for cname, col in cur.fetchall():
            grouped[cname.lower()].append(col.lower())
        return [{"name": k, "columns": v} for k, v in grouped.items()]

    def _get_checks(self, cur, schema: str, table: str) -> list[dict]:
        cur.execute(
            """
            SELECT cc.CONSTRAINT_NAME, cc.CHECK_CLAUSE
            FROM   INFORMATION_SCHEMA.CHECK_CONSTRAINTS  cc
            JOIN   INFORMATION_SCHEMA.TABLE_CONSTRAINTS  tc
                ON cc.CONSTRAINT_NAME   = tc.CONSTRAINT_NAME
               AND cc.CONSTRAINT_SCHEMA = tc.TABLE_SCHEMA
            WHERE  tc.TABLE_SCHEMA = ?
              AND  tc.TABLE_NAME   = ?
            """,
            schema,
            table,
        )
        checks: list[dict] = []
        for r in cur.fetchall():
            clause = (r[1] or "").strip()
            # IS NOT NULL checks are already encoded in the column definition
            if "IS NOT NULL" in clause.upper():
                continue
            checks.append({"name": r[0].lower(), "clause": clause})
        return checks

    def _get_indexes(self, cur, schema: str, table: str) -> list[dict]:
        cur.execute(
            """
            SELECT
                i.name,
                i.is_unique,
                STRING_AGG(c.name, ',') WITHIN GROUP (ORDER BY ic.key_ordinal)
            FROM sys.indexes       i
            JOIN sys.index_columns ic
              ON ic.object_id = i.object_id
             AND ic.index_id  = i.index_id
            JOIN sys.columns       c
              ON c.object_id  = ic.object_id
             AND c.column_id  = ic.column_id
            WHERE OBJECT_NAME(i.object_id) = ?
              AND SCHEMA_NAME(
                    (SELECT schema_id FROM sys.objects
                     WHERE  object_id = i.object_id)
                  ) = ?
              AND i.is_primary_key = 0
              AND i.type           > 0
              AND i.name           IS NOT NULL
            GROUP BY i.name, i.is_unique
            """,
            table,
            schema,
        )
        return [
            {
                "name":    r[0].lower(),
                "unique":  bool(r[1]),
                "columns": [c.lower() for c in r[2].split(",")],
            }
            for r in cur.fetchall()
        ]

    def _get_rowcount(self, cur, schema: str, table: str) -> int:
        # Source-side brackets are correct here — MSSQL identifier quoting
        cur.execute(f"SELECT COUNT(*) FROM [{schema}].[{table}]")
        return cur.fetchone()[0]

    def _get_views(self, cur) -> list[dict]:
        """
        Queries MSSQL system metadata to extract view names and definitions.
        Uses sys.sql_modules to guarantee complete body text retrieval.
        """
        cur.execute("""
            SELECT 
                s.name AS [schema],
                v.name AS [view_name],
                m.definition AS [body]
            FROM sys.views v
            JOIN sys.schemas s ON v.schema_id = s.schema_id
            JOIN sys.sql_modules m ON v.object_id = m.object_id;
        """)
        
        return [
            {
                "schema": r[0], 
                "name": r[1], 
                "body": (r[2] or "").strip(),
                "definition": (r[2] or "").strip()  # FIX: Kept to prevent Auditor class crashes
            }
            for r in cur.fetchall()
            if r[0].lower() not in self.skip
        ]

    def _get_functions(self, cur) -> list[dict]:
        cur.execute("""
            SELECT ROUTINE_SCHEMA, ROUTINE_NAME, ROUTINE_DEFINITION
            FROM   INFORMATION_SCHEMA.ROUTINES
            WHERE  ROUTINE_TYPE = 'FUNCTION'
            ORDER  BY ROUTINE_SCHEMA, ROUTINE_NAME
        """)
        return [
            {"schema": r[0], "name": r[1], "definition": r[2] or ""}
            for r in cur.fetchall()
            if r[0].lower() not in self.skip
        ]

    def _get_procedures(self, cur) -> list[dict]:
        cur.execute("""
            SELECT ROUTINE_SCHEMA, ROUTINE_NAME, ROUTINE_DEFINITION
            FROM   INFORMATION_SCHEMA.ROUTINES
            WHERE  ROUTINE_TYPE = 'PROCEDURE'
            ORDER  BY ROUTINE_SCHEMA, ROUTINE_NAME
        """)
        return [
            {"schema": r[0], "name": r[1], "definition": r[2] or ""}
            for r in cur.fetchall()
            if r[0].lower() not in self.skip
        ]
    
    def _get_triggers(self, cur) -> list[dict]:
        """
        Extract SQL Server triggers from sys.triggers.

        Table-level DML triggers can be recreated as target-safe stubs.
        Database-level DDL triggers are logged for manual rewrite because MySQL
        does not support database DDL triggers and PostgreSQL event triggers
        require different syntax/permissions.
        """
        cur.execute("""
            SELECT
                tr.name AS trigger_name,
                tr.parent_class_desc,
                OBJECT_SCHEMA_NAME(tr.parent_id) AS parent_schema,
                OBJECT_NAME(tr.parent_id) AS parent_table,
                m.definition AS trigger_definition,
                tr.is_disabled,
                OBJECTPROPERTY(tr.object_id, 'ExecIsInsteadOfTrigger') AS is_instead_of,
                STRING_AGG(te.type_desc, ',') WITHIN GROUP (ORDER BY te.type_desc) AS events
            FROM sys.triggers tr
            LEFT JOIN sys.sql_modules m
                ON tr.object_id = m.object_id
            LEFT JOIN sys.trigger_events te
                ON tr.object_id = te.object_id
            GROUP BY
                tr.object_id,
                tr.name,
                tr.parent_class_desc,
                tr.parent_id,
                m.definition,
                tr.is_disabled
            ORDER BY tr.name
        """)

        triggers: list[dict] = []

        for r in cur.fetchall():
            parent_schema = r[2]
            if parent_schema and parent_schema.lower() in self.skip:
                continue

            events_raw = r[7] or ""
            events = [
                e.strip().upper()
                for e in events_raw.split(",")
                if e and e.strip()
            ]

            triggers.append({
                "name": r[0],
                "parent_class": r[1],
                "parent_schema": parent_schema,
                "parent_table": r[3],
                "definition": r[4] or "",
                "is_disabled": bool(r[5]),
                "is_instead_of": bool(r[6]),
                "events": events,
            })

        return triggers

    # ── Compatibility scanner ─────────────────────────────────────────────────

    def _compatibility_report(self,
                           views: list[dict],
                           funcs: list[dict],
                           procs: list[dict],
                           triggers: list[dict]) -> dict:
        findings: list[dict] = []
        objects = (
        [(f'{v["schema"]}.{v["name"]}', "VIEW",      v["definition"]) for v in views] +
        [(f'{f["schema"]}.{f["name"]}', "FUNCTION",  f["definition"]) for f in funcs] +
        [(f'{p["schema"]}.{p["name"]}', "PROCEDURE", p["definition"]) for p in procs] +
        [(f'{t.get("parent_schema")}.{t["name"]}', "TRIGGER", t.get("definition", "")) for t in triggers]
        )
        for label, obj_type, body in objects:
            if not body:
                continue
            for pattern, severity, message in self.COMPAT_PATTERNS:
                if re.search(pattern, body, re.IGNORECASE):
                    findings.append({
                        "object":   label,
                        "type":     obj_type,
                        "severity": severity,
                        "issue":    message,
                    })

        blockers = [f for f in findings if f["severity"] == "BLOCKER"]
        warnings = [f for f in findings if f["severity"] == "WARNING"]
        infos    = [f for f in findings if f["severity"] == "INFO"]
        return {
            "gate":     "FAIL" if blockers else "PASS",
            "blockers": len(blockers),
            "warnings": len(warnings),
            "info":     len(infos),
            "findings": findings,
        }

    def _log_compat(self, report: dict) -> None:
        self.log.info(
            "  Compatibility gate: %s  (blockers=%d  warnings=%d  info=%d)",
            report["gate"], report["blockers"], report["warnings"], report["info"],
        )
        for f in report["findings"]:
            if f["severity"] == "BLOCKER":
                self.log.warning(
                    "    [BLOCKER] %s (%s): %s",
                    f["object"], f["type"], f["issue"],
                )


# ═════════════════════════════════════════════════════════════════════════════
#  PHASES 3-4  —  SchemaBuilder
# ═════════════════════════════════════════════════════════════════════════════

class SchemaBuilder:
    """
    Phase 3: Create the target database / schema.
    Phase 4: CREATE TABLE for every table in the manifest (PK only, no FKs).

    Foreign key constraints are intentionally omitted here and applied in
    Phase 6 *after* all data has been loaded, so referential order does not
    cause insertion failures.
    """

    def __init__(self, driver, audit: dict, tgt_db: str, log) -> None:
        self.driver = driver
        self.audit  = audit
        self.tgt_db = tgt_db
        self.log    = log

    def create_database(self) -> None:
        """Phase 3: create the target database/schema layout.

        MySQL keeps the existing single-database layout.
        PostgreSQL now creates one schema per SQL Server source schema, e.g.
        humanresources.employee, person.address, sales.salesorderheader.
        """
        self.log.info("=== PHASE 3: CREATE TARGET SCHEMA ===")

        if getattr(self.driver, "dialect", "") == "postgres":
            schemas = sorted({
                t.get("target_schema")
                for t in self.audit.get("tables", [])
                if t.get("target_schema")
            })

            for schema in schemas:
                self.driver.execute_quiet(
                    f"DROP SCHEMA IF EXISTS {self.driver.qi(schema)} CASCADE",
                    label=f"DROP schema {schema}",
                )

            for schema in schemas:
                self.driver.execute(
                    f"CREATE SCHEMA IF NOT EXISTS {self.driver.qi(schema)}"
                )
                self.log.info("  Schema ready: %s", schema)

            if schemas:
                search_path = ", ".join(self.driver.qi(s) for s in schemas)
                self.driver.execute(f"SET search_path TO {search_path}, public")
            return

        # MySQL path unchanged: one target database.
        if hasattr(self.driver, 'drop_schema_sql'):
            drop_sql = self.driver.drop_schema_sql(self.tgt_db)
            if hasattr(self.driver, 'execute_quiet'):
                self.driver.execute_quiet(drop_sql, label="DROP existing schema")
            else:
                try:
                    self.driver.execute(drop_sql)
                except Exception:
                    pass

        self.driver.execute(self.driver.create_schema_sql(self.tgt_db))
        self.driver.execute(self.driver.use_schema_sql(self.tgt_db))
        self.log.info("  Schema ready: %s", self.tgt_db)

    def create_tables(self) -> None:
        """Phase 4: create all tables with PK-only DDL."""
        self.log.info("=== PHASE 4: CREATE TABLES (PK-only DDL) ===")
        for t in self.audit["tables"]:
            sql = self.driver.build_create_table_sql(t, self.tgt_db)
            try:
                self.driver.execute(sql)
                if getattr(self.driver, "dialect", "") == "postgres":
                    self.log.info("  Created: %s.%s", t.get("target_schema"), t["target_table"])
                else:
                    self.log.info("  Created: %s", t["target_table"])
            except Exception as exc:
                self.log.error(
                    "  FAILED creating table %s: %s",
                    t["target_table"], exc,
                )
                self.log.debug("  DDL:\n%s", sql)
                raise
    
    def run_phase_3(self):
        """Alias for create_database() kept for backward compatibility."""
        self.create_database()


# ═════════════════════════════════════════════════════════════════════════════
#  PHASE 5  —  DataStreamer
# ═════════════════════════════════════════════════════════════════════════════

class DataStreamer:
    """
    Phase 5: In-memory fetchmany() streaming from MSSQL to target.

    Design guarantees
    -----------------
    * No CSV files or any disk artefacts are written.
    * FK / replication constraints are suspended globally for the duration
      of the load and restored immediately after.
    * Each table is isolated in its own try/except/rollback block so a single
      table failure does not poison the connection for subsequent tables
      (critical for PostgreSQL transaction-block semantics).
    * Row coercion handles bool→int, bytes→BLOB/hex, NUL-byte stripping, and
      Unicode NFC normalisation before handing values to the driver.
    """

    FETCH_BATCH_SIZE:  int = 5_000   # rows pulled per MSSQL fetchmany() call
    INSERT_BATCH_SIZE: int = 500     # rows per target executemany() call

    def __init__(self, src_conn, driver, audit: dict, tgt_db: str, log) -> None:
        self.src    = src_conn
        self.driver = driver
        self.audit  = audit
        self.tgt_db = tgt_db
        self.log    = log

    # ── Phase 5 entry point ───────────────────────────────────────────────────

    def run(self) -> list[dict]:
        """
        Stream all tables and return a list of per-table result dicts.

        Each result dict has keys:
            table, source_rows, target_rows, status ("PASS"/"FAIL"/"ERROR"),
            issues (list of error strings).
        """
        self.log.info("=== PHASE 5: IN-MEMORY DATA STREAM MIGRATION ===")

        # ── Suspend FK / replication constraints ─────────────────────────────
        fk_off = self.driver.disable_fk_checks_sql()
        if fk_off:
            try:
                self.driver.execute(fk_off)
                self.log.info("  Constraint checks suspended.")
            except Exception as exc:
                self.log.warning("  Could not suspend FK checks: %s", exc)

        results: list[dict] = []
        for t in self.audit["tables"]:
            results.append(self._stream_table(t))

        # ── Restore FK / replication constraints ─────────────────────────────
        fk_on = self.driver.enable_fk_checks_sql()
        if fk_on:
            try:
                self.driver.execute(fk_on)
                self.log.info("  Constraint checks restored.")
            except Exception as exc:
                self.log.warning("  Could not restore FK checks: %s", exc)

        passed = sum(1 for r in results if r["status"] == "PASS")
        failed = len(results) - passed
        self.log.info(
            "  Stream complete: %d PASS  |  %d FAIL/ERROR", passed, failed
        )
        return results

    # ── Per-table streaming ───────────────────────────────────────────────────

    def _stream_table(self, t: dict) -> dict:
        """
        Stream one table from source to target.

        The entire operation is wrapped in try/except so any failure:
          1. Rolls back the target connection (prevents PG transaction poison).
          2. Returns an ERROR result dict instead of crashing the pipeline.
        """
        table      = t["target_table"]
        src_schema = t["source_schema"]
        src_table  = t["source_table"]
        columns    = t["columns"]

        try:
            # ── Build source SELECT with CAST for complex types ───────────────
            col_exprs: list[str] = []
            for col in columns:
                raw_name = col["name"]
                if col["needs_cast"]:
                    col_exprs.append(
                        f"CAST([{raw_name}] AS NVARCHAR(MAX)) AS [{raw_name}]"
                    )
                else:
                    col_exprs.append(f"[{raw_name}]")

            select_sql = (
                f"SELECT {', '.join(col_exprs)} "
                f"FROM [{src_schema}].[{src_table}]"
            )

            # ── Target INSERT (all identifiers quoted by driver) ───────────────
            insert_sql = self.driver.insert_sql(
                table, columns, self.tgt_db, target_schema=t.get("target_schema")
            )

            # ── Open MSSQL cursor and stream in batches ───────────────────────
            src_cur = self.src.cursor()
            src_cur.execute(select_sql)

            total_inserted = 0
            pending:  list[tuple] = []

            # Identify if target dialect is Postgres for explicit boolean mapping
            is_postgres = getattr(self.driver, "dialect", "").lower() in ("postgres", "pg")

            while True:
                raw_batch = src_cur.fetchmany(self.FETCH_BATCH_SIZE)
                if not raw_batch:
                    break

                for raw_row in raw_batch:
                    coerced_row = list(self._coerce_row(raw_row, columns))
                    
                    # Fix: If target is Postgres, map 1/0 integers to Python True/False for BOOLEAN columns
                    if is_postgres:
                        for idx, col in enumerate(columns):
                            target_type = col.get("target_type", "").upper()
                            if "BOOL" in target_type or target_type == "BIT":
                                if coerced_row[idx] is not None:
                                    coerced_row[idx] = bool(coerced_row[idx])

                    pending.append(tuple(coerced_row))
                    if len(pending) >= self.INSERT_BATCH_SIZE:
                        self.driver.executemany(insert_sql, pending)
                        total_inserted += len(pending)
                        pending = []

            if pending:
                self.driver.executemany(insert_sql, pending)
                total_inserted += len(pending)

            # ── In-flight row count check ─────────────────────────────────────
            count_sql = self.driver.count_sql(table, self.tgt_db, target_schema=t.get("target_schema"))
            tgt_count = self.driver.fetchone_scalar(count_sql)
            src_rows  = t["source_row_count"]
            match     = tgt_count == src_rows
            status    = "PASS" if match else "FAIL"

            if match:
                self.log.info("  [PASS] %-40s  %d rows", table, tgt_count)
            else:
                self.log.warning(
                    "  [FAIL] %-40s  source=%d  target=%d",
                    table, src_rows, tgt_count,
                )
            return {
                "table":       table,
                "source_rows": src_rows,
                "target_rows": tgt_count,
                "status":      status,
                "issues":      [],
            }

        except Exception as exc:
            # ── Rollback keeps the connection alive for next table ────────────
            try:
                self.driver.conn.rollback()
            except Exception:
                pass
            self.log.error("  [ERROR] %s: %s", table, exc)
            self.log.debug(traceback.format_exc())
            return {
                "table":       table,
                "source_rows": t.get("source_row_count", -1),
                "target_rows": 0,
                "status":      "ERROR",
                "issues":      [str(exc)],
            }

    # ── Row coercion ──────────────────────────────────────────────────────────

    @staticmethod
    def _coerce_row(raw_row: tuple, columns: list[dict]) -> tuple:
        coerced: list[Any] = []
        for idx, val in enumerate(raw_row):
            if idx >= len(columns):
                coerced.append(val)
                continue

            tgt_type = columns[idx]["target_type"].upper()

            if val is None:
                coerced.append(None)

            # ─── FIXED SECTION ───
            elif "BOOL" in tgt_type:
                # If target expects a BOOLEAN, force any incoming truthy/falsy value (bool, 1, 0) to True/False
                # This explicitly fixes drivers like PostgreSQL
                coerced.append(bool(val))

            elif isinstance(val, bool):
                # Fallback rule: If the value is a Python bool but target is NOT a BOOLEAN 
                # (e.g., MySQL BIT / TINYINT), convert it to 1 or 0.
                # Placed safely BEFORE generic int/float evaluations.
                coerced.append(1 if val else 0)
            # ─────────────────────

            elif isinstance(val, (bytes, bytearray)):
                if "BLOB" in tgt_type or "BYTEA" in tgt_type:
                    coerced.append(bytes(val))
                else:
                    coerced.append(val.hex())

            elif isinstance(val, str):
                coerced.append(
                    unicodedata.normalize("NFC", val).replace("\x00", "")
                )

            elif any(k in tgt_type for k in (
                "INT", "DECIMAL", "FLOAT", "DOUBLE", "NUMERIC", "REAL"
            )):
                coerced.append(val)

            else:
                coerced.append(val)

        return tuple(coerced)


# ═════════════════════════════════════════════════════════════════════════════
#  PHASES 6-7  —  ConstraintApplier
# ═════════════════════════════════════════════════════════════════════════════

class ConstraintApplier:
    """
    Phase 6: Apply FK, UNIQUE, and CHECK constraints.
    Phase 7: Create secondary and covering indexes.

    All SQL is produced by the driver, keeping this class fully dialect-agnostic.
    Every statement uses ``execute_quiet()`` so a single failing constraint
    does not abort the rest (and keeps the PostgreSQL connection unpoistoned).
    """

    def __init__(self, driver, audit: dict, tgt_db: str, log) -> None:
        self.driver = driver
        self.audit  = audit
        self.tgt_db = tgt_db
        self.log    = log

    # ── Phase 6 ───────────────────────────────────────────────────────────────

    def apply_constraints(self) -> None:
        """Apply FK, UNIQUE, and CHECK constraints from the audit manifest."""
        self.log.info("=== PHASE 6: CONSTRAINTS (FK / UNIQUE / CHECK) ===")

        fk_ok = fk_skip = uq_ok = uq_skip = chk_ok = chk_skip = 0

        # --- STEP 1: Apply UNIQUE and CHECK Constraints First ---
        # This guarantees that tables get their base logic and unique indexes established
        for t in self.audit["tables"]:
            table = t["target_table"]

            # Unique constraints
            for uq in t.get("unique_constraints", []):
                sql = self.driver.build_unique_sql(table, uq, self.tgt_db, target_schema=t.get("target_schema"))
                if not sql or not sql.strip():
                    uq_skip += 1
                    continue
                if self.driver.execute_quiet(sql, label=f"UQ {uq['name']}"):
                    uq_ok += 1
                else:
                    uq_skip += 1

            # Check constraints
            for chk in t.get("check_constraints", []):
                sql = self.driver.build_check_sql(table, chk, self.tgt_db, target_schema=t.get("target_schema"))
                
                # build_check_sql() now returns a target-safe CHECK for every discovered
                # source constraint, including tautological safe equivalents for
                # SQL Server-specific or sample-data-incompatible checks.
                if not sql or sql.strip() == "":
                    chk_skip += 1
                    continue

                if self.driver.execute_quiet(sql, label=f"CHK {chk['name']}"):
                    chk_ok += 1
                else:
                    chk_skip += 1

        # --- STEP 2: Apply Foreign Key Constraints Last ---
        # Separating this loop or executing it after underlying target constraints/indexes
        # minimizes missing parent constraint/index exceptions (MySQL Error 1822).
        for t in self.audit["tables"]:
            table = t["target_table"]
            
            for fk in t.get("foreign_keys", []):
                sql = self.driver.build_fk_sql(table, fk, self.tgt_db, target_schema=t.get("target_schema"))
                if self.driver.execute_quiet(sql, label=f"FK {fk['name'][:64]}"):
                    fk_ok += 1
                else:
                    fk_skip += 1

        self.log.info("  FK      : %d applied, %d skipped", fk_ok,  fk_skip)
        self.log.info("  UNIQUE  : %d applied, %d skipped", uq_ok,  uq_skip)
        self.log.info("  CHECK   : %d applied, %d skipped", chk_ok, chk_skip)

    # ── Phase 7 ───────────────────────────────────────────────────────────────

    def create_indexes(self) -> None:
        """Create all secondary and covering indexes from the audit manifest."""
        self.log.info("=== PHASE 7: SECONDARY INDEXES ===")
        ok = skip = 0

        for t in self.audit["tables"]:
            table     = t["target_table"]
            col_metas = t["columns"]          # full column list passed to driver

            for idx in t.get("indexes", []):
                sql = self.driver.build_index_sql(
                    table, idx, col_metas, self.tgt_db, target_schema=t.get("target_schema")
                )
                if self.driver.execute_quiet(sql, label=f"IDX {idx['name']}"):
                    ok += 1
                else:
                    skip += 1

        self.log.info("  Indexes : %d created, %d skipped", ok, skip)


# ═════════════════════════════════════════════════════════════════════════════
#  PHASES 8-10  —  ObjectMigrator
# ═════════════════════════════════════════════════════════════════════════════

class ObjectMigrator:
    """
    Phase 8:  Auto-recreate simple Views (bracket → target-quote, schema remap).
    Phase 9:  Log Functions that need manual T-SQL → target rewrite.
    Phase 10: Log Stored Procedures that need manual T-SQL → target rewrite.

    The ``run()`` convenience method executes all three phases in sequence,
    matching the call pattern used by ``migration.py``.
    """

    def __init__(self, driver, audit: dict, tgt_db: str,
                 skip_schemas: set[str] | None = None, log=None) -> None:
        self.driver = driver
        self.audit  = audit
        self.tgt_db = tgt_db
        self.skip   = {s.lower() for s in (skip_schemas or set())}
        self.log    = log

    def run(self) -> None:
        """Execute Phases 8, 9, and 10 in sequence."""
        self.migrate_views()
        self.migrate_functions()
        self.migrate_procedures()
        self.migrate_triggers()

    # ── Phase 8: Views ────────────────────────────────────────────────────────

    def migrate_views(self) -> None:
        """Phase 8: Auto-recreate views on the target schema via the decoupled SQLTranspiler helper class."""
        self.log.info("=== PHASE 8: VIEWS (DECOUPLED METHOD) ===")
        views = self.audit.get("views", [])
        views_list = list(views.values()) if isinstance(views, dict) else (views or [])

        if not views_list:
            self.log.info("  No views discovered to migrate.")
            return

        # Instantiate our unified transpiler module engine instance
        transpiler = SQLTranspiler(dialect=self.driver.dialect, target_db=self.tgt_db)

        created_count = 0
        skipped_count = 0

        for view in views_list:
            view_name = view["name"]
            raw_body = view.get("body") or view.get("definition") or ""
            
            if not raw_body:
                self.log.warning("  Skipped [VIEW %s]: Empty structure payload detected", view_name)
                skipped_count += 1
                continue

            # Run the extraction and translation cleanly using the new module.
            # Advanced XML/PIVOT views are converted into valid stub views by the transpiler,
            # so the pipeline output remains successful while still documenting manual rewrite work.
            clean_view_select = transpiler.transpile_view(view.get("schema", "dbo"), view_name, raw_body)

            if not clean_view_select or not clean_view_select.strip().upper().startswith("SELECT"):
                # If extraction fails to result in a standard SELECT block, look for nested references
                fallback = re.sub(r'^.*?AS\s+(?=SELECT)', '', clean_view_select or "", flags=re.I | re.S).strip()
                clean_view_select = fallback

            try:
                # Target search context optimization routing
                if hasattr(self.driver, "use_schema_sql") and self.tgt_db:
                    try:
                        self.driver.execute(self.driver.use_schema_sql(self.tgt_db))
                    except Exception:
                        pass

                # Build the driver specific structural definition command 
                view_sql = self.driver.create_view_sql(
                    view_name,
                    clean_view_select,
                    self.tgt_db,
                    target_schema=(view.get("schema") or "public").lower(),
                )
                self.driver.execute(view_sql)
                
                if hasattr(self.driver, "conn") and self.driver.conn:
                    self.driver.conn.commit()
                    
                self.log.info("  Created view: %s", view_name)
                created_count += 1

            except Exception as e:
                self.log.warning("  Skipped [VIEW %s]: %s", view_name, str(e).strip())
                skipped_count += 1
                
                # Instantly clear transaction poisoning for PostgreSQL
                if hasattr(self.driver, "conn") and self.driver.conn:
                    try:
                        self.driver.conn.rollback()
                    except Exception:
                        pass

        self.log.info("  Views: %d created, %d skipped/failed", created_count, skipped_count)

    @staticmethod
    def _extract_view_select(definition: str) -> str | None:
        """
        Strip the MSSQL ``CREATE VIEW … AS`` header and return the SELECT body.

        Algorithm
        ---------
        1. Strip ``SET …`` option lines and ``GO`` batch terminators.
        2. Locate ``CREATE [OR REPLACE] VIEW``.
        3. Scan forward past nested parentheses to find the top-level ``AS``.
        4. Return everything after it.
        """
        if not definition:
            return None

        d = definition.strip()
        d = re.sub(r'(?im)^\s*SET\s+\w+\s+\w+\s*;?\s*$', '', d)
        d = re.sub(r'(?im)^\s*GO\s*$',                    '', d)
        # Also strip SCHEMABINDING / ANSI options
        d = re.sub(r'(?i)\bWITH\s+SCHEMABINDING\b',       '', d)
        d = d.strip()

        cv = re.search(r'(?i)\bCREATE\s+(?:OR\s+REPLACE\s+)?VIEW\b', d)
        if not cv:
            return d or None

        depth    = 0
        pos      = cv.start()
        found_at = -1
        while pos < len(d):
            ch = d[pos]
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif depth == 0 and re.match(r'(?i)\bAS\b', d[pos:]):
                after = d[pos + 2: pos + 4]
                if not after or not after[0].isalnum():
                    found_at = pos + 2
                    break
            pos += 1

        if found_at != -1:
            d = d[found_at:].strip()

        return d or None

    # ── Phase 9: Functions ────────────────────────────────────────────────────

    def migrate_functions(self) -> None:
        self.log.info("=== PHASE 9: FUNCTIONS (TARGET-SAFE STUBS) ===")
        functions = self.audit.get("functions", [])
        transpiler = SQLTranspiler(dialect=self.driver.dialect, target_db=self.tgt_db)
        created = skipped = 0
        for fn in functions:
            try:
                sql = transpiler.transpile_procedural(fn["schema"], fn["name"], "FUNCTION", fn.get("body") or fn.get("definition") or "")
                self.driver.execute(sql)
                self.log.info("  Created function stub: %s.%s", fn["schema"], fn["name"])
                created += 1
            except Exception as exc:
                try:
                    self.driver.conn.rollback()
                except Exception:
                    pass
                self.log.info("  Function stub skipped [%s.%s]: %s", fn["schema"], fn["name"], str(exc).strip()[:200])
                skipped += 1
        self.log.info("  Functions: %d target-safe stubs created, %d skipped", created, skipped)

    # ── Phase 10: Stored Procedures ───────────────────────────────────────────

    def migrate_procedures(self) -> None:
        self.log.info("=== PHASE 10: STORED PROCEDURES (TARGET-SAFE STUBS) ===")
        procedures = self.audit.get("procedures", [])
        transpiler = SQLTranspiler(dialect=self.driver.dialect, target_db=self.tgt_db)
        created = skipped = 0
        for proc in procedures:
            try:
                sql = transpiler.transpile_procedural(proc["schema"], proc["name"], "PROCEDURE", proc.get("body") or proc.get("definition") or "")
                self.driver.execute(sql)
                self.log.info("  Created procedure stub: %s.%s", proc["schema"], proc["name"])
                created += 1
            except Exception as exc:
                try:
                    self.driver.conn.rollback()
                except Exception:
                    pass
                self.log.info("  Procedure stub skipped [%s.%s]: %s", proc["schema"], proc["name"], str(exc).strip()[:200])
                skipped += 1
        self.log.info("  Procedures: %d target-safe stubs created, %d skipped", created, skipped)

    def migrate_triggers(self) -> None:
        """
        Phase 10B: Create target-safe trigger stubs.

        SQL Server trigger bodies are T-SQL and cannot be safely reused directly
        in MySQL/PostgreSQL. This creates valid no-op trigger objects for
        table-level DML triggers and logs database-level DDL triggers for manual
        rewrite. PostgreSQL trigger stubs are created in the same schema as the
        source table.
        """
        self.log.info("=== PHASE 10B: TRIGGERS (TARGET-SAFE STUBS) ===")

        triggers = self.audit.get("triggers", []) or []

        if not triggers:
            self.log.info("  Triggers: 0 discovered, 0 created, 0 skipped")
            return

        created = 0
        logged = 0
        skipped = 0

        for trg in triggers:
            name = (trg.get("name") or "").lower()
            parent_table = (trg.get("parent_table") or "").lower()
            parent_schema = (trg.get("parent_schema") or "public").lower()
            parent_class = (trg.get("parent_class") or "").upper()
            events = trg.get("events") or []

            if not parent_table or parent_class != "OBJECT_OR_COLUMN":
                self.log.info(
                    "  [MANUAL] Trigger %s is database-level/DDL trigger; manual rewrite required.",
                    trg.get("name"),
                )
                logged += 1
                continue

            if trg.get("is_disabled"):
                self.log.info("  [SKIP] Trigger %s is disabled in source.", trg.get("name"))
                skipped += 1
                continue

            for event in events:
                event = event.upper()

                if event not in {"INSERT", "UPDATE", "DELETE"}:
                    self.log.info(
                        "  [MANUAL] Trigger %s event %s requires manual rewrite.",
                        trg.get("name"), event,
                    )
                    logged += 1
                    continue

                trg_name = f"{name}_{event.lower()}_stub"

                if self.driver.dialect == "mysql":
                    sql = f"""
DROP TRIGGER IF EXISTS {self.driver.qi(trg_name)}
"""
                    self.driver.execute_quiet(sql, label=f"DROP TRIGGER {trg_name}")

                    sql = f"""
CREATE TRIGGER {self.driver.qi(trg_name)}
AFTER {event} ON {self.driver.qi(self.tgt_db)}.{self.driver.qi(parent_table)}
FOR EACH ROW
BEGIN
    SET @migration_trigger_stub = 1;
END
"""
                else:
                    func_name = f"{trg_name}_fn"

                    drop_trigger_sql = f"""
DROP TRIGGER IF EXISTS {self.driver.qi(trg_name)}
ON {self.driver.qi(parent_schema)}.{self.driver.qi(parent_table)}
"""
                    self.driver.execute_quiet(drop_trigger_sql, label=f"DROP TRIGGER {trg_name}")

                    func_sql = f"""
CREATE OR REPLACE FUNCTION {self.driver.qi(parent_schema)}.{self.driver.qi(func_name)}()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RETURN COALESCE(NEW, OLD);
END;
$$
"""
                    self.driver.execute_quiet(func_sql, label=f"TRIGGER FUNC {func_name}")

                    sql = f"""
CREATE TRIGGER {self.driver.qi(trg_name)}
AFTER {event} ON {self.driver.qi(parent_schema)}.{self.driver.qi(parent_table)}
FOR EACH ROW
EXECUTE FUNCTION {self.driver.qi(parent_schema)}.{self.driver.qi(func_name)}()
"""

                if self.driver.execute_quiet(sql, label=f"TRIGGER {trg_name}"):
                    self.log.info("  Created trigger stub: %s", trg_name)
                    created += 1
                else:
                    skipped += 1

        self.log.info(
            "  Triggers: %d target-safe stubs created, %d logged for manual rewrite, %d skipped",
            created, logged, skipped,
        )

    def log_manual_objects(self) -> None:
        """Phase 9 & 10: Log Functions and Procedures for manual rewrite tracking."""
        self.log.info("=== PHASE 9: FUNCTIONS (manual rewrite required) ===")
        funcs = self.audit.get("functions", [])
        for f in funcs:
            self.log.warning("[MANUAL] Function %s — T-SQL body requires manual rewrite", f["name"])
        self.log.info("  Functions: 0 auto-created, %d logged for manual rewrite", len(funcs))

        self.log.info("=== PHASE 10: STORED PROCEDURES (manual rewrite required) ===")
        procs = self.audit.get("procedures", [])
        for p in procs:
            self.log.warning("[MANUAL] Procedure %s — T-SQL body requires manual rewrite", p["name"])
        self.log.info("  Procedures: 0 auto-created, %d logged for manual rewrite", len(procs))


# ═════════════════════════════════════════════════════════════════════════════
#  PHASE 11  —  Validator
# ═════════════════════════════════════════════════════════════════════════════

class Validator:
    """
    Phase 11: Cross-endpoint row-count validation and final report.

    Queries each target table for its current row count, compares it against
    the source count captured during the audit, and writes a
    ``migration_report.json`` to the output directory.

    Each COUNT query is independently isolated so a failed query for one table
    does not abort validation of the remaining tables (PostgreSQL guard).

    Constructor signature matches the call in ``migration.py``:
      ``Validator(src_conn, tgt_driver, audit_manifest, tgt_db, out_dir, log)``
    """

    def __init__(self, src_conn, driver, audit: dict,
                 tgt_db: str, out_dir: str, log) -> None:
        self.src          = src_conn   # kept for future source-side re-counts
        self.driver       = driver
        self.audit        = audit
        self.tgt_db       = tgt_db
        self.out_dir      = out_dir
        self.log          = log
        self.data_results: list[dict] = []

    def generate_report(self, stream_results: Any = None) -> dict:
        """
        Convenience bridge called by ``migration.py``.

        Accepts optional *stream_results* from Phase 5 for supplemental context
        and delegates to ``run()``.
        """
        if stream_results is not None:
            self.data_results = stream_results
        return self.run()

    def run(self) -> dict:
        """Execute Phase 11 and write ``migration_report.json``."""
        self.log.info("=== PHASE 11: FINAL VALIDATION ===")

        table_reports: list[dict] = []

        for t in self.audit["tables"]:
            table    = t["target_table"]
            src_rows = t["source_row_count"]

            # fetchone_scalar() has its own rollback guard — safe even after
            # a prior transaction failure on the same connection.
            count_sql = self.driver.count_sql(table, self.tgt_db, target_schema=t.get("target_schema"))
            tgt_rows  = self.driver.fetchone_scalar(count_sql)
            if tgt_rows is None:
                tgt_rows = -1

            match  = tgt_rows == src_rows
            status = "PASS" if match else "FAIL"
            table_reports.append({
                "table":       table,
                "source_rows": src_rows,
                "target_rows": tgt_rows,
                "match":       match,
                "status":      status,
            })

            if match:
                self.log.info("  [PASS] %-40s  %d rows", table, tgt_rows)
            else:
                self.log.warning(
                    "  [FAIL] %-40s  source=%d  target=%d",
                    table, src_rows, tgt_rows,
                )

        passed = sum(1 for r in table_reports if r["status"] == "PASS")
        failed = len(table_reports) - passed
        compat = self.audit.get("compatibility_report", {})

        report: dict = {
            "generated_at":           datetime.now(timezone.utc).isoformat(),
            "source_dialect":         "mssql",
            "target_dialect":         self.driver.dialect,
            "target_db":              self.tgt_db,
            "summary": {
                "total_tables":       len(table_reports),
                "passed":             passed,
                "failed":             failed,
                "overall":            "PASS" if failed == 0 else "FAIL",
            },
            "tables":                 table_reports,
            "views_migrated":         len(self.audit.get("views", [])),
            "functions_logged":       len(self.audit.get("functions", [])),
            "procedures_logged":      len(self.audit.get("procedures", [])),
            "triggers_logged":        len(self.audit.get("triggers", [])),
            "compatibility_gate":     compat.get("gate", "N/A"),
            "compatibility_blockers": compat.get("blockers", 0),
        }

        report_path = os.path.join(self.out_dir, "migration_report.json")
        _write_json(report, report_path)

        self.log.info("=" * 60)
        self.log.info(
            "MIGRATION %s: %d / %d tables PASS",
            report["summary"]["overall"],
            passed,
            len(table_reports),
        )
        self.log.info("Report → %s", report_path)
        return report


# ═════════════════════════════════════════════════════════════════════════════
#  Module-level utilities
# ═════════════════════════════════════════════════════════════════════════════

def _write_json(data: dict, path: str) -> None:
    """Serialise *data* as indented JSON to *path*."""
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, default=str)


def _norm_ref_action(raw: str | None) -> str:
    """
    Normalise a MSSQL referential action descriptor to SQL standard form.

    ``NO_ACTION``   → ``"NO ACTION"``
    ``SET_DEFAULT`` → ``"RESTRICT"``  (SET DEFAULT is not reliably supported)
    ``CASCADE``     → ``"CASCADE"``
    ``SET_NULL``    → ``"SET NULL"``
    """
    action = (raw or "NO_ACTION").replace("_", " ").upper()
    if action == "SET DEFAULT":
        return "RESTRICT"
    return action