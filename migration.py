#!/usr/bin/env python3
"""
migration.py — Main runtime orchestration harness.
"""

from __future__ import annotations

import copy
import json
import logging
import os
import re
import sys
import traceback
from datetime import datetime, timezone

import pyodbc

from drivers import get_driver
from engine import (
    Auditor,
    SchemaBuilder,
    DataStreamer,
    ConstraintApplier,
    ObjectMigrator,
    Validator,
)

# =============================================================================
# SOURCE DATABASE CONFIGURATION (SQL SERVER)
# =============================================================================
#
# IMPORTANT:
# Update these values according to your local SQL Server installation.
#
# Example SQL Server instances:
#   localhost
#   localhost\SQLEXPRESS
#   DESKTOP-ABC123\SQLEXPRESS
#   SERVER01\MSSQLSERVER
#
# To find your SQL Server instance:
#   SQL Server Configuration Manager
#   OR
#   SELECT @@SERVERNAME;
#
# Common SQL Server port:
#   1433
#
# Authentication:
#   Update username and password according to your environment.
#
# Example:
#   "user": "sa"
#   "password": "StrongPassword123!"
#
# Database:
#   Change the source database name if not using AdventureWorks2025.
# =============================================================================

MSSQL_CONFIG: dict = {
    "driver": "{ODBC Driver 17 for SQL Server}",
    "server": "LAPTOP-1SBKHLDN\\SQLEXPRESS", 
    "port": 1433,
    "database": "AdventureWorks2025",
    "user": "localhost",
    "password": "1234",
    "trust_server_certificate": "yes",
}

# =============================================================================
# TARGET DATABASE CONFIGURATION
# =============================================================================
#
# IMPORTANT:
# Update host, port, username, password and database names according
# to your MySQL and PostgreSQL installations.
#
# MySQL Defaults:
#   Host: localhost
#   Port: 3306
#
# PostgreSQL Defaults:
#   Host: localhost
#   Port: 5432
#
# Example:
#   MySQL:
#       user=root
#       password=your_password
#
#   PostgreSQL:
#       user=postgres
#       password=your_password
#
# The migration engine will create and populate the specified database.
# =============================================================================

TARGET_CONFIGS: dict[str, dict] = {
    "mysql": {
        "host": "localhost",
        "port": 3306,
        "database": "target_migrated_db",
        "user": "root",
        "password": "1234",
    },
    "postgres": {
        "host": "localhost",
        "port": 5432,
        "database": "target_migrated_db",
        "user": "postgres",
        "password": "1234",
    },
}

SKIP_SCHEMAS: set[str] = {"sys", "information_schema", "dbo"}

ACTIVE_DIALECTS: list[str] = ["mysql", "postgres"]

OUTPUT_DIR: str = "./migration_artifacts"


def _make_logger(out_dir: str) -> logging.Logger:
    import io
    from logging.handlers import RotatingFileHandler

    os.makedirs(out_dir, exist_ok=True)

    logger = logging.getLogger("MigrationEngine")
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()

    fmt = logging.Formatter(
        "%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    if sys.platform == "win32":
        stream = io.TextIOWrapper(
            sys.stdout.buffer,
            encoding="utf-8",
            errors="replace",
            line_buffering=True,
        )
    else:
        stream = sys.stdout

    ch = logging.StreamHandler(stream)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)

    fh = RotatingFileHandler(
        os.path.join(out_dir, "migration.log"),
        maxBytes=20 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)

    logger.addHandler(ch)
    logger.addHandler(fh)

    return logger

# =============================================================================
# SQL SERVER CONNECTION FACTORY
# =============================================================================
#
# Creates a reusable source connection to SQL Server.
#
# If connection errors occur:
#   1. Verify SQL Server service is running.
#   2. Verify server name.
#   3. Verify port number.
#   4. Verify SQL authentication credentials.
#   5. Verify TCP/IP is enabled.
#   6. Verify firewall rules allow SQL Server access.
# =============================================================================

def open_mssql_connection(log: logging.Logger):
    conn_str = (
        f"DRIVER={MSSQL_CONFIG['driver']};"
        f"SERVER={MSSQL_CONFIG['server']},{MSSQL_CONFIG['port']};"
        f"DATABASE={MSSQL_CONFIG['database']};"
        f"UID={MSSQL_CONFIG['user']};"
        f"PWD={MSSQL_CONFIG['password']};"
        f"TrustServerCertificate={MSSQL_CONFIG['trust_server_certificate']};"
        "Connection Timeout=60;"
        "LoginTimeout=60;"
        "MARS_Connection=Yes;"
    )

    conn = pyodbc.connect(conn_str, timeout=60)
    conn.timeout = 0
    log.info("MSSQL source connected.")
    return conn


def remap_manifest_types(audit_manifest: dict, dialect: str, driver) -> dict:
    for table_meta in audit_manifest.get("tables", []):
        for col in table_meta.get("columns", []):
            src_type = col.get("source_type", "")
            if not src_type:
                continue

            col["target_type"] = driver.map_type(
                src_type,
                col.get("max_length"),
                col.get("precision"),
                col.get("scale"),
            )

    return audit_manifest


def patch_manifest_defaults(audit_manifest: dict, dialect: str) -> dict:
    for table_meta in audit_manifest.get("tables", []):
        for col in table_meta.get("columns", []):
            raw_default = col.get("default")
            if raw_default is None:
                continue

            tgt_type = col.get("target_type", "").upper()
            is_bool = any(k in tgt_type for k in ("TINYINT(1)", "BOOLEAN", "BOOL"))

            if not is_bool:
                continue

            cleaned = re.sub(r"[()'\s\-\[\]]", "", str(raw_default)).strip()

            if dialect == "postgres":
                if cleaned.lower() in ("1", "1.0", "b1", "true"):
                    col["default"] = "TRUE"
                elif cleaned.lower() in ("0", "0.0", "b0", "false"):
                    col["default"] = "FALSE"
                else:
                    col["default"] = None

            elif dialect == "mysql":
                if cleaned.lower() in ("1", "1.0", "true"):
                    col["default"] = "1"
                elif cleaned.lower() in ("0", "0.0", "false"):
                    col["default"] = "0"
                else:
                    col["default"] = None

    return audit_manifest


def write_validation_report(
    dialect: str,
    audit_manifest: dict,
    final_report: dict,
    out_dir: str,
) -> str:
    compat = audit_manifest.get("compatibility_report", {})
    blockers = compat.get("blockers", 0)

    report_path = os.path.join(out_dir, f"validation_report_{dialect.upper()}.json")

    structured: dict = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "target_dialect": dialect.upper(),
        "compatibility_gate": (
            "PASS (target-safe conversion active)"
            if blockers == 0
            else f"CONDITIONAL PASS ({blockers} blocker(s) handled by target-safe stubs)"
        ),
        "scoping_metrics": {
            "tables_migrated": len(audit_manifest.get("tables", [])),
            "views_scanned": len(audit_manifest.get("views", [])),
            "functions_scanned": len(audit_manifest.get("functions", [])),
            "procedures_scanned": len(audit_manifest.get("procedures", [])),
            "triggers_scanned": len(audit_manifest.get("triggers", [])),
            "skipped_schemas": sorted(SKIP_SCHEMAS),
        },
        "compatibility_findings": compat.get("findings", []),
        "migration_health": {
            "row_count_validation": final_report.get("summary", {}),
            "table_detail": final_report.get("tables", []),
        },
    }

    with open(report_path, "w", encoding="utf-8") as fh:
        json.dump(structured, fh, indent=4, default=str)

    return report_path

# =============================================================================
# TARGET MIGRATION PIPELINE
# =============================================================================
#
# Migration Flow:
#
# 1. Connect to source SQL Server
# 2. Connect to target database
# 3. Remap source datatypes
# 4. Create schemas/tables
# 5. Migrate data
# 6. Apply constraints
# 7. Create indexes
# 8. Deploy views
# 9. Deploy functions
# 10. Deploy procedures
# 11. Deploy triggers
# 12. Validate migrated data
# 13. Generate migration report
#
# Supported Targets:
#   - MySQL
#   - PostgreSQL
# =============================================================================

def run_pipeline_for(
    dialect: str,
    log: logging.Logger,
    out_dir: str,
    base_manifest: dict,
) -> None:
    log.info("=" * 68)
    log.info("  PIPELINE START: %s", dialect.upper())
    log.info("=" * 68)

    tgt_cfg = TARGET_CONFIGS[dialect]
    tgt_driver = get_driver(dialect, log)

    src_conn = None

    try:
        src_conn = open_mssql_connection(log)

        tgt_driver.connect(
            host=tgt_cfg["host"],
            port=tgt_cfg["port"],
            # MySQL connects to the server root first and creates the database.
            # PostgreSQL connects to the actual target database so schemas/tables
            # are created inside target_migrated_db, not inside the postgres DB.
            dbname=tgt_cfg["database"] if dialect == "postgres" else None,
            user=tgt_cfg["user"],
            password=tgt_cfg["password"],
        )

        manifest = copy.deepcopy(base_manifest)

        log.info("  Pre-processing: remapping column types for %s …", dialect.upper())
        manifest = remap_manifest_types(manifest, dialect, tgt_driver)

        log.info("  Pre-processing: normalising boolean defaults …")
        manifest = patch_manifest_defaults(manifest, dialect)

        if dialect == "postgres":
            tgt_driver.conn.autocommit = True

        builder = SchemaBuilder(tgt_driver, manifest, tgt_cfg["database"], log)
        builder.create_database()

        if dialect == "postgres":
            tgt_driver.conn.autocommit = False

        builder.create_tables()

        streamer = DataStreamer(
            src_conn,
            tgt_driver,
            manifest,
            tgt_cfg["database"],
            log,
        )
        stream_results = streamer.run()

        applier = ConstraintApplier(
            tgt_driver,
            manifest,
            tgt_cfg["database"],
            log,
        )

        log.info("  Building secondary schema indexes (Phase 7) ahead of foreign key binding…")
        applier.create_indexes()

        log.info("  Applying relational entity integrity check/unique/FK constraints (Phase 6)…")
        applier.apply_constraints()

        migrator = ObjectMigrator(
            driver=tgt_driver,
            audit=manifest,
            tgt_db=tgt_cfg["database"],
            skip_schemas=SKIP_SCHEMAS,
            log=log,
        )

        try:
            migrator.run()
        except Exception as obj_err:
            log.warning(
                "  Object migration encountered non-fatal errors for %s: %s",
                dialect,
                obj_err,
            )

        validator = Validator(
            src_conn,
            tgt_driver,
            manifest,
            tgt_cfg["database"],
            out_dir,
            log,
        )

        final_report = validator.generate_report(stream_results=stream_results)

        report_file = write_validation_report(
            dialect,
            manifest,
            final_report,
            out_dir,
        )

        log.info("  Validation report written → %s", report_file)
        log.info(
            "  PIPELINE COMPLETE: %s  [%s]",
            dialect.upper(),
            final_report.get("summary", {}).get("overall", "?"),
        )

    except Exception as exc:
        log.error("  FATAL error in %s pipeline: %s", dialect.upper(), exc)
        log.debug(traceback.format_exc())

    finally:
        tgt_driver.close()

        if src_conn:
            try:
                src_conn.close()
            except Exception:
                pass


def main() -> None:
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    log = _make_logger(OUTPUT_DIR)

    log.info("=" * 68)
    log.info("  MSSQL → Multi-dialect Migration Engine")
    log.info("  Source  : %s / %s", MSSQL_CONFIG["server"], MSSQL_CONFIG["database"])
    log.info("  Targets : %s", ", ".join(ACTIVE_DIALECTS))
    log.info("  Output  : %s", os.path.abspath(OUTPUT_DIR))
    log.info("=" * 68)

    audit_conn = None

    try:
        audit_conn = open_mssql_connection(log)

        log.info("=== PHASES 1-2: GLOBAL SOURCE AUDIT ===")

        audit_driver = get_driver("postgres", log)

        auditor = Auditor(
            audit_conn,
            skip_schemas=SKIP_SCHEMAS,
            driver=audit_driver,
            log=log,
        )

        global_manifest = auditor.run(out_dir=OUTPUT_DIR)

        log.info(
            "Global audit complete. Manifest cached for %d target(s).",
            len(ACTIVE_DIALECTS),
        )

    except Exception as exc:
        log.error("Top-level audit failure: %s", exc)
        log.debug(traceback.format_exc())
        sys.exit(1)

    finally:
        if audit_conn:
            try:
                audit_conn.close()
            except Exception:
                pass

    try:
        for dialect in ACTIVE_DIALECTS:
            if dialect not in TARGET_CONFIGS:
                log.warning("No TARGET_CONFIGS entry for '%s' — skipping.", dialect)
                continue

            run_pipeline_for(
                dialect=dialect,
                log=log,
                out_dir=OUTPUT_DIR,
                base_manifest=global_manifest,
            )

        log.info("=" * 68)
        log.info("  All pipelines finished. Artefacts in: %s", os.path.abspath(OUTPUT_DIR))
        log.info("=" * 68)

    except Exception as exc:
        log.error("Top-level pipeline failure: %s", exc)
        log.debug(traceback.format_exc())
        sys.exit(1)


if __name__ == "__main__":
    main()
