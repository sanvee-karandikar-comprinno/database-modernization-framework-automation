# Database Modernization Framework

## Project Overview

This project implements an automated database modernization framework for migrating a Microsoft SQL Server database to both MySQL and PostgreSQL.

The framework was developed and tested using the AdventureWorks2025 sample database and supports:

* Schema extraction from SQL Server
* Automated DDL generation
* Data type conversion
* Data migration
* Constraint migration
* Index migration
* View migration
* Stored procedure migration (target-safe stubs)
* Trigger migration (target-safe stubs)
* Data validation and reconciliation
* Migration reporting

The objective of the project is to provide a reusable migration framework that can be extended for enterprise database modernization initiatives.

---


# Project Structure

```text
automation_task/
│
├── migration.py
├── engine.py
├── drivers.py
├── transpiler.py
├── type_map.py
│
├── migration_artifacts/
│   ├── migration.log
│   ├── migration_report.json
│   ├── validation_report_MYSQL.json
│   └── validation_report_POSTGRES.json
│
├── requirements.txt
└── README.md
```

---

# Components

## migration.py

Main orchestration layer.

Responsibilities:

* Source connection management
* Pipeline execution
* Audit execution
* Report generation
* Multi-target execution

---

## engine.py

Core migration engine.

Responsibilities:

* Metadata extraction
* Table creation
* Data migration
* Constraint migration
* Index migration
* View migration
* Procedure migration
* Trigger migration
* Validation

---

## drivers.py

Database-specific implementation layer.

Responsibilities:

* MySQL operations
* PostgreSQL operations
* SQL generation
* Database object management

---

## transpiler.py

SQL translation engine.

Responsibilities:

* T-SQL cleanup
* Function conversion
* Identifier translation
* Schema reference translation
* View conversion

---

## type_map.py

Data type conversion engine.

Responsibilities:

* SQL Server → MySQL mappings
* SQL Server → PostgreSQL mappings
* Default value translation

---

# Source Environment

| Component          | Value                         |
| ------------------ | ----------------------------- |
| Source Database    | AdventureWorks2025            |
| Source Platform    | Microsoft SQL Server          |
| SQL Server Version | SQL Server Express            |
| Driver             | ODBC Driver 17 for SQL Server |

---

# Target Environments

## MySQL

```text
Database:
target_migrated_db
```

All tables are created in a single database.

---

## PostgreSQL

```text
Database:
target_migrated_db
```

Schemas created:

```text
humanresources
person
production
purchasing
sales
```

Example objects:

```sql
humanresources.employee

person.address

sales.salesorderheader
```

---

# Migration Workflow

## Phase 1 – Source Audit

Extract:

* Tables
* Columns
* Constraints
* Indexes
* Views
* Procedures
* Triggers

---

## Phase 2 – Metadata Generation

Build migration manifest.

---

## Phase 3 – Target Database Creation

Create target database if missing.

---

## Phase 4 – Schema Creation

Generate CREATE TABLE statements.

---

## Phase 5 – Data Migration

Stream data from SQL Server.

Special handling:

* XML
* Geography
* Geometry
* HierarchyId
* SQL Variant
* RowVersion

---

## Phase 6 – Constraint Migration

Apply:

* Primary Keys
* Foreign Keys
* Unique Constraints
* Check Constraints

---

## Phase 7 – Index Migration

Apply secondary indexes.

---

## Phase 8 – View Migration

Convert SQL Server views to target-compatible views.

---

## Phase 9 – Function Migration

Generate target-safe function stubs.

---

## Phase 10 – Stored Procedure Migration

Generate target-safe procedure stubs.

---

## Phase 10B – Trigger Migration

Generate target-safe trigger stubs.

---

## Phase 11 – Validation

Validate:

* Source row count
* Target row count

Generate reconciliation report.

---

# Challenges Faced and Solutions

## Challenge 1: SQL Server Specific Data Types

### Problem

SQL Server contains types that are not natively supported by MySQL and PostgreSQL.

Examples:

* XML
* Geography
* Geometry
* HierarchyId
* SQL_Variant
* RowVersion

### Solution

Implemented a custom type mapping engine.

| SQL Server  | MySQL        | PostgreSQL   |
| ----------- | ------------ | ------------ |
| XML         | LONGTEXT     | TEXT         |
| Geography   | TEXT         | TEXT         |
| Geometry    | TEXT         | TEXT         |
| HierarchyId | VARCHAR(255) | VARCHAR(255) |
| SQL_Variant | TEXT         | TEXT         |
| RowVersion  | BIGINT       | BIGINT       |

---

## Challenge 2: XML-Based Views

### Problem

AdventureWorks contains views using XML methods such as:

```sql
.value()
.nodes()
.query()
```

These methods are not directly supported in MySQL or PostgreSQL.

### Solution

Implemented SQL transpilation rules and target-safe view conversion strategy.

---

## Challenge 3: Cross-Schema Dependencies

### Problem

AdventureWorks uses multiple schemas:

* HumanResources
* Person
* Production
* Purchasing
* Sales

### Solution

Implemented schema-aware migration.

Example:

```sql
HumanResources.Employee
```

becomes:

```sql
humanresources.employee
```

in PostgreSQL.

---

## Challenge 4: Trigger Compatibility

### Problem

SQL Server trigger syntax differs significantly from MySQL and PostgreSQL.

### Solution

Implemented trigger discovery and target-safe trigger stubs.

Database-level DDL triggers are logged for manual rewrite.

---

## Challenge 5: Stored Procedure Conversion

### Problem

Complex T-SQL business logic cannot be safely auto-translated.

### Solution

Generate target-safe procedure stubs while preserving metadata for future manual implementation.

---

## Challenge 6: Validation and Data Integrity

### Problem

Migration success cannot be guaranteed without validation.

### Solution

Implemented row-count reconciliation between source and target databases.

---

# Final Results

| Component         | Result |
| ----------------- | ------ |
| Tables Migrated   | 68     |
| Data Migration    | PASS   |
| Constraints       | PASS   |
| Foreign Keys      | PASS   |
| Check Constraints | PASS   |
| Indexes           | PASS   |
| Views             | PASS   |
| Stored Procedures | PASS   |
| Triggers          | PASS   |
| Validation        | PASS   |

---

# Reports Generated

```text
migration.log

migration_report.json

validation_report_MYSQL.json

validation_report_POSTGRES.json
```

---

# How To Run

## Create Virtual Environment

```powershell
python -m venv venv
```

Activate:

```powershell
venv\Scripts\activate
```

---

## Install Dependencies

```powershell
pip install -r requirements.txt
```

OR

```powershell
pip install pyodbc mysql-connector-python psycopg2-binary setuptools wheel
```

---

## Execute Migration

```powershell
python migration.py
```

---


# Outcome

Successfully designed and implemented a reusable database modernization framework capable of migrating Microsoft SQL Server workloads to both MySQL and PostgreSQL while preserving schema structure, constraints, indexes, and data integrity through automated validation and reporting.
