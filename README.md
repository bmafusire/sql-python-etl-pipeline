# Automated SQL Server & Python ETL Pipeline

An enterprise-grade Extract, Transform, Load (ETL) and automated reporting pipeline built with **Python**, **SQL Server (T-SQL)**, and **Pandas**. Designed to ingest raw operational transactions, enforce data validation rules, load dimensional data marts, and generate automated daily summary metrics.

## Architecture & Workflow

1. **Extract:** Connects to source transactional feeds (CSV/API/Operational DB) with automated schema and null-value validation.
2. **Transform:** Cleanses records, standardizes timestamps, deduplicates entries, and computes operational KPIs using Pandas.
3. **Load:** Executes parameterized batch upserts into SQL Server staging tables and triggers T-SQL stored procedures to update fact/dimension tables.
4. **Audit & Logging:** Records row counts, execution duration, and error flags into a dedicated `etl_audit_log` table.

## Tech Stack
- **Language:** Python 3.11+ (`pandas`, `pyodbc`, `sqlalchemy`)
- **Database:** Microsoft SQL Server / T-SQL (Stored Procedures, Indexing, Views)
- **DevOps:** Docker-ready configuration & environment variable management

## Project Structure
- `sql/schema_and_procedures.sql` - Data mart DDL, indexes, and T-SQL merge procedures
- `src/etl_pipeline.py` - Main Python extraction, validation, and load engine
- `requirements.txt` - Python dependencies
- `README.md` - Project documentation

## Quick Start
1. Install dependencies: `pip install -r requirements.txt`
2. Run the pipeline: `python src/etl_pipeline.py`
