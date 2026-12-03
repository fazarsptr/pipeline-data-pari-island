# Pari Island Tourism Data Pipeline

An end-to-end tourism data engineering pipeline for Pari Island (*Pulau Pari*) covering synthetic dataset generation, CSV ingestion and normalization, relational staging in PostgreSQL, distributed enrichment and quality checks in PySpark, phone-number masking orchestration in Apache Airflow, and analytical reporting in Tableau.

---

## Architecture Overview

The pipeline integrates five core technologies across ingestion, storage, processing, orchestration, and visualization:

1. **Data Generation & Pre-flight Validation (Python / PySpark helpers)**
   - Synthetic transactional and master reference CSV files are generated with `pandas` and `Faker`.
   - Local CSV inputs consumed by PySpark master-join jobs are validated before Spark initialization using shared standard-library validation helpers (`input_validation.py`) and environment-based database configuration (`db_config.py`).
2. **Ingestion & Transformation (Pentaho Data Integration)**
   - `Pentaho/final_projectt21.ktr` reads raw CSV files (`reservasi_wisata.csv`, `aktivitas_wisata.csv`, `ulasan_preferensi.csv`), selects and maps fields, and loads them into staging tables in PostgreSQL.
3. **Relational Staging & Serving (PostgreSQL)**
   - DDL scripts in `Postgresql(Dbeaver)/` define the core staging tables (`reservasi_wisata`, `aktivitas_wisata`, `ulasan_preferensi`), while downstream PySpark and Airflow tasks produce enriched, joined, and masked tables (`reservasi_wisata_semi`, `reservasi_wisata_final`, `aktivitas_wisata_final`, `data_final`, and `data_final_masked`).
4. **Distributed Joins, Validation & Export (PySpark / HDFS)**
   - PySpark scripts enrich PostgreSQL staging tables with master CSV lookups, join all datasets on `id_reservasi` into `data_final`, export CSV data to HDFS, and run data-quality checks and backups.
5. **Workflow Orchestration & PII Masking (Apache Airflow)**
   - `py Airflow/decrypt_final.py` defines the `masking_and_load_data_final` DAG to mask customer phone numbers (`nomor_telepon`), persist masked records to PostgreSQL (`data_final_masked`), and trigger PySpark validation and backup jobs via `spark-submit`.
6. **Analytics & Reporting (Tableau)**
   - `Visualisasi(TableAu)/Pulau Pari.twb` visualizes metrics from `data_final.csv`, including payment method distribution, average total cost per reservation, and activity ratings.

---

## Data Processing Workflow

Based strictly on the scripts and configuration files in this repository, the end-to-end data flow proceeds through the following stages:

```text
[primary_csv.py / master_data.py]
        │  Generates primary & master CSVs
        ▼
[Pentaho: final_projectt21.ktr]
        │  CsvInput -> SelectValues -> InsertUpdate
        ▼
[PostgreSQL Base Tables]
  ├── aktivitas_wisata
  ├── reservasi_wisata
  └── ulasan_preferensi
        │
        ├──► [join_aw.py] (+ master_aktivitas_wisata.csv) ──► aktivitas_wisata_final
        ├──► [join_rw.py] (+ master_profil_wisatawan.csv) ──► reservasi_wisata_semi
        │         └──► [join_rw_sec.py] (+ master_jenis_pembayaran.csv) ──► reservasi_wisata_final
        │
        ▼
[join_all.py] (joins *_final + ulasan_preferensi on id_reservasi)
        │
        ▼
[PostgreSQL: data_final]
        ├──► [postgres_to_hadoop.py] ──► HDFS (data_final.csv)
        └──► [Airflow DAG: masking_and_load_data_final]
                  1. create_table (CREATE TABLE IF NOT EXISTS data_final_masked)
                  2. mask_csv_task (masks middle 4 digits of nomor_telepon -> data_final_masked.csv)
                  3. save_to_postgres_task (inserts masked rows into data_final_masked)
                  4. validasi_nomor_telepon (pyspark_val_nt.py: checks NULL nomor_telepon)
                  5. validasi_total_biaya (pyspark_val_tb.py: checks negative/NULL total_biaya)
                  6. backup_data (pyspark_val_bd.py: exports backup_data_final.csv)
                        │
                        ▼
               [Tableau: Pulau Pari.twb] (reads data_final.csv)
```

### Key Pipeline Scripts & Assets

- **Data Generation (`py Pyspark/`)**
  - `primary_csv.py`: Generates 1,010 synthetic records across `reservasi_wisata.csv`, `aktivitas_wisata.csv`, and `ulasan_preferensi.csv`.
  - `master_data.py`: Generates `master_profil_wisatawan.csv`, `master_aktivitas_wisata.csv`, and `master_jenis_pembayaran.csv`.
- **CSV Validation & Environment Configuration (`py Pyspark/`)**
  - `input_validation.py`: Provides `validate_csv_input()` and `InputValidationError` to reject missing directories/files, non-regular files, unreadable files, empty or header-only CSVs, invalid UTF-8, malformed CSV quoting/NUL bytes, and missing schema-required columns without exposing full paths or data values.
  - `db_config.py`: Provides `load_jdbc_config()` and `ConfigurationError` to load PostgreSQL JDBC settings from environment variables.
- **PySpark Enrichment & Joins (`py Pyspark/`)**
  - `join_aw.py`: Validates `master_aktivitas_wisata.csv` (requiring `id_aktivitas`), loads JDBC config from environment variables, inner-joins with `aktivitas_wisata`, and writes `aktivitas_wisata_final`.
  - `join_rw.py`: Validates `master_profil_wisatawan.csv` (requiring `id_wisatawan`), loads JDBC config from environment variables, inner-joins with `reservasi_wisata`, and writes `reservasi_wisata_semi`.
  - `join_rw_sec.py`: Validates `master_jenis_pembayaran.csv` (requiring `id_pembayaran` and `deskripsi`), renames `deskripsi` to `deskripsi_pembayaran`, inner-joins with `reservasi_wisata_semi`, and writes `reservasi_wisata_final`.
  - `join_all.py`: Inner-joins `reservasi_wisata_final`, `aktivitas_wisata_final`, and `ulasan_preferensi` on `id_reservasi`, renames conflicting `deskripsi` columns (`deskripsi_wisatawan`, `deskripsi_ulasan`), and writes `data_final`.
- **HDFS Export, Quality Checks & Backup (`py Pyspark/`)**
  - `postgres_to_hadoop.py`: Exports `data_final` from PostgreSQL to HDFS as CSV and reads it back for verification display.
  - `pyspark_val_nt.py`: Reports `NULL` counts in `nomor_telepon` from `data_final`.
  - `pyspark_val_tb.py`: Reports negative or `NULL` counts in `total_biaya` from `data_final`.
  - `pyspark_val_bd.py`: Exports `data_final` to a local backup CSV (`backup_data_final.csv`).
- **Airflow Orchestration (`py Airflow/`)**
  - `decrypt_final.py`: Defines the `masking_and_load_data_final` DAG (`create_table` -> `mask_csv_task` -> `save_to_postgres_task` -> `validasi_nomor_telepon` -> `validasi_total_biaya` -> `backup_data`).

---

## Project Structure

```text
pipeline-data-pari-island/
├── .gitignore                        # Ignores Python caches, virtualenvs, test artifacts, and .env files
├── README.md                         # Project documentation
├── Pentaho/
│   └── final_projectt21.ktr          # Pentaho Data Integration transformation (CSV -> PostgreSQL)
├── Postgresql(Dbeaver)/
│   ├── db_aktivitas_wisata.sql       # DDL for aktivitas_wisata table
│   ├── db_reservasi_wisata.sql       # DDL for reservasi_wisata table
│   └── db_ulasan_preferensi.sql      # DDL for ulasan_preferensi table
├── py Airflow/
│   └── decrypt_final.py              # Airflow DAG for phone masking, PostgreSQL load, and PySpark checks
├── py Pyspark/
│   ├── db_config.py                  # Environment-variable JDBC configuration loader
│   ├── input_validation.py           # Pre-flight CSV validation helper
│   ├── join_aw.py                    # Joins aktivitas_wisata with master_aktivitas_wisata.csv
│   ├── join_rw.py                    # Joins reservasi_wisata with master_profil_wisatawan.csv
│   ├── join_rw_sec.py                # Joins reservasi_wisata_semi with master_jenis_pembayaran.csv
│   ├── join_all.py                   # Joins all enriched tables into data_final
│   ├── master_data.py                # Generates master lookup CSV files
│   ├── postgres_to_hadoop.py         # Exports data_final from PostgreSQL to HDFS
│   ├── primary_csv.py                # Generates synthetic reservation, activity, and review CSVs
│   ├── pyspark_val_bd.py             # Exports data_final backup CSV
│   ├── pyspark_val_nt.py             # Validates nomor_telepon for NULL values
│   ├── pyspark_val_tb.py             # Validates total_biaya for negative or NULL values
│   ├── test_db_config.py             # Isolated unit tests for db_config.py and join script env checks
│   └── test_input_validation.py      # Isolated unit tests for input_validation.py and join pre-flight checks
└── Visualisasi(TableAu)/
    └── Pulau Pari.twb                # Tableau workbook analyzing data_final.csv
```

---

## Dependencies & Local Setup Requirements

This repository does not ship a `requirements.txt` or package lockfile. Based on the imports across the repository, components use:

- **Standard-library only (for validation, configuration helpers, and unit tests):**
  - Python 3 (`csv`, `os`, `pathlib`, `sys`, `unittest`, and related standard library modules) — sufficient to run the isolated unit tests locally without Spark or PostgreSQL.
- **Data generation scripts (`primary_csv.py`, `master_data.py`):**
  - `pandas`
  - `Faker` (used in `primary_csv.py`)
- **PySpark processing scripts (`py Pyspark/join_*.py`, `postgres_to_hadoop.py`, `pyspark_val_*.py`):**
  - `pyspark` and an Apache Spark runtime (`spark-submit`)
  - A PostgreSQL JDBC driver JAR (passed via `--jars` in Spark/Airflow execution)
- **Airflow DAG (`py Airflow/decrypt_final.py`):**
  - `apache-airflow` and `apache-airflow-providers-postgres` (with an Airflow PostgreSQL connection configured as `postgres_conn`)
  - `pandas`
- **External Tools & Services (for full pipeline execution):**
  - **PostgreSQL** database containing the tables defined in `Postgresql(Dbeaver)/`
  - **Pentaho Data Integration (Spoon / Pan)** to execute `Pentaho/final_projectt21.ktr`
  - **Hadoop / HDFS** for `postgres_to_hadoop.py`
  - **Tableau** to open `Visualisasi(TableAu)/Pulau Pari.twb`

---

## Database Configuration (Environment Variables)

`join_aw.py`, `join_rw.py`, and `join_rw_sec.py` read database connection parameters through `py Pyspark/db_config.py` using environment variables rather than hardcoded credentials:

| Variable | Required | Description | Example Placeholder |
| --- | --- | --- | --- |
| `POSTGRES_JDBC_URL` | Yes | PostgreSQL JDBC connection URL | `jdbc:postgresql://<host>:<port>/<database>` |
| `POSTGRES_USER` | Yes | PostgreSQL username | `<db_user>` |
| `POSTGRES_PASSWORD` | Yes | PostgreSQL password | `<db_password>` |
| `POSTGRES_DRIVER` | No | JDBC driver class name (defaults to `org.postgresql.Driver`) | `org.postgresql.Driver` |

Example shell setup before running `join_aw.py`, `join_rw.py`, or `join_rw_sec.py` (replace placeholders with your local or target environment values; never commit `.env` files or real credentials):

```bash
export POSTGRES_JDBC_URL="jdbc:postgresql://localhost:5432/your_database"
export POSTGRES_USER="your_user"
export POSTGRES_PASSWORD="your_password"
```

When deploying `join_aw.py`, `join_rw.py`, or `join_rw_sec.py` to a Spark script directory, ensure `input_validation.py` and `db_config.py` are placed alongside them in the same directory.

> **Note on remaining scripts:** Other scripts (`join_all.py`, `postgres_to_hadoop.py`, `pyspark_val_bd.py`, `pyspark_val_nt.py`, `pyspark_val_tb.py`) and `Pentaho/final_projectt21.ktr` still retain their original static connection definitions and have not been migrated to `db_config.py`.

---

## Running Unit Tests

Isolated unit tests verify CSV pre-flight validation (`test_input_validation.py`) and environment-based JDBC configuration loading (`test_db_config.py`) using Python's built-in `unittest` module—no PySpark cluster, PostgreSQL instance, or real dataset is required.

From the repository root:

```bash
# Windows (Python Launcher)
py -m unittest discover -s "py Pyspark" -p "test_*.py" -v

# Linux / macOS
python3 -m unittest discover -s "py Pyspark" -p "test_*.py" -v
```

---

## Verification Scope & Limitations

- **Verified locally (isolated unit tests):**
  - All 20 `unittest` cases in `py Pyspark/test_input_validation.py` (15 tests) and `py Pyspark/test_db_config.py` (5 tests) previously executed and passed using temporary synthetic files and mocked `pyspark` modules.
  - Python syntax compilation (`py_compile`) passed for `db_config.py`, `input_validation.py`, `join_aw.py`, `join_rw.py`, `join_rw_sec.py`, `test_input_validation.py`, and `test_db_config.py`.
- **Not verified (requires external infrastructure):**
  - End-to-end execution of the full pipeline has **not** been tested in this environment.
  - Live PySpark jobs (`spark-submit`), PostgreSQL JDBC reads/writes, HDFS exports (`postgres_to_hadoop.py`), Pentaho KTR execution, Apache Airflow DAG runs (`decrypt_final.py`), and Tableau workbook refreshes require their respective external services and runtime dependencies.
