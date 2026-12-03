
# End-to-End Manufacturing Data Pipeline & Quality Analytics

An end-to-end manufacturing analytics project built with **Databricks, PySpark, and Lakeflow Spark Declarative Pipelines (SDP)**. The project processes machine, production, quality-inspection, and machine-downtime data through a Medallion Architecture and prepares curated datasets for operational dashboards.

## Project Overview

Manufacturing operations generate data across machines, production activities, quality inspections, and downtime events. This project brings these datasets into a common pipeline, applies standardization and data-quality validation, separates valid and rejected records, and creates Gold-layer datasets for production, machine performance, quality, and downtime analysis.

**Pipeline Flow:**

Four CSV source files → Bronze → Silver → Gold → Databricks AI/BI Dashboard

## Architecture

![Manufacturing data pipeline](screenshots/Project%20Pipeline.png)

The pipeline uses three layers:

| Layer | Purpose |
|---|---|
| **Bronze** | Ingests and preserves raw CSV records with ingestion metadata. |
| **Silver** | Cleans and standardizes fields, converts data types, applies validation rules, and separates valid and rejected records. |
| **Gold** | Aggregates validated data into business-facing datasets for production, machine performance, quality, and downtime reporting. |

## Dataset

The repository contains four CSV source files:

| File | Description |
|---|---|
| `machines.csv` | Machine details such as machine, factory, production-line, type, status, installation date, and ideal capacity. |
| `production.csv` | Production activity, including machine/product identifiers, dates, shift, produced and ideal units, planned/run/downtime minutes, and production timestamps. |
| `quality_inspections.csv` | Inspection details, inspected units, defective units, good units, defect type, and inspection result. |
| `machine_downtime.csv` | Machine downtime events, reasons, start/end timestamps, downtime minutes, and maintenance-required flag. |

## Technology Stack

- Databricks Free Edition
- Python
- PySpark
- Lakeflow Spark Declarative Pipelines (SDP)
- Auto Loader (`cloudFiles`)
- Delta Tables
- Unity Catalog
- Databricks AI/BI Dashboards

## Pipeline Implementation

### 1. Bronze Layer – Raw Ingestion

The project documentation describes ingesting the four CSV files from a Unity Catalog Volume using Auto Loader.

The Bronze design:
- Reads source files using `cloudFiles` in CSV mode.
- Uses the header row for column names.
- Keeps source columns as strings rather than inferring types.
- Adds `ingestion_timestamp`.
- Adds `source_file_name` using file metadata.
- Creates one Bronze streaming table per source.

| Source File | Bronze Table |
|---|---|
| `machines.csv` | `bronze_machines` |
| `production.csv` | `bronze_production` |
| `quality_inspections.csv` | `bronze_quality_inspections` |
| `machine_downtime.csv` | `bronze_machine_downtime` |

### 2. Silver Layer – Cleaning and Data Quality

The PySpark implementation contains reusable helper functions for:
- Trimming whitespace from selected text columns.
- Building validation reasons from failed rules.
- Identifying duplicate business keys.
- Adding rejection timestamps to rejected records.

It defines validated, valid, and rejected datasets for the four source domains.

**Machines**
- Standardizes machine and factory names.
- Parses installation dates and converts ideal capacity to a numeric type.
- Validates required identifiers, installation date, non-negative ideal capacity, and unique machine IDs.

**Production**
- Standardizes product names and categories and uppercases shift names.
- Converts production dates, timestamps, quantities, and duration fields.
- Validates identifiers, dates, non-negative production values and minutes, timestamp order, and unique production IDs.

**Quality Inspections**
- Standardizes defect type and converts inspection dates and unit counts.
- Validates inspection identifiers, positive inspected units, non-negative good/defective units, consistency between inspected/good/defective quantities, and unique inspection IDs.

**Machine Downtime**
- Standardizes downtime reasons and parses start/end timestamps.
- Converts downtime minutes and normalizes maintenance-required values into Boolean values.
- Validates identifiers, timestamps, event duration, non-negative downtime minutes, maintenance flag, and unique downtime IDs.

For each source, the implementation defines:
- A `*_validated` dataset containing validation status and reasons.
- A valid dataset containing records marked `VALID`.
- A rejected dataset containing records marked `REJECTED`, with rejection timestamp metadata.

### 3. Gold Layer – Manufacturing Analytics

The implementation defines four Gold materialized views:

| Gold Table | Purpose | Main Metrics |
|---|---|---|
| `gold_daily_production` | Daily production analysis by date, factory, and product | Units produced, ideal units, run minutes, downtime minutes, planned minutes, production runs, output vs. ideal percentage |
| `gold_machine_performance` | Machine-level performance analysis | Units produced, ideal units, run minutes, downtime minutes, production runs, machine performance percentage |
| `gold_quality_analysis` | Product and defect analysis | Inspected units, defective units, good units, inspection count, defect-rate percentage |
| `gold_downtime_analysis` | Downtime analysis by machine and reason | Total downtime minutes and downtime event count |

The Gold transformations join relevant Silver datasets where needed and aggregate validated records for reporting.

## Dashboard

The repository includes screenshots of the manufacturing analytics dashboard and pipeline.

### Production Overview

![Production overview dashboard](screenshots/Production%20overview.png)

### Machine Performance

![Machine performance dashboard](screenshots/Machine%20performance%20dashboard.png)

### Quality and Downtime Analysis

![Quality and downtime dashboard](screenshots/Quality%20and%20downtime%20analysis%20dashboard.png)

### Global Filters

![Dashboard global filters](screenshots/Global%20Filters.png)

The documented dashboard design covers:
- Production volume and output versus ideal production.
- Factory-, product-, and category-level production.
- Machine performance and downtime.
- Defect rates, defective units, and defect types.
- Filters such as production date, factory, product category, machine, production line, defect type, and downtime reason, where supported by the selected dataset.

## Repository Structure

```text
End-to-End-Manufacturing-Data-Pipeline-Quality-Analytics/
│
├── Project implementation.py
├── Manufacturing_Analytics.docx.pdf
├── machines.csv
├── production.csv
├── quality_inspections.csv
├── machine_downtime.csv
├── README.md
│
└── screenshots/
    ├── Global Filters.png
    ├── Machine performance dashboard.png
    ├── Production overview.png
    ├── Project Pipeline.png
    └── Quality and downtime analysis dashboard.png
```

## Running the Project

The project documentation describes the following setup:

1. Open your Databricks workspace.
2. Create or select the Unity Catalog catalog and schema for the project.
3. Create a Unity Catalog Volume and upload the four CSV source files to its landing directory.
4. Create a **Lakeflow Spark Declarative Pipeline** using Python.
5. Add the Bronze, Silver, and Gold dataset definitions to the pipeline source.
6. Update the source Volume path and catalog/schema references to match your workspace.
7. Run the pipeline and inspect the resulting tables.
8. Validate the Silver valid/rejected outputs and reconcile source counts.
9. Use the Gold tables as data sources for the Databricks AI/BI Dashboard.

The documentation uses `manufacturing` as the target catalog and `default` as the target schema in its examples. Adjust these names and the Volume path to your own Databricks environment.

**Important repository note:** The included `Project implementation.py` contains the Silver and Gold definitions. The PDF documents the Bronze Auto Loader implementation and the end-to-end setup. If you want the repository to be runnable from the checked-in Python file alone, include the Bronze definitions in that file (or add a separate Bronze source file) and verify all workspace paths and table references.

## Data Validation and Reconciliation

The documented validation approach includes:
- Checking that required identifiers are present.
- Checking date and timestamp parsing.
- Checking non-negative quantities, capacities, and duration values.
- Checking duplicate business keys.
- Checking quality-unit consistency: inspected units should equal defective units plus good units.
- Reviewing rejection reasons in the Silver rejected datasets.
- Reconciling Bronze source counts against valid and rejected Silver records.
- Reconciling Silver production and quality totals against the corresponding Gold aggregates.

The expected record-count relationship for each source is:

`Bronze records = Silver valid records + Silver rejected records`

Run the validation queries in the documentation after the pipeline has completed. Actual row counts and successful-run results are not stated here because they are not recorded in the repository files.

## Orchestration

The project documentation describes a Databricks Workflow named `manufacturing_analytics_workflow`, with a pipeline task followed by a validation task that runs after pipeline success. Configure and schedule the workflow in your workspace as required.

## Documentation

For detailed transformation logic, validation rules, table definitions, pipeline setup, workflow design, dashboard layout, and business questions, see:

[`Manufacturing_Analytics.docx.pdf`](Manufacturing_Analytics.docx.pdf)

## Business Questions Supported

The Gold datasets are designed to help investigate questions such as:

1. How many units were produced?
2. How does actual output compare with ideal production?
3. Which factory or product category contributes the most production?
4. Which machines have the highest production output?
5. Which machines experience the most downtime?
6. What is the overall defect rate?
7. Which defect types occur most frequently?
8. Which products have the highest defective-unit counts?
9. What are the major reasons for machine downtime?
10. How many records were rejected during data-quality validation?

## Key Learning Outcomes

- Designing a multi-layer data pipeline with the Medallion Architecture.
- Using PySpark for cleaning, validation, type conversion, joins, and aggregations.
- Applying reusable data-quality rules and duplicate-key checks.
- Separating valid and rejected records with rejection reasons.
- Building analytical datasets for manufacturing operations.
- Preparing Gold-layer outputs for dashboard reporting.

---

**Project:** End-to-End Manufacturing Data Pipeline & Quality Analytics  
**Platform:** Databricks  
**Primary Implementation:** Python and PySpark
