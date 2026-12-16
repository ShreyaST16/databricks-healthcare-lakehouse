# Healthcare Claims Lakehouse on Databricks

## Project Overview

A personal end-to-end data engineering project built on Databricks Free Edition to demonstrate batch ingestion, medallion architecture, data transformations, orchestration, data quality, automated testing and Unity Catalog governance.

The project processes publicly available synthetic Medicare inpatient claims from the Centers for Medicare & Medicaid Services (CMS).

## Technology Stack

- Databricks Free Edition and Serverless Compute
- Python, PySpark and Spark SQL
- Delta Lake
- Unity Catalog
- Lakeflow Jobs
- Pytest
- Databricks Notebook Visualizations

## Architecture

```text
CMS Synthetic Inpatient Claims CSV
                 |
                 v
       Unity Catalog Managed Volume
                 |
                 v
          BRONZE (Delta Lake)
             claims_raw
       Raw records + ingestion metadata
                 |
                 v
          SILVER (Delta Lake)
            claims_clean
       Type casting, deduplication,
       business rules and quality flags
                 |
        +--------+--------+
        |                 |
        v                 v
   GOLD Monthly      GOLD Provider
     Summary           Summary
        |                 |
        +--------+--------+
                 |
                 v
       Data Quality Audit Table
              dq_metrics

   Orchestration: Lakeflow Jobs
   Governance: Unity Catalog
   Testing: Pytest
```

## Dataset

Source: [CMS Medicare DE-SynPUF Sample 1 — Inpatient Claims](https://www.cms.gov/data-research/statistics-trends-and-reports/medicare-claims-synthetic-public-use-files/cms-2008-2010-data-entrepreneurs-synthetic-public-use-file-de-synpuf/de10-sample-1)

- 66,773 claim-segment records
- 81 source columns
- 66,705 distinct claim IDs
- 37,780 synthetic beneficiaries
- 2,675 synthetic providers

The dataset is synthetic and is used for educational purposes. Results should not be interpreted as actual Medicare expenditures or healthcare outcomes.

## Pipeline Implementation

### Bronze

Ingested CSV records from a Unity Catalog managed volume into a managed Delta table using PySpark. Added ingestion timestamps, source filenames, source paths and source-system metadata. Used full-refresh overwrite ingestion and verified rerun safety through record counts and Delta transaction history.

### Silver

Implemented reusable PySpark transformation functions, explicit type conversions, exact-record deduplication, composite-key validation and domain-specific null handling.

The business key consists of beneficiary ID, claim ID and segment ID.

### Gold

Created two business-ready Delta aggregate tables using SQL and PySpark:

- Monthly claims and recorded payment summary
- Provider-level claims and recorded payment summary

Created line and bar visualizations in Databricks notebooks.

### Data Quality

Implemented completeness, uniqueness, validity, record-count and financial reconciliation checks. Persisted audit metrics with run identifiers, timestamps, statuses and failure reasons in an append-only Delta audit history.

## Key Engineering Decisions

- Preserved 68 valid secondary claim segments with missing dates rather than incorrectly deduplicating them.
- Retained $1,277,700 in synthetic recorded payments by including an explicit undated reporting bucket.
- Retained legitimate negative and zero-dollar payments.
- Used decimal data types for financial precision.
- Preserved identifiers as strings to retain leading zeros.
- Used overwrite for business tables and append for audit history.

## Verified Results

| Metric | Result |
|---|---:|
| Bronze records | 66,773 |
| Silver records | 66,773 |
| Unique Silver composite keys | 66,773 |
| Monthly Gold rows | 39 |
| Provider Gold rows | 2,675 |
| Duplicate business keys | 0 |
| Null business keys | 0 |
| Recorded payment total | $639,260,180 |
| Financial reconciliation difference | $0.00 |
| Automated tests passed | 7/7 |

## Orchestration and Monitoring

Implemented a four-task Lakeflow Job with sequential dependencies:

```text
bronze_ingestion
       |
       v
silver_transformation
       |
       v
gold_analytics
       |
       v
data_quality
```

Verified successful workflow execution, inspected run history, implemented parameterized failure simulation and configured a daily schedule. The schedule is paused to conserve Free Edition resources.

## Governance

Organized data assets into Bronze, Silver, Gold and Audit schemas within the existing Unity Catalog workspace catalog.

Implemented table and column documentation, synthetic-data classification tags, a privilege-assignment exercise and lineage inspection.

## Automated Testing

Implemented six transformation test cases and one integration test using pytest.

Tests cover:

- Valid claim transformations
- Negative payments
- Missing secondary-segment dates
- Malformed dates
- Missing payments
- Invalid date ranges
- Medallion record-count and payment reconciliation

All seven test cases passed in Databricks.

## How to Run

1. Create a Databricks Free Edition workspace.
2. Download the CMS Sample 1 inpatient claims CSV and rename it to `inpatient_claims.csv`.
3. Run `01_storage_setup` to create the project schemas and managed volume in the existing `workspace` catalog.
4. Upload the CSV to `/Volumes/workspace/bronze/raw_files/`.
5. Execute notebooks `02_bronze_ingestion` through `05_data_quality` sequentially.
6. Run `06_unity_catalog_governance` to apply governance metadata.
7. Run `07_run_tests` to execute the automated tests.
8. Configure a Lakeflow Job with the four recurring processing notebooks.

## Scope and Limitations

- Personal learning project using Databricks Free Edition.
- Batch processing of a static synthetic dataset.
- Full-refresh ingestion rather than incremental CDC or streaming.
- Used an existing managed catalog due to a catalog-creation storage configuration issue.
- Custom PySpark quality checks rather than native Lakeflow Declarative Pipeline expectations.
- No production deployment, real patient data or production security compliance claims.

## Future Enhancements

- Databricks CLI and Declarative Automation Bundles
- Automated CI/CD workflows
- Lakeflow Spark Declarative Pipelines and native expectations
- Incremental ingestion using Auto Loader
- Power BI or Tableau integration