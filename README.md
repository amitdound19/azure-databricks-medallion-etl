# Enterprise Multi-Source Incremental ETL Pipeline Using Azure Databricks

An end-to-end Azure Data Engineering project that integrates Salesforce CRM data using REST APIs and processes it through a scalable Medallion Architecture using Azure Databricks, PySpark, Delta Lake, and Unity Catalog.

---

## 1. Project Overview

This project demonstrates an enterprise-style incremental ETL pipeline that extracts data from Salesforce CRM and processes it through Raw, Bronze, Silver, and Gold layers.

The pipeline supports incremental data ingestion using Salesforce `SystemModstamp` as a watermark column. It handles data cleansing, standardization, deduplication, data quality validation, quarantine management, and historical tracking using Slowly Changing Dimension Type 2 (SCD Type 2).

Databricks Workflows orchestrates the pipeline, while GitHub Actions and Databricks Asset Bundles support CI/CD deployment across development and production environments.

### Key Objectives

- Integrate Salesforce CRM using REST APIs.
- Implement incremental data ingestion using watermarks.
- Build a Medallion Architecture using Delta Lake.
- Apply data cleansing and data quality rules.
- Implement SCD Type 2 for historical tracking.
- Maintain pipeline audit and quarantine records.
- Automate deployment using GitHub Actions.
- Apply Unity Catalog for data governance.

---

## 2. Technology Stack

| Technology | Purpose |
|---|---|
| Azure Data Lake Storage Gen2 | Cloud data storage |
| Azure Databricks | Data engineering and processing |
| PySpark | Distributed data transformation |
| Spark SQL | Data querying and validation |
| Delta Lake | ACID transactions and MERGE operations |
| Salesforce CRM | Source system |
| Salesforce REST API | Data extraction |
| Azure Key Vault | Secure secret management |
| Unity Catalog | Data governance and access management |
| Databricks Workflows | Pipeline orchestration |
| GitHub | Source code management |
| GitHub Actions | CI/CD automation |
| Databricks Asset Bundles | Deployment management |
| Visual Studio Code | Local development |

---

## 3. Architecture

### Medallion Architecture

```text
             Salesforce CRM
                    |
                    |
             Salesforce REST API
                    |
                    v
          Incremental Data Extraction
                    |
              Watermark Check
                    |
                    v
              RAW LAYER
          Raw JSON Files in ADLS
                    |
                    v
             BRONZE LAYER
             Delta Tables
                    |
                    v
              SILVER LAYER
       Data Cleansing and Standardization
       Deduplication and Data Quality
                    |
             Invalid Records
                    |
                    v
              QUARANTINE
                    |
                    v
               GOLD LAYER
          Dimensions and Fact Tables
                    |
          SCD Type 2 Processing
                    |
             Aggregation Tables
```

### CI/CD Architecture

```text
       Visual Studio Code
                |
                v
          GitHub Repository
                |
          Develop Branch
                |
                v
        GitHub Actions CI/CD
                |
                v
       Databricks Asset Bundles
                |
                v
       Azure Databricks DEV

       Main Branch
                |
                v
        GitHub Actions CI/CD
                |
                v
       Databricks Asset Bundles
                |
                v
       Azure Databricks PROD
```

---

## 4. Data Lake Structure

The ADLS Gen2 storage account follows this folder structure:

```text
de-project/
|
|-- raw/
|   |-- rest_api/
|   |-- azure_sql/
|
|-- bronze/
|   |-- rest_api/
|   |-- azure_sql/
|
|-- silver/
|
|-- gold/
|   |-- dimensions/
|   |-- facts/
|   |-- aggregations/
|
|-- checkpoints/
|
|-- audit/
|
|-- quarantine/
|
|-- metadata/
```

Note: The Azure SQL folders are reserved in the planned storage structure. The implemented source integration in this project is Salesforce CRM.

---

## 5. Source System

Salesforce CRM is the source system.

The pipeline extracts data from the following Salesforce objects:

| Salesforce Object | Description |
|---|---|
| Account | Customer and company information |
| Contact | Customer contact information |
| Opportunity | Sales opportunity information |

### Salesforce REST API

The pipeline uses Salesforce SOQL queries to retrieve source records.

Example Account query:

```sql
SELECT
    Id,
    Name,
    Industry,
    Phone,
    Website,
    AnnualRevenue,
    BillingCity,
    SystemModstamp
FROM Account
```

Example Contact query:

```sql
SELECT
    Id,
    FirstName,
    LastName,
    Email,
    Phone,
    AccountId,
    SystemModstamp
FROM Contact
```

Example Opportunity query:

```sql
SELECT
    Id,
    Name,
    AccountId,
    StageName,
    Amount,
    CloseDate,
    Probability,
    SystemModstamp
FROM Opportunity
```

---

## 6. Incremental Data Ingestion

The project implements incremental data ingestion using Salesforce `SystemModstamp`.

### Processing Steps

1. Authenticate with Salesforce using OAuth Client Credentials Flow.
2. Retrieve the latest successful watermark from the metadata table.
3. Build an incremental SOQL query using the watermark.
4. Extract new and updated Salesforce records.
5. Apply a five-minute overlap window to avoid missing records near the watermark boundary.
6. Filter previously processed records.
7. Write new records into the Raw layer.
8. Update the watermark only after successful pipeline processing.

### Watermark Table

```text
adb_de_project_dev.metadata.ingestion_watermark
```

The watermark table maintains the latest successfully processed timestamp for each Salesforce object.

### Benefits

- Reduces unnecessary API calls and data processing.
- Processes only new and updated records.
- Supports reliable incremental loading.
- Prevents repeated processing of previously processed records.

---

## 7. Bronze Layer

The Bronze layer stores extracted Salesforce records as Delta tables.

### Responsibilities

- Read Raw JSON files.
- Add ingestion metadata.
- Preserve source records.
- Store data in Delta format.
- Track source run information.

### Bronze Tables

```text
adb_de_project_dev.bronze.salesforce_account
adb_de_project_dev.bronze.salesforce_contact
adb_de_project_dev.bronze.salesforce_opportunity
```

---

## 8. Silver Layer

The Silver layer performs data cleansing, standardization, validation, and deduplication.

### Transformations

- Standardize string columns.
- Trim unnecessary spaces.
- Validate mandatory fields.
- Validate data types.
- Handle invalid dates and numeric values.
- Remove duplicate Salesforce records.
- Retain the latest record using window functions.
- Send invalid records to the quarantine table.

### Deduplication Example

```python
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

window_spec = (
    Window
    .partitionBy("Id")
    .orderBy(col("SystemModstamp").desc())
)

deduplicated_df = (
    source_df
    .withColumn(
        "row_number",
        row_number().over(window_spec)
    )
    .filter(col("row_number") == 1)
    .drop("row_number")
)
```

### Silver Tables

```text
adb_de_project_dev.silver.salesforce_account
adb_de_project_dev.silver.salesforce_contact
adb_de_project_dev.silver.salesforce_opportunity
```

---

## 9. Data Quality and Quarantine

The project implements data quality validation to identify invalid records before loading them into the Silver layer.

### Data Quality Rules

- Salesforce record ID must not be null.
- SystemModstamp must not be null.
- Account Name must not be null.
- Contact LastName must not be null.
- Opportunity Name must not be null.
- Opportunity CloseDate must be valid.
- Opportunity Amount must not be negative.
- Invalid numeric values are rejected.

### Quarantine Table

```text
adb_de_project_dev.metadata.quarantine_records
```

Invalid records are stored with relevant information, including:

- Source object
- Record ID
- Rejection reason
- Original record data
- Pipeline run information
- Quarantine timestamp

The quarantine process uses Delta MERGE to support idempotent writes and prevent duplicate quarantine records during repeated processing.

---

## 10. Gold Layer

The Gold layer contains business-ready dimensions, facts, and aggregations.

### Gold Tables

| Table | Description |
|---|---|
| dim_account | Account dimension with historical tracking |
| dim_contact | Contact dimension |
| fact_opportunity | Opportunity fact table |
| sales_aggregation | Sales aggregations by account and stage |

### SCD Type 2 Implementation

SCD Type 2 is implemented on the Account dimension to preserve historical changes.

When an existing Account record changes:

1. Identify the changed record.
2. Expire the existing current record.
3. Set its effective end timestamp.
4. Insert a new version of the Account record.
5. Set the new version as current.

### SCD Type 2 Columns

```text
account_sk
account_id
account_name
industry
phone
website
annual_revenue
billing_city
effective_start_timestamp
effective_end_timestamp
is_current
created_timestamp
updated_timestamp
```

### SCD Type 1

The Contact dimension uses SCD Type 1 to maintain the latest contact information without preserving historical versions.

---

## 11. Audit Logging

The project maintains pipeline execution details in an audit table.

### Audit Table

```text
adb_de_project_dev.metadata.pipeline_audit
```

### Audit Information

- Pipeline run ID
- Source run ID
- Environment
- Layer name
- Start timestamp
- End timestamp
- Execution duration
- Input record count
- Output record count
- Execution status
- Error message
- Created timestamp

Audit records are generated for:

- Raw
- Bronze
- Silver
- Gold

This helps monitor pipeline execution and identify failed processing stages.

---

## 12. Security and Secret Management

Azure Key Vault is used to securely manage Salesforce application credentials.

### Key Vault Secrets

```text
salesforce-client-id
salesforce-client-secret
```

The project uses:

- Azure Key Vault
- Azure Databricks Unity Catalog
- Azure Databricks Access Connector
- Managed Identity
- Unity Catalog Storage Credential
- Unity Catalog External Location
- Unity Catalog Service Credential
- Unity Catalog Connection

Sensitive credentials are retrieved securely at runtime rather than hardcoded into source code.

---

## 13. Orchestration

Azure Databricks Workflows orchestrates the end-to-end pipeline.

### Pipeline Execution Order

```text
1. Salesforce Authentication
          |
2. Raw Incremental Ingestion
          |
3. Bronze Processing
          |
4. Silver Processing
          |
5. Gold Processing
          |
6. Watermark Update
          |
7. Pipeline Completion
```

Watermarks are updated only after successful processing of the pipeline stages.

---

## 14. CI/CD Implementation

The project uses GitHub Actions and Databricks Asset Bundles for CI/CD.

### Branch Strategy

| Branch | Environment |
|---|---|
| develop | Development |
| main | Production |

### Deployment Process

1. Develop and update code in Visual Studio Code.
2. Commit and push changes to the GitHub repository.
3. GitHub Actions executes the configured CI/CD workflow.
4. Validate the Databricks Asset Bundle configuration.
5. Deploy the project to the appropriate Databricks environment.
6. Execute the Databricks Workflow.

Production deployment uses the `main` branch.

### Deployment Commands

Validate development configuration:

```bash
databricks bundle validate -t dev
```

Deploy to development:

```bash
databricks bundle deploy -t dev
```

Validate production configuration:

```bash
databricks bundle validate -t prod
```

Deploy to production:

```bash
databricks bundle deploy -t prod
```

Production deployment requires the appropriate production workspace configuration and authentication.

---

## 15. Project Structure

```text
azure-databricks-medallion-etl/
|
|-- .github/
|   |-- workflows/
|
|-- config/
|
|-- resources/
|   |-- jobs.yml
|
|-- src/
|   |
|   |-- ingestion/
|   |   |-- salesforce_auth.py
|   |   |-- api_extraction.py
|   |   |-- salesforce_raw_ingestion.py
|   |
|   |-- bronze/
|   |   |-- salesforce_to_bronze.py
|   |
|   |-- silver/
|   |   |-- salesforce_to_silver.py
|   |
|   |-- gold/
|   |
|   |-- main/
|       |-- main_pipeline.py
|
|-- tests/
|
|-- databricks.yml
|-- README.md
```

---

## 16. Project Validation and Testing

The project was tested using actual Salesforce CRM records and Azure Databricks job executions.

### Validation Results

| Validation | Result |
|---|---|
| Salesforce API authentication | Passed |
| Incremental extraction | Passed |
| Raw ingestion | Passed |
| Bronze processing | Passed |
| Silver cleansing | Passed |
| Deduplication | Passed |
| Data quality validation | Passed |
| Quarantine processing | Passed |
| Gold dimension and fact creation | Passed |
| SCD Type 2 historical tracking | Passed |
| Audit logging | Passed |
| Watermark management | Passed |
| No-change rerun test | Passed |
| Real incremental update test | Passed |
| Duplicate prevention on rerun | Passed |

### Latest Final Validation

```text
Total Checks : 22
Passed       : 22
Failed       : 0

FINAL RESULT : ALL VALIDATIONS PASSED
```

The final validation confirmed:

- Three Bronze tables available.
- Three Silver tables available with no duplicate Salesforce IDs.
- Four Gold tables available.
- Five unique Accounts with one current SCD Type 2 record each.
- Five historical versions for ABC Technologies.
- Four successful audit records for the latest pipeline execution.
- Quarantine table available with historical test records.

---

## 17. Key Engineering Concepts Demonstrated

This project demonstrates practical implementation of:

- REST API integration
- OAuth 2.0 authentication
- Incremental data ingestion
- Watermark-based extraction
- Medallion Architecture
- Delta Lake
- PySpark transformations
- Spark SQL
- Window functions
- Deduplication
- Data quality validation
- Quarantine management
- Delta MERGE
- SCD Type 1
- SCD Type 2
- Pipeline audit logging
- Error handling
- Idempotent processing
- Unity Catalog
- Managed Identity
- Azure Key Vault
- Databricks Workflows
- GitHub Actions
- CI/CD
- Databricks Asset Bundles

---

## 18. Future Enhancements

Potential future improvements include:

- Add automated unit and integration tests.
- Improve pipeline monitoring and alerting.
- Add more Salesforce objects.
- Implement automated recovery and retry mechanisms.
- Improve deployment validation and rollback procedures.
- Add production-specific security and access policies.

---

## 19. Author

**Data Engineering Project**

Technologies: Azure Databricks | PySpark | Delta Lake | ADLS Gen2 | Salesforce REST API | Unity Catalog | GitHub Actions

GitHub Repository:

https://github.com/amitdound19/azure-databricks-medallion-etl

---

**Project:** Enterprise Multi-Source Incremental ETL Pipeline Using Azure Databricks

**Architecture:** Medallion Architecture (Raw → Bronze → Silver → Gold)

**Source System:** Salesforce CRM

