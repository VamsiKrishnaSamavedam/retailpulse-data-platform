# RetailPulse — End-to-End Cloud Data Engineering Platform

RetailPulse is a production-style data engineering portfolio project that demonstrates batch ingestion, cloud data-lake processing, dimensional modeling, orchestration, event-driven processing, data quality, observability, and business intelligence.

The platform processes a simulated retail workload of **100K+ orders** across customers, products, order items, payments, and shipments using **PostgreSQL, Python, Docker, AWS, Snowflake, dbt, Apache Airflow, and Power BI**.

> **Project status:** Core platform complete. Batch pipeline, Snowflake warehouse, dbt transformations, Airflow orchestration, event-driven SQS/Lambda flow, monitoring, and a 3-page Power BI report have been implemented and validated end to end.

---

## Architecture

```mermaid
flowchart LR
    A[(PostgreSQL OLTP)] --> B[Python Incremental Ingestion]
    B --> C[(Amazon S3 Bronze)]
    C --> D[AWS Glue / PySpark]
    D --> E[(Amazon S3 Silver - Parquet)]
    E --> F[AWS Glue Data Catalog / Athena]
    E --> G[(Snowflake Silver)]
    G --> H[dbt Staging + Intermediate + Marts]
    H --> I[(Snowflake Gold)]
    I --> J[Power BI]

    K[Apache Airflow] --> B
    K --> D
    K --> G
    K --> H

    P[Python Event Producer] --> Q[Amazon SQS]
    Q --> R[AWS Lambda]
    R --> S[(S3 Event Zone)]
    R -->|failed processing / retries| T[Dead-Letter Queue]
    T --> U[CloudWatch Alarm]
    U --> V[SNS Email Alert]
```

---

## Technology Stack

| Layer | Technologies |
|---|---|
| Source System | PostgreSQL, Docker |
| Batch Ingestion | Python, psycopg, boto3 |
| Data Lake | Amazon S3 |
| Distributed Processing | AWS Glue, PySpark |
| Catalog / Ad-hoc Validation | AWS Glue Data Catalog, Amazon Athena |
| Data Warehouse | Snowflake |
| Transformation / Testing | dbt |
| Orchestration | Apache Airflow |
| Event-Driven Processing | Amazon SQS, AWS Lambda |
| Monitoring / Alerting | Amazon CloudWatch, Amazon SNS |
| Analytics | Power BI |
| Local Development | Python virtual environments, Docker Compose, Git |

### AWS services demonstrated

**Amazon S3 • AWS Glue • PySpark • Glue Data Catalog • Athena • SQS • Lambda • CloudWatch • SNS • IAM**

---

## Implementation Evidence

The screenshots below are sanitized implementation evidence from the working RetailPulse environment.

### AWS data lake and distributed processing

<p align="center">
  <img src="docs/images/aws_s3_bronze_silver.png" alt="Amazon S3 Bronze and Silver data lake structure" width="48%">
  <img src="docs/images/aws_glue_job_success.png" alt="Successful AWS Glue PySpark job run" width="48%">
</p>

### AWS event processing and monitoring

<p align="center">
  <img src="docs/images/aws_sqs_queues.png" alt="Amazon SQS main queue and dead-letter queue" width="48%">
  <img src="docs/images/aws_lambda_consumer.png" alt="AWS Lambda SQS order consumer" width="48%">
</p>

### Orchestration and analytics

<p align="center">
  <img src="docs/images/airflow_pipeline_success.png" alt="Successful Apache Airflow RetailPulse DAG" width="48%">
  <img src="docs/images/powerbi_executive_overview.png" alt="RetailPulse Power BI Executive Overview" width="48%">
</p>

---

## Source Data Model

RetailPulse starts with a normalized PostgreSQL OLTP system containing six core entities:

- `customers`
- `products`
- `orders`
- `order_items`
- `payments`
- `shipments`

The synthetic workload contains approximately:

- **10K+ customers**
- **1K products**
- **100K+ orders**
- related order-item, payment-attempt, and shipment records

The source workload is intentionally relational so the project demonstrates realistic extraction, joins, primary/foreign-key behavior, and downstream dimensional modeling.

---

## Batch Data Pipeline

### 1. PostgreSQL → S3 Bronze

Python ingestion jobs extract source records and write raw CSV batches to Amazon S3.

The incremental load uses:

- timestamp watermarks
- primary-key tie breakers
- persisted control-state metadata
- deterministic ordering
- watermark advancement only after successful S3 upload

This allows repeatable incremental extraction rather than reloading the entire transactional database on every run.

#### S3 Bronze / Silver storage

![Amazon S3 Bronze and Silver structure](docs/images/aws_s3_bronze_silver.png)

### 2. S3 Bronze → S3 Silver

A reusable **parameterized AWS Glue PySpark job** processes all six source entities.

Silver processing includes:

- explicit schema casting
- null / blank normalization
- business-rule validation
- primary-key deduplication
- invalid-record quarantine
- processing metadata
- Snappy-compressed Parquet output

The same Glue job is launched with a different `TABLE_NAME` parameter for each entity, avoiding six separate transformation codebases.

#### Glue job configuration

![AWS Glue job configuration](docs/images/aws_glue_job_configuration.png)

#### Successful Glue execution

![Successful AWS Glue job](docs/images/aws_glue_job_success.png)

### 3. Glue Catalog + Athena

The Silver Parquet layer is cataloged using AWS Glue Data Catalog and validated through Athena queries for row counts, joins, order aggregation, product performance, and other sanity checks.

<p align="center">
  <img src="docs/images/aws_glue_catalog_tables.png" alt="AWS Glue Data Catalog RetailPulse Silver tables" width="48%">
  <img src="docs/images/aws_athena_validation.png" alt="Amazon Athena Silver validation query" width="48%">
</p>

### 4. Snowflake Silver

Canonical Silver Parquet datasets are loaded into native Snowflake tables, creating the warehouse boundary between engineering-ready Silver data and analytics-ready Gold models.

![Snowflake Silver and Gold schemas](docs/images/snowflake_silver_gold.png)

---

## dbt Transformation Layer

The dbt project standardizes source identifiers, builds reusable transformation models, and creates the final dimensional warehouse.

### Model layers

```text
Snowflake SILVER
      ↓
dbt staging views
      ↓
intermediate enrichment
      ↓
Gold dimensional marts
```

### Gold dimensional model

**Dimensions**

- `DIM_CUSTOMER`
- `DIM_PRODUCT`
- `DIM_DATE`

**Facts**

- `FACT_SALES` — one row per order item
- `FACT_PAYMENTS` — one row per payment attempt
- `FACT_SHIPMENTS` — one row per shipment

Keeping payment and shipment facts separate from order-item sales prevents fanout and many-to-many metric inflation.

### Data quality

The dbt build validates:

- not-null constraints
- uniqueness
- referential integrity
- dimension/fact key relationships

The completed project currently runs **43 automated dbt data tests**, with the full dbt build successfully validated.

---

## Apache Airflow Orchestration

The batch workflow is orchestrated as a dependency-driven Airflow DAG.

```text
incremental_ingestion
        ↓
┌────────────────────────────────────┐
│ glue_customers                     │
│ glue_products                      │
│ glue_orders                        │
│ glue_order_items                   │
│ glue_payments                      │
│ glue_shipments                     │
└────────────────────────────────────┘
        ↓
refresh_snowflake_silver
        ↓
dbt_build
        ↓
validate_gold_layer
```

The six Glue tasks run in parallel and converge before Snowflake refresh and dbt execution.

A complete end-to-end DAG run has been successfully executed and validated.

![Successful RetailPulse Airflow DAG](docs/images/airflow_pipeline_success.png)

### Orchestration behavior demonstrated

- task dependencies
- parallel cloud jobs
- retry handling
- downstream blocking on failure
- selective task retry after fixes
- AWS integration from containerized Airflow workers
- Snowflake key-pair authentication
- final Gold-layer validation

---

## Event-Driven Ingestion

RetailPulse also includes a near-real-time event-processing path independent of the scheduled batch pipeline.

```text
Python Order Event Producer
        ↓
Amazon SQS
        ↓
AWS Lambda
        ↓
validation + enrichment
        ↓
partitioned JSON in Amazon S3
```

The implementation demonstrates:

- asynchronous producer/consumer architecture
- JSON event validation
- unique event IDs
- idempotent S3 object naming
- SQS batch consumption
- retry behavior
- partial batch failure handling
- dead-letter queue processing

<p align="center">
  <img src="docs/images/aws_sqs_queues.png" alt="Amazon SQS queues" width="48%">
  <img src="docs/images/aws_lambda_consumer.png" alt="AWS Lambda order event consumer" width="48%">
</p>

### Failure path

An intentionally malformed order event was used to validate the failure workflow:

```text
Bad Event
   ↓
SQS
   ↓
Lambda validation failure
   ↓
Retries
   ↓
Dead-Letter Queue
```

The failed event was successfully redriven to the DLQ after the configured receive attempts.

---

## Monitoring and Alerting

Operational monitoring is implemented with CloudWatch and SNS.

Current monitoring includes:

- Lambda error alarm
- SQS backlog alarm
- DLQ message alarm
- CloudWatch metrics and logs
- SNS email notifications

The DLQ alert path was tested end to end from failed message → CloudWatch alarm → SNS → email notification.

<p align="center">
  <img src="docs/images/aws_cloudwatch_alarms.png" alt="Amazon CloudWatch RetailPulse alarms" width="48%">
  <img src="docs/images/aws_sns_alert.png" alt="Amazon SNS RetailPulse alert" width="48%">
</p>

---

## Power BI Analytics

Power BI connects to the **Snowflake Gold dimensional model** rather than raw or staging datasets.

The report contains three pages:

### Executive Overview

- Total Sales
- Gross Profit
- Total Orders
- Average Order Value
- Profit Margin
- Total Customers
- Sales Trend
- Category performance
- Top products
- Geographic performance

![Power BI Executive Overview](docs/images/powerbi_executive_overview.png)

### Product Analysis

- Sales and profit by category
- Top brands
- Top products by sales
- Top products by gross profit
- Product sales vs. profitability
- Items sold and discount analysis

![Power BI Product Analysis](docs/images/powerbi_product_analysis.png)

### Customer Analysis

- Total customers
- Sales per customer
- Orders per customer
- Average order value
- Top customers
- Customer geography
- Signup trends

![Power BI Customer Analysis](docs/images/powerbi_customer_analysis.png)

---

## Repository Structure

```text
retailpulse-data-platform/
├── source/
│   ├── data_generator/          # synthetic retail source data
│   ├── postgres/                # PostgreSQL schema initialization
│   ├── ingestion/               # full + incremental S3 ingestion
│   ├── glue/                    # parameterized Glue/PySpark processing
│   └── streaming/               # SQS event producer
├── orchestration/
│   └── airflow/                 # Dockerized Airflow + RetailPulse DAG
├── transformation/
│   └── retailpulse_dbt/         # staging, intermediate and Gold dbt models
├── docs/
│   └── images/                  # implementation evidence and dashboards
├── retailpulse_BI.pbix          # Power BI report
├── compose.yaml                 # PostgreSQL source environment
├── requirements.txt
└── README.md
```

---

## Key Engineering Decisions

### Separate fact-table grains

Sales, payment attempts, and shipments are modeled independently to prevent incorrect aggregations caused by joining multiple transactional grains into one fact table.

### Reusable parameterized Glue processing

One PySpark transformation framework processes six entities using configuration and runtime parameters instead of duplicating jobs.

### Incremental source ingestion

Watermarks and primary-key tie breakers provide deterministic incremental extraction from PostgreSQL.

### Analytics only from Gold

Power BI consumes dimensional Gold tables rather than querying operational or intermediate datasets directly.

### At-least-once event processing

The SQS/Lambda pipeline uses unique event IDs and deterministic object names to reduce duplicate-event impact.

### Failure isolation

Invalid event-processing failures are retried and eventually isolated in a DLQ instead of silently dropping messages or blocking healthy events.

---

## Validation Milestones

- ✅ PostgreSQL source and synthetic data generation
- ✅ Full and incremental S3 ingestion
- ✅ Six-entity Glue/PySpark Silver processing
- ✅ Validation, deduplication, and quarantine flow
- ✅ Glue Catalog and Athena verification
- ✅ Snowflake Silver ingestion
- ✅ dbt staging, intermediate, and Gold marts
- ✅ 43 automated dbt tests
- ✅ Successful end-to-end Airflow DAG
- ✅ Six parallel Glue executions from Airflow
- ✅ SQS → Lambda → S3 event flow
- ✅ Retry and DLQ failure-path validation
- ✅ CloudWatch + SNS email alert validation
- ✅ Snowflake → Power BI integration
- ✅ Three-page Power BI analytical report

---

## Security Practices

The repository does **not** intentionally store cloud credentials or private keys.

Local configuration should be supplied through environment variables / local configuration files that are excluded from Git.

Examples of secrets that must never be committed:

- AWS credentials
- Snowflake passwords
- Snowflake RSA private keys
- database passwords
- Airflow Fernet keys
- `.env` files

---

## Future Enhancements

The core RetailPulse platform is complete. Potential v1.1 enhancements include:

- Infrastructure as Code with Terraform
- GitHub Actions CI/CD
- dedicated least-privilege Airflow and BI roles
- automated deployment of dbt / Airflow changes
- pipeline performance benchmarking
- additional operational dashboards

These are optional extensions rather than dependencies for the working v1 platform.

---

## What This Project Demonstrates

RetailPulse was built to demonstrate practical Data Engineering skills across the full lifecycle:

**source-system design → incremental ingestion → data lake → distributed processing → cloud warehouse → dimensional modeling → automated testing → orchestration → event-driven processing → observability → analytics**.
