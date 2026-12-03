# RetailPulse Data Platform

**Technical audit and master profile** · Source revision [81cee4f](https://github.com/VamsiKrishnaSamavedam/retailpulse-data-platform/tree/81cee4f3fbb02cb66e6fca680f1108e0c10c7411) · 63 tracked files before this document. The audit covers the Git tree and history, all source and configuration files, 14 screenshots, and the Power BI report package. Runtime observations below come from committed artifacts. The audit did not execute the cloud pipeline.

## 1. Executive Summary & Business Problem

RetailPulse gives a retail analyst one place to examine sales, gross profit, product performance, and customer buying patterns across a simulated order lifecycle. It takes six related PostgreSQL tables through S3, AWS Glue and Snowflake to a three-page Power BI report. Its most consequential modeling decision is to keep order lines, payment attempts, and shipments at separate grains: a payment retry should never double a sale. A parallel event demonstration exercises order-message delivery and failure alerting independently of the warehouse refresh. [001_create_schema.sql](source/postgres/init/001_create_schema.sql) · [int_sales_enriched.sql](transformation/retailpulse_dbt/models/intermediate/int_sales_enriched.sql) · [fact_payments.sql](transformation/retailpulse_dbt/models/marts/fact_payments.sql) · [fact_shipments.sql](transformation/retailpulse_dbt/models/marts/fact_shipments.sql) · [retailpulse_BI.pbix](retailpulse_BI.pbix) · [order_event_producer.py](source/streaming/producer/order_event_producer.py) · [README.md](README.md)

## 2. System Architecture & End-to-End Data Flow

```mermaid
flowchart LR
    Seed["Seed and change generators"] --> PG[(PostgreSQL OLTP)]
    PG --> Extract["Python full or incremental extract"]
    Extract <--> Cursor["S3 JSON watermarks"]
    Extract --> Bronze["S3 Bronze / dated CSV"]
    Bronze --> Glue["AWS Glue / PySpark by entity"]
    Glue --> Silver["S3 Silver / Snappy Parquet"]
    Glue --> Rejects["S3 quarantine / append"]
    Silver --> Cat["Glue Data Catalog"] --> Athena["Athena validation"]
    Silver --> Copy["Snowflake stage and COPY"] --> SF[(Snowflake SILVER)]
    SF --> Stg["dbt staging views"] --> Int["Sales enrichment view"]
    Stg --> Gold["GOLD facts and dimensions"]
    Int --> Gold --> BI["Power BI"]
    Air["Manual Airflow DAG"] -.-> Extract
    Air -.-> Glue
    Air -.-> Copy
    Air -.-> Build["dbt build and data tests"] -.-> Gold
    Gold --> Check["Airflow nonempty checks"]
    Prod["Order event producer"] --> Q["SQS standard queue"]
    Q --> L["Lambda consumer"] --> JSON["S3 event JSON"]
    Q -->|redrive after failed processing| DLQ["SQS dead-letter queue"]
    Q -.-> CW["CloudWatch alarms"]
    L -.-> CW
    DLQ -.-> CW
    CW --> SNS["SNS email"]
```

The catalog is an alternative query surface over Silver. The warehouse loads from its S3 stage. The event branch terminates at an event zone and has no checked-in path into Gold. The diagram's Lambda write and redrive behavior follow the README's account of the deployment. The repository includes the producer and console evidence for the SQS trigger, queues, alarm and subscription. [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [aws_glue_catalog_tables.png](docs/images/aws_glue_catalog_tables.png) · [order_event_producer.py](source/streaming/producer/order_event_producer.py) · [aws_lambda_consumer.png](docs/images/aws_lambda_consumer.png) · [aws_sqs_queues.png](docs/images/aws_sqs_queues.png) · [aws_cloudwatch_alarms.png](docs/images/aws_cloudwatch_alarms.png) · [aws_sns_alert.png](docs/images/aws_sns_alert.png) · [README.md](README.md)

1. **Bootstrap outside Airflow.** Root Compose initializes six PostgreSQL tables on a fresh data volume. The seed generator truncates and repopulates the tables. Full extraction writes headered UTF-8 CSVs to `bronze/postgres/<table>/ingestion_date=YYYY-MM-DD/`. Initialize the JSON cursor from the greatest timestamp/ID pair in each table after the baseline export. This ordering assumes a quiescent source during handoff. The optional change generator supplies later inserts and updates. [compose.yaml](compose.yaml) · [001_create_schema.sql](source/postgres/init/001_create_schema.sql) · [generate_seed_data.py](source/data_generator/generate_seed_data.py) · [full_load_to_s3.py](source/ingestion/full_load_to_s3.py) · [initialize_watermarks.py](source/ingestion/initialize_watermarks.py) · [generate_incremental_data.py](source/data_generator/generate_incremental_data.py)
2. **Trigger the recurring workflow manually.** The DAG `retailpulse_end_to_end_pipeline` has `schedule=None`, catchup disabled, one active run, and one default retry after two minutes. Its first task runs the incremental Python entry point. The query orders each table by timestamp and primary key, fetches in groups of 5,000, and writes to a temporary CSV. Empty extracts produce no new object. A successful upload precedes a per-table update to `control/postgres/watermarks.json`. [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [table_config.py](source/ingestion/table_config.py) · [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py)
3. **Build Silver in parallel.** Six Glue operators invoke `retailpulse_bronze_to_silver`, one per entity. Each reads the entity's entire Bronze prefix, validates columns and values, appends rejected rows to quarantine when present, and overwrites its canonical Silver prefix. The window retains one valid version per primary key. The operators wait for completion before Snowflake refresh can start. [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [bronze_to_silver.py](source/glue/bronze_to_silver.py)
4. **Load Snowflake.** The refresh task selects `RETAILPULSE_WH`, `RETAILPULSE.SILVER`, truncates each destination, then reloads from `@RETAILPULSE_SILVER_STAGE/<table>/` using `RETAILPULSE_PARQUET_FORMAT`, case-insensitive column matching and `FORCE=TRUE`. It counts each loaded table and raises on zero. Database resources, stage, integration, file format, warehouse and target table definitions are deployment prerequisites. Their provisioning DDL is outside this tree. [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [sources.yml](transformation/retailpulse_dbt/models/staging/sources.yml) · [snowflake_silver_gold.png](docs/images/snowflake_silver_gold.png)
5. **Build and validate Gold.** `dbt build` uses the mounted Snowflake profile. Six staging views feed a sales enrichment view and six physical marts. After the build, an Airflow task independently counts all six Gold tables and fails on any empty one. Power BI consumes the analytical model. Report refresh is outside this ten-task DAG. [profiles.yml](orchestration/airflow/config/dbt/profiles.yml) · [dbt_project.yml](transformation/retailpulse_dbt/dbt_project.yml) · [staging/schema.yml](transformation/retailpulse_dbt/models/staging/schema.yml) · [marts/schema.yml](transformation/retailpulse_dbt/models/marts/schema.yml) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [retailpulse_BI.pbix](retailpulse_BI.pbix)
6. **Exercise the independent event path.** A separate Python entry point sends ten synthetic `order_created` JSON messages by default to `retailpulse-order-events` in `us-east-1`, logging each event ID and SQS message ID. The payload includes a UUID, UTC event time, customer/product/order IDs, quantity, unit price, order amount and status. The README describes validation, partitioned event JSON, deterministic object naming, partial-batch failures and a malformed-message drill. Handler source, event-source mapping settings and redrive threshold are unavailable for independent code inspection. [order_event_producer.py](source/streaming/producer/order_event_producer.py) · [README.md](README.md) · [aws_lambda_consumer.png](docs/images/aws_lambda_consumer.png) · [aws_sqs_queues.png](docs/images/aws_sqs_queues.png) · [aws_s3_bronze_silver.png](docs/images/aws_s3_bronze_silver.png)

## 3. Tech Stack & Tooling Matrix

| Layer | Technology | Exact version (if pinned) | Role in project | Key files |
|---|---|---|---|---|
| Transactional source | PostgreSQL, Docker Compose | Image tag `postgres:18` (major only) | Persistent OLTP volume, initialization DDL, readiness probe | [compose.yaml](compose.yaml) · [001_create_schema.sql](source/postgres/init/001_create_schema.sql) |
| Generation and extraction | Python, Faker, psycopg[binary], python-dotenv, boto3 | Unpinned in root requirements | Generate related rows, extract through SQL, upload CSV and cursor JSON | [requirements.txt](requirements.txt) · [generate_seed_data.py](source/data_generator/generate_seed_data.py) · [config.py](source/ingestion/config.py) · [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) |
| Storage and distributed compute | S3, Glue, PySpark | Captured runtime: Glue 5.1, Spark 3.5, Python 3. No patch-level pins in source | Date-organized CSV input, UTC Spark processing, Snappy Parquet outputs | [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [aws_glue_job_configuration.png](docs/images/aws_glue_job_configuration.png) |
| Catalog and query | Glue Data Catalog, Athena | Managed services, engine revision unspecified | Six Parquet tables in `retailpulse_silver`, SQL inspection alongside the warehouse path | [aws_glue_catalog_tables.png](docs/images/aws_glue_catalog_tables.png) · [aws_athena_validation.png](docs/images/aws_athena_validation.png) |
| Orchestration | Apache Airflow, Amazon provider, CeleryExecutor | Airflow 3.3.1, Amazon provider 9.35.0 | Dependency graph, concurrent Glue tasks, retries, Snowflake and dbt execution | [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [Dockerfile](orchestration/airflow/Dockerfile) · [Airflow requirements](orchestration/airflow/requirements.txt) · [docker-compose.yaml](orchestration/airflow/docker-compose.yaml) |
| Orchestration services | Redis, PostgreSQL, Docker Compose | `redis:7.2-bookworm`, `postgres:16` | Celery broker and Airflow metadata/results database, distinct from retail OLTP | [docker-compose.yaml](orchestration/airflow/docker-compose.yaml) · [compose.yaml](compose.yaml) |
| Warehouse and authentication | Snowflake, snowflake-connector-python, cryptography | Connector unpinned, cryptography imported without a direct pin | Key-pair connection, staged Parquet loads and SQL validation | [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [Airflow requirements](orchestration/airflow/requirements.txt) · [profiles.yml](orchestration/airflow/config/dbt/profiles.yml) |
| Modeling and tests | dbt with Snowflake adapter | Adapter 1.12.0 in Airflow. Root adapter unpinned. The dbt project version 1.0.0 is project metadata | Views, dimensional tables and declarative tests. Dev profile uses four threads | [dbt_project.yml](transformation/retailpulse_dbt/dbt_project.yml) · [profiles.yml](orchestration/airflow/config/dbt/profiles.yml) · [Airflow requirements](orchestration/airflow/requirements.txt) · [requirements.txt](requirements.txt) |
| Events and alerts | SQS, Lambda, CloudWatch, SNS | Managed services, Lambda runtime unspecified | Independent event ingestion, redrive, backlog/error monitoring and email subscription | [order_event_producer.py](source/streaming/producer/order_event_producer.py) · [aws_lambda_consumer.png](docs/images/aws_lambda_consumer.png) · [aws_cloudwatch_alarms.png](docs/images/aws_cloudwatch_alarms.png) · [aws_sns_alert.png](docs/images/aws_sns_alert.png) |
| Serving | Power BI | Desktop build unspecified | Report package with embedded data model, three report pages and slicers | [retailpulse_BI.pbix](retailpulse_BI.pbix) · [powerbi_executive_overview.png](docs/images/powerbi_executive_overview.png) · [powerbi_product_analysis.png](docs/images/powerbi_product_analysis.png) · [powerbi_customer_analysis.png](docs/images/powerbi_customer_analysis.png) |

Root Compose runs the source database. The Airflow Compose file mounts the repository, DAGs, config, logs, AWS credentials and a Snowflake key directory. It defaults to the stock image. The custom Dockerfile installs the project dependencies and must be built/selected if those packages are needed. Connection settings and the dev target schema come from the environment. The refresh and final checks also name database, warehouse or schema explicitly, so environment overrides alone cannot relocate the entire pipeline. [compose.yaml](compose.yaml) · [docker-compose.yaml](orchestration/airflow/docker-compose.yaml) · [Dockerfile](orchestration/airflow/Dockerfile) · [config.py](source/ingestion/config.py) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [profiles.yml](orchestration/airflow/config/dbt/profiles.yml)

## 4. Codebase Walkthrough & Module Breakdown

### Source map and entry points

| Component | Inputs → outputs and responsibility |
|---|---|
| [001_create_schema.sql](source/postgres/init/001_create_schema.sql) · [compose.yaml](compose.yaml) | Docker initialization SQL establishes transactional constraints. A named volume retains data across container restarts. |
| [db.py](source/data_generator/db.py) · [test_connection.py](source/data_generator/test_connection.py) | The generator connection helper loads the project environment and connects to loopback. The smoke script prints the current database, user and PostgreSQL version. It requires a live connection. |
| [generate_seed_data.py](source/data_generator/generate_seed_data.py) · [generate_incremental_data.py](source/data_generator/generate_incremental_data.py) | The baseline uses Faker and Python random seed 42. It generates products, baskets, payment attempts including retries, and shipments for shipped/delivered orders. The change generator inserts customers, orders, items and payments and updates sampled customers' location and timestamp. It does not simulate every type of change in all six entities. |
| [__init__.py](source/ingestion/__init__.py) · [config.py](source/ingestion/config.py) · [table_config.py](source/ingestion/table_config.py) | The empty package marker accompanies environment-driven PostgreSQL/S3 settings and an explicit allowlist mapping each entity to its key and cursor column. The ingest configuration respects existing environment values. |
| [full_load_to_s3.py](source/ingestion/full_load_to_s3.py) · [initialize_watermarks.py](source/ingestion/initialize_watermarks.py) · [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) | Three standalone entry points export the baseline, establish the cursor, and land changes respectively. Only the third is the DAG's ingestion command. Both exporters use local temporary files and unique batch names. |
| [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [run_silver_jobs.ps1](source/ingestion/run_silver_jobs.ps1) | The Python Glue entry point handles schema/cast rules, quarantine, deduplication and Parquet output. The PowerShell alternative submits six CLI jobs using per-table JSON arguments and removes its temporary files. The DAG provides the completion barrier. |
| [order_event_producer.py](source/streaming/producer/order_event_producer.py) | Creates and publishes order-message JSON using an existing queue. Event IDs and synthetic order IDs are generated separately from PostgreSQL. |
| [docker-compose.yaml](orchestration/airflow/docker-compose.yaml) · [Dockerfile](orchestration/airflow/Dockerfile) · [Airflow requirements](orchestration/airflow/requirements.txt) | Container runtime and dependencies. Compose defines API server, scheduler, DAG processor, Celery worker, triggerer, initialization, databases and broker, with optional CLI/Flower services. |
| [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [profiles.yml](orchestration/airflow/config/dbt/profiles.yml) | Batch dependency graph, Snowflake connection and refresh, dbt invocation and final Gold gate. The dbt profile supplies target database/schema, role, warehouse and private key path. |
| [sources.yml](transformation/retailpulse_dbt/models/staging/sources.yml) · [dbt_project.yml](transformation/retailpulse_dbt/dbt_project.yml) · [staging/schema.yml](transformation/retailpulse_dbt/models/staging/schema.yml) · [marts/schema.yml](transformation/retailpulse_dbt/models/marts/schema.yml) | Source declarations, SQL materialization rules, and column-level tests. The model-by-model mapping is in §5. Custom analyses, macros, seeds, snapshots and singular tests directories contain placeholders. |
| [retailpulse_BI.pbix](retailpulse_BI.pbix) · [README.md](docs/README.md) · [README.md](README.md) | The PBIX contains the report definition and embedded DataModel. The guide describes screenshot handling. The root README records deployment context. The evidence gallery below links all captured implementation views. |
| [requirements.txt](requirements.txt) · [.gitignore](.gitignore) · [README.md](transformation/retailpulse_dbt/README.md) | Root dependencies, exclusions for credentials and generated artifacts, and a starter dbt README. The audited tree contains no lockfile, Terraform/CloudFormation deployment, CI workflow, notebook, archived application logs or standalone benchmark suite. |

<details>
<summary>Complete tracked directory tree at the audited commit (63 files)</summary>

```text
retailpulse-data-platform/
├── .gitignore
├── README.md
├── compose.yaml
├── docs/
│   ├── README.md
│   └── images/
│       ├── airflow_pipeline_success.png
│       ├── aws_athena_validation.png
│       ├── aws_cloudwatch_alarms.png
│       ├── aws_glue_catalog_tables.png
│       ├── aws_glue_job_configuration.png
│       ├── aws_glue_job_success.png
│       ├── aws_lambda_consumer.png
│       ├── aws_s3_bronze_silver.png
│       ├── aws_sns_alert.png
│       ├── aws_sqs_queues.png
│       ├── powerbi_customer_analysis.png
│       ├── powerbi_executive_overview.png
│       ├── powerbi_product_analysis.png
│       └── snowflake_silver_gold.png
├── orchestration/
│   └── airflow/
│       ├── Dockerfile
│       ├── config/
│       │   └── dbt/
│       │       └── profiles.yml
│       ├── dags/
│       │   └── retailpulse_pipeline.py
│       ├── docker-compose.yaml
│       └── requirements.txt
├── requirements.txt
├── retailpulse_BI.pbix
├── source/
│   ├── data_generator/
│   │   ├── db.py
│   │   ├── generate_incremental_data.py
│   │   ├── generate_seed_data.py
│   │   └── test_connection.py
│   ├── glue/
│   │   └── bronze_to_silver.py
│   ├── ingestion/
│   │   ├── __init__.py
│   │   ├── config.py
│   │   ├── full_load_to_s3.py
│   │   ├── incremental_load_to_s3.py
│   │   ├── initialize_watermarks.py
│   │   ├── run_silver_jobs.ps1
│   │   └── table_config.py
│   ├── postgres/
│   │   └── init/
│   │       └── 001_create_schema.sql
│   └── streaming/
│       └── producer/
│           └── order_event_producer.py
└── transformation/
    └── retailpulse_dbt/
        ├── .gitignore
        ├── README.md
        ├── analyses/
        │   └── .gitkeep
        ├── dbt_project.yml
        ├── macros/
        │   └── .gitkeep
        ├── models/
        │   ├── intermediate/
        │   │   └── int_sales_enriched.sql
        │   ├── marts/
        │   │   ├── dim_customer.sql
        │   │   ├── dim_date.sql
        │   │   ├── dim_product.sql
        │   │   ├── fact_payments.sql
        │   │   ├── fact_sales.sql
        │   │   ├── fact_shipments.sql
        │   │   └── schema.yml
        │   └── staging/
        │       ├── schema.yml
        │       ├── sources.yml
        │       ├── stg_customers.sql
        │       ├── stg_order_items.sql
        │       ├── stg_orders.sql
        │       ├── stg_payments.sql
        │       ├── stg_products.sql
        │       └── stg_shipments.sql
        ├── seeds/
        │   └── .gitkeep
        ├── snapshots/
        │   └── .gitkeep
        └── tests/
            └── .gitkeep
```

</details>

### Development history

`git log --stat -n 30` returned all nine reachable commits. The main implementation arrived in one commit, so these stats establish when files entered version control. They cannot establish time spent on individual components. Inspect the [audited history](https://github.com/VamsiKrishnaSamavedam/retailpulse-data-platform/commits/81cee4f3fbb02cb66e6fca680f1108e0c10c7411) for the file-level diffs.

| Commit, oldest first | Files changed | Change recorded |
|---|---:|---|
| `d0c5a8e` | 1 | Initial README, 2 insertions |
| `a4cb51d` | 1 | Expanded README, 395 insertions and 2 deletions |
| `35156b1` | 1 | Ignore rules, 50 insertions |
| `80704e2` | 49 | Platform implementation and PBIX, 4,308 text insertions |
| `d45bc37` | 1 | Removed empty Glue Gold placeholder |
| `0d8c21f` | 1 | Removed empty Silver quality placeholder |
| `1de5fb0` | 1 | Screenshot guide, 12 insertions |
| `963af41` | 14 | Added the PNG evidence set |
| `81cee4f` | 1 | Linked and described the screenshots, 92 insertions |

## 5. Data Modeling, Transformations & Quality

### PostgreSQL and the extraction contract

All six tables have a generated `BIGINT` identity primary key. Foreign keys enforce the order/customer, item/order, item/product, payment/order and shipment/order relationships. The DDL declares uniqueness for customer email, product SKU and shipment tracking number. The source defines no explicit composite watermark indexes, time partitions, or update-timestamp triggers. PK and unique constraints supply indexes, while the change generator explicitly advances `updated_at` on customer updates. [001_create_schema.sql](source/postgres/init/001_create_schema.sql) · [generate_incremental_data.py](source/data_generator/generate_incremental_data.py) · [table_config.py](source/ingestion/table_config.py)

| Entity and row grain | Primary key | Cursor / latest-version field | Required by Silver after casting |
|---|---|---|---|
| customers · one customer | customer_id | updated_at | customer_id, first_name, last_name, email |
| products · one product | product_id | updated_at | product_id, product_name, unit_price |
| orders · one order header | order_id | updated_at | order_id, customer_id, order_timestamp |
| order_items · one line | order_item_id | created_at | order_item_id, order_id, product_id, quantity, unit_price |
| payments · one attempt | payment_id | created_at | payment_id, order_id, amount |
| shipments · one shipment | shipment_id | updated_at | shipment_id, order_id |

The cursor and required-field lists come from different contracts: the extractor selects changes. Glue decides which fields must survive type conversion. Both must agree on entity IDs and timestamps. [table_config.py](source/ingestion/table_config.py) · [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [bronze_to_silver.py](source/glue/bronze_to_silver.py)

<details>
<summary>Exact source columns and SQL types</summary>

The following column definitions are transcribed from the source DDL. The linked file also specifies foreign keys and named CHECK constraints. `TIMESTAMP` columns use the PostgreSQL declaration without a time zone. [001_create_schema.sql](source/postgres/init/001_create_schema.sql)

```sql
-- customers
customer_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY
first_name VARCHAR(100) NOT NULL
last_name VARCHAR(100) NOT NULL
email VARCHAR(255) NOT NULL UNIQUE
phone VARCHAR(30)
city VARCHAR(100)
state VARCHAR(100)
country VARCHAR(100) NOT NULL DEFAULT 'USA'
signup_date DATE NOT NULL DEFAULT CURRENT_DATE
created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP

-- products
product_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY
sku VARCHAR(50) NOT NULL UNIQUE
product_name VARCHAR(255) NOT NULL
category VARCHAR(100) NOT NULL
brand VARCHAR(100)
unit_price NUMERIC(12,2) NOT NULL
cost_price NUMERIC(12,2) NOT NULL
is_active BOOLEAN NOT NULL DEFAULT TRUE
created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP

-- orders
order_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY
customer_id BIGINT NOT NULL
order_status VARCHAR(30) NOT NULL
order_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
shipping_city VARCHAR(100)
shipping_state VARCHAR(100)
shipping_country VARCHAR(100) NOT NULL DEFAULT 'USA'
created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP

-- order_items
order_item_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY
order_id BIGINT NOT NULL
product_id BIGINT NOT NULL
quantity INTEGER NOT NULL
unit_price NUMERIC(12,2) NOT NULL
discount_amount NUMERIC(12,2) NOT NULL DEFAULT 0
created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP

-- payments
payment_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY
order_id BIGINT NOT NULL
payment_method VARCHAR(30) NOT NULL
payment_status VARCHAR(30) NOT NULL
amount NUMERIC(12,2) NOT NULL
payment_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP

-- shipments
shipment_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY
order_id BIGINT NOT NULL
carrier VARCHAR(50)
tracking_number VARCHAR(100) UNIQUE
shipping_status VARCHAR(30) NOT NULL
shipped_at TIMESTAMP
delivered_at TIMESTAMP
created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
```

</details>

**Storage layout.** Bronze filenames contain a batch ID inside each UTC ingestion-date directory. Spark reads the table root with CSV headers and schema inference disabled, derives the source filename, checks expected columns, trims strings, converts blanks to null, and explicitly casts configured IDs, prices, timestamps, dates, quantities and booleans. Silver and quarantine use Snappy Parquet under separate table prefixes. The deduplication window partitions processing by primary key. The Parquet writer declares no physical `partitionBy` or explicit target file size. The dbt model configs likewise specify no Snowflake clustering key. [full_load_to_s3.py](source/ingestion/full_load_to_s3.py) · [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [dbt_project.yml](transformation/retailpulse_dbt/dbt_project.yml)

**Quality and rejection.** Source checks constrain prices, quantities, discounts, allowed order/shipment statuses and payment methods/statuses. Glue additionally checks nonnegative product price and cost, item quantity greater than zero, nonnegative item price and discount when present, nonnegative payment amount, and delivery on/after shipment when both timestamps exist. Missing expected columns raise before the write. Invalid rows receive `_quarantined_at` and append to quarantine. Valid rows are ordered per key by descending business timestamp (nulls last) then descending `_source_file`. The winner gains `_silver_processed_at`. [001_create_schema.sql](source/postgres/init/001_create_schema.sql) · [bronze_to_silver.py](source/glue/bronze_to_silver.py)

**A reconciliation edge case.** For a product with a missing or unparseable cost, when the cast yields null and other fields pass, `cost_price >= 0` evaluates to unknown. Filtering on the predicate and its negation can then omit the row from both outputs. The job logs Bronze, valid, invalid and deduplicated counts but does not assert `Bronze = valid + invalid`. A fixture containing a blank cost and an assertion on the count balance would measure this failure mode. [bronze_to_silver.py](source/glue/bronze_to_silver.py)

### Snowflake and dbt lineage

`retailpulse_silver` maps six named sources to native `RETAILPULSE.SILVER` tables. Staging and intermediate models materialize as views and marts as tables in the configured dbt target schema. The DAG expects the serving schema to be `GOLD`. Staging standardizes quoted source fields, projects `ingestion_date`, renames the source-file and processing-time metadata, and casts identifiers to `NUMBER(38,0)`. [sources.yml](transformation/retailpulse_dbt/models/staging/sources.yml) · [dbt_project.yml](transformation/retailpulse_dbt/dbt_project.yml) · [profiles.yml](orchestration/airflow/config/dbt/profiles.yml) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [stg_customers.sql](transformation/retailpulse_dbt/models/staging/stg_customers.sql) · [stg_order_items.sql](transformation/retailpulse_dbt/models/staging/stg_order_items.sql)

| SQL model | Grain and transformation |
|---|---|
| [stg_customers.sql](transformation/retailpulse_dbt/models/staging/stg_customers.sql) | Customer ID. Trims names/location and lowercases trimmed email. |
| [stg_products.sql](transformation/retailpulse_dbt/models/staging/stg_products.sql) | Product ID. Standardizes SKU, brand and category, casts unit and cost prices to `NUMBER(18,2)`. |
| [stg_orders.sql](transformation/retailpulse_dbt/models/staging/stg_orders.sql) | Order ID. Exposes customer ID, status, order timestamp and shipping geography. |
| [stg_order_items.sql](transformation/retailpulse_dbt/models/staging/stg_order_items.sql) | Line ID. Casts quantity and prices. Replaces a null discount with zero. |
| [stg_payments.sql](transformation/retailpulse_dbt/models/staging/stg_payments.sql) | Payment attempt ID. Standardizes method, status, amount and payment time. |
| [stg_shipments.sql](transformation/retailpulse_dbt/models/staging/stg_shipments.sql) | Shipment ID. Standardizes tracking, carrier, shipping status and shipment/delivery timestamps. |
| [int_sales_enriched.sql](transformation/retailpulse_dbt/models/intermediate/int_sales_enriched.sql) | Line ID. Inner joins items to orders and products. Gross = quantity × line price. Net sales = gross − line discount. Cost = quantity × product cost. Gross profit = net sales − cost. |
| [dim_customer.sql](transformation/retailpulse_dbt/models/marts/dim_customer.sql) · [dim_product.sql](transformation/retailpulse_dbt/models/marts/dim_product.sql) | One row per current business ID. MD5 of the ID cast to text supplies each dimension key. Attributes reflect the current Silver version. |
| [dim_date.sql](transformation/retailpulse_dbt/models/marts/dim_date.sql) | Calendar days generated from minimum enriched order date, bounded by maximum order date. Uses a 5,000-row generator, numeric YYYYMMDD keys, calendar attributes and ISO weekend flag. |
| [fact_sales.sql](transformation/retailpulse_dbt/models/marts/fact_sales.sql) | One order item, keyed by hash of line ID. Keeps the order ID/status, customer/product/date keys, shipping geography, quantities and financial measures. |
| [fact_payments.sql](transformation/retailpulse_dbt/models/marts/fact_payments.sql) | One payment attempt, keyed by hash of payment ID. Joins to orders for customer, derives payment date key and retains status. Summing all attempts includes failed or retried payments. |
| [fact_shipments.sql](transformation/retailpulse_dbt/models/marts/fact_shipments.sql) | One shipment, keyed by hash of shipment ID. Joins to orders for customer, derives nullable shipped/delivered date keys and computes calendar-day difference when both dates exist. |

**Test inventory.** Staging declares **22** checks: twelve not-null/unique PK checks plus a not-null and relationship check for each of five foreign-key columns. Marts declare **21**: ten dimension key checks, six fact-key checks, and five fact-to-dimension relationships. These 43 checks cover key integrity. The two schema files contain no payment-date or shipment-date relationship checks, financial balance reconciliation, or assertions on report measures. [staging/schema.yml](transformation/retailpulse_dbt/models/staging/schema.yml) · [marts/schema.yml](transformation/retailpulse_dbt/models/marts/schema.yml) · [fact_payments.sql](transformation/retailpulse_dbt/models/marts/fact_payments.sql) · [fact_shipments.sql](transformation/retailpulse_dbt/models/marts/fact_shipments.sql)

## 6. Verified Results & Impact

| Evidence | Result | How to interpret it |
|---|---|---|
| Generator configuration [generate_seed_data.py](source/data_generator/generate_seed_data.py) · [generate_incremental_data.py](source/data_generator/generate_incremental_data.py) | Baseline targets 10,000 customers, 1,000 products and 100,000 orders. A change run adds 20 customers and 250 orders plus dependent rows, and updates up to 10 sampled customers. | Input settings. Random basket sizes, retries, eligible shipments and the number of change runs affect final counts. |
| Athena result and catalog [aws_athena_validation.png](docs/images/aws_athena_validation.png) · [aws_glue_catalog_tables.png](docs/images/aws_glue_catalog_tables.png) | `COUNT(*)` on `retailpulse_silver.customers` returns **10,040**. The UI shows **469 ms** run time and **99 ms** queue time. Six Parquet tables appear in the catalog. | One customer-count query. Although the editor contains other count queries, their results are outside the capture. |
| Airflow execution [airflow_pipeline_success.png](docs/images/airflow_pipeline_success.png) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) | The September 9, 2026 manual run shows **Success**, **10 successful tasks** and a displayed duration of **00:02:35**. | One captured DAG run. Input delta, task attempts and report refresh time are unavailable from this view. |
| Glue execution [aws_glue_job_success.png](docs/images/aws_glue_job_success.png) · [aws_glue_job_configuration.png](docs/images/aws_glue_job_configuration.png) | The six visible September 9 runs show **1m 07s–1m 28s** duration, **zero retries** each, **2 DPUs**, **G.1X** and **Glue 5.1**. | The six rows overlap in wall time. Their UI timestamps do not establish that they belong to the timed Airflow run above. |
| dbt build [dbt_project.yml](transformation/retailpulse_dbt/dbt_project.yml) · [staging/schema.yml](transformation/retailpulse_dbt/models/staging/schema.yml) · [marts/schema.yml](transformation/retailpulse_dbt/models/marts/schema.yml) · [airflow_pipeline_success.png](docs/images/airflow_pipeline_success.png) · [README.md](README.md) | **13 SQL models**: six staging views, one intermediate view and six marts. **43 declared tests**. The README reports successful validation and the captured DAG marks `dbt_build` successful. | Test definitions and build outcome are evidenced independently. No per-test result artifact supports an exact historical pass rate, timing or skipped-test count. |
| Event operations [aws_sqs_queues.png](docs/images/aws_sqs_queues.png) · [aws_lambda_consumer.png](docs/images/aws_lambda_consumer.png) · [aws_cloudwatch_alarms.png](docs/images/aws_cloudwatch_alarms.png) · [aws_sns_alert.png](docs/images/aws_sns_alert.png) · [README.md](README.md) | The SQS capture shows two standard queues, zero available on the primary and **two available on the DLQ**. Three CloudWatch alarms appear: DLQ in alarm, backlog OK, Lambda errors with insufficient data. SNS shows a confirmed email subscription. | These are service snapshots. The README reports a malformed-message drill and email delivery. The captures do not correlate the messages to a particular producer invocation or receipt timestamp. |
| Executive and product reporting [powerbi_executive_overview.png](docs/images/powerbi_executive_overview.png) · [powerbi_product_analysis.png](docs/images/powerbi_product_analysis.png) · [retailpulse_BI.pbix](retailpulse_BI.pbix) | The executive report displays **$426M sales, $146M gross profit, 34.3% margin and 101K orders**. The product view shows **603K items sold** and **1,000 products**. Electronics leads category sales at **$102M**, ahead of Fitness at **$99M**. | Rounded measures for a synthetic workload. The executive image marks several slicer selections as pending. These figures describe the report state, not financial impact for an employer. |
| Customer reporting [powerbi_customer_analysis.png](docs/images/powerbi_customer_analysis.png) · [retailpulse_BI.pbix](retailpulse_BI.pbix) | The customer page displays **10K customers, $43K sales per customer and 10 orders per customer**, with geography and signup trends. The PBIX page definitions confirm **Executive Overview, Product Analysis, Customer Analysis**. | Display rounding explains why a card cannot serve as an exact warehouse row count. Keep page/filter context when reusing a figure. |

### Gaps / Metrics to Measure

| Missing evidence | How to capture it |
|---|---|
| Representative end-to-end latency, freshness and throughput | Save Airflow run/task start and end times, source maximum event time, extract row counts and Bronze bytes under a common run ID. Compare seed-size and small-delta runs. Report medians and tail percentiles with sample size. [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [airflow_pipeline_success.png](docs/images/airflow_pipeline_success.png) |
| Full source-to-report reconciliation | Capture exact per-entity source, exported, Bronze, valid, invalid, deduped, Silver and Gold counts at one cutoff. Record duplicate versions and count discrepancies separately. Save expected and actual net sales under an explicit order-status policy. [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [int_sales_enriched.sql](transformation/retailpulse_dbt/models/intermediate/int_sales_enriched.sql) · [fact_sales.sql](transformation/retailpulse_dbt/models/marts/fact_sales.sql) |
| Storage reduction, scan efficiency and cost | Inventory object counts and bytes for equivalent CSV and Parquet snapshots. Attribute Glue DPU-seconds, Athena scanned bytes and Snowflake credits/query history to the same run and warehouse window. No billed-cost or savings figure is committed. [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [aws_glue_job_success.png](docs/images/aws_glue_job_success.png) · [aws_athena_validation.png](docs/images/aws_athena_validation.png) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) |
| Per-test results, code coverage and replay guarantees | Archive sanitized dbt run results with commit/run ID. Add measured scenarios for timestamp ties, late rows, empty tables, malformed numeric fields and interruption between upload and cursor write. Measure Python branch coverage independently. [staging/schema.yml](transformation/retailpulse_dbt/models/staging/schema.yml) · [marts/schema.yml](transformation/retailpulse_dbt/models/marts/schema.yml) · [initialize_watermarks.py](source/ingestion/initialize_watermarks.py) · [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [.gitignore](.gitignore) |
| Event latency, duplicate rate, retries and alert delay | Correlate event ID across producer timestamp, SQS receives, Lambda invocation, S3 object creation, DLQ arrival and SNS delivery. Preserve a sanitized handler revision, redrive policy and test trace. [order_event_producer.py](source/streaming/producer/order_event_producer.py) · [aws_lambda_consumer.png](docs/images/aws_lambda_consumer.png) · [aws_sqs_queues.png](docs/images/aws_sqs_queues.png) · [aws_cloudwatch_alarms.png](docs/images/aws_cloudwatch_alarms.png) · [aws_sns_alert.png](docs/images/aws_sns_alert.png) |
| BI refresh duration, business outcomes and ML metrics | Record Power BI refresh history and query timings, export applied filters and reconcile measures to SQL. For adoption or labor savings, collect usage and a before/after baseline. No trained model or inference workload appears in this repository. Predictive metrics would require a separate modeling study. [retailpulse_BI.pbix](retailpulse_BI.pbix) · [README.md](README.md) · [int_sales_enriched.sql](transformation/retailpulse_dbt/models/intermediate/int_sales_enriched.sql) |

## 7. Engineering Decisions, Tradeoffs & Challenges Solved

| Decision | Benefit | Boundary or failure mode |
|---|---|---|
| Timestamp + primary-key cursor per table [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [table_config.py](source/ingestion/table_config.py) · [initialize_watermarks.py](source/ingestion/initialize_watermarks.py) | Deterministic order when many IDs share a timestamp. Completed uploads can advance independently. | A late insert/update behind the cursor, an update that preserves the cursor pair, or a source deletion is invisible. An empty baseline stores a null timestamp that the extractor passes to `datetime.fromisoformat`. Full export and cursor initialization use separate reads. Writes during handoff can be skipped. |
| Advance state after upload [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) | An upload failure leaves that table eligible for retry. A single active DAG run limits normal orchestration overlap. | Upload and cursor write are separate operations. An interruption between them may replay records under a new batch filename. Manual overlapping writers can overwrite the same JSON cursor. No exactly-once guarantee follows from the ordering. |
| Rebuild each Silver entity from Bronze [bronze_to_silver.py](source/glue/bronze_to_silver.py) | A full key window collapses ordinary replay copies and retains the latest valid version. Source-file and processing-time columns support inspection. | Scan and overwrite work grow with history. Equal timestamp and file can leave competing rows unordered. Random batch filenames do not express business order. Quarantine appends can repeat old rejects on every rebuild. Processing timestamps change on replay. |
| Fan out six Glue tasks, fan in before the warehouse load [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [aws_glue_job_success.png](docs/images/aws_glue_job_success.png) | Independent entities can run concurrently. Operators wait for success, use durable retry handling, and stop runs on task kill. | Each branch processes its entire Bronze prefix even when extraction found no changes. The slowest branch gates refresh. No cross-table source snapshot or atomic multi-table publication is established. |
| Truncate and reload canonical Silver [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) | `COPY INTO` with `FORCE=TRUE` can restore each table from the current Parquet dataset. Nonempty checks detect empty loads. | A failed copy can leave a truncated table. A failure later in the loop can leave mixed refresh states. A positive count cannot detect missing subsets. A staged load plus validation and swap is a possible future design. |
| Model sales, payment attempts and shipments separately [generate_seed_data.py](source/data_generator/generate_seed_data.py) · [int_sales_enriched.sql](transformation/retailpulse_dbt/models/intermediate/int_sales_enriched.sql) · [fact_sales.sql](transformation/retailpulse_dbt/models/marts/fact_sales.sql) · [fact_payments.sql](transformation/retailpulse_dbt/models/marts/fact_payments.sql) · [fact_shipments.sql](transformation/retailpulse_dbt/models/marts/fact_shipments.sql) | Keeps repeated payments and fulfillment activity from multiplying order-line sales. Facts share customer and order identifiers for analysis. | Aggregate each fact to a common grain before comparing them. Net sales is an order-line calculation. The enrichment query includes all statuses. Recognized or collected revenue needs explicit status and timing rules. |
| Use current-state dimensions and a bounded date spine [dim_customer.sql](transformation/retailpulse_dbt/models/marts/dim_customer.sql) · [dim_product.sql](transformation/retailpulse_dbt/models/marts/dim_product.sql) · [dim_date.sql](transformation/retailpulse_dbt/models/marts/dim_date.sql) · [int_sales_enriched.sql](transformation/retailpulse_dbt/models/intermediate/int_sales_enriched.sql) · [marts/schema.yml](transformation/retailpulse_dbt/models/marts/schema.yml) | Compact marts and deterministic keys make BI joins straightforward. | Product cost comes from the current product row, so historical gross profit can change after a cost update. The date spine uses order-date bounds. Later payment/delivery dates may have no corresponding dimension row. |
| Separate the event demonstration from batch reporting [order_event_producer.py](source/streaming/producer/order_event_producer.py) · [aws_lambda_consumer.png](docs/images/aws_lambda_consumer.png) · [aws_sqs_queues.png](docs/images/aws_sqs_queues.png) · [README.md](README.md) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) | A queue can isolate producers from consumer failures while the batch path continues independently. | The repository supports discussion of the flow and observed alert state. Duplicate suppression, partial-batch responses and S3 key construction remain README-reported until the handler and settings can be reviewed. |

## 8. Master Profile Assets (Ready to Reuse)

### ATS-optimized résumé bullets

- Built a PostgreSQL-to-Snowflake retail pipeline across six source entities using Python, Amazon S3, AWS Glue and dbt. The Power BI executive report displayed 101K synthetic orders. [001_create_schema.sql](source/postgres/init/001_create_schema.sql) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [powerbi_executive_overview.png](docs/images/powerbi_executive_overview.png)
- Implemented incremental extraction with timestamp and primary-key watermarks, 5,000-row fetches and per-table checkpoint updates after successful S3 uploads. [table_config.py](source/ingestion/table_config.py) · [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py)
- Developed a parameterized PySpark job for six retail entities that validates schemas, quarantines rejected records and selects the latest valid row per key for Snappy Parquet Silver tables. [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py)
- Orchestrated a ten-task Apache Airflow DAG with six parallel Glue tasks, Snowflake reloads, dbt builds and Gold checks. A captured manual run completed successfully in 2 minutes 35 seconds. [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [airflow_pipeline_success.png](docs/images/airflow_pipeline_success.png)
- Modeled six staging views, one enrichment view and six dimensional marts in Snowflake, with 43 dbt checks for key completeness, uniqueness and referential integrity. [dbt_project.yml](transformation/retailpulse_dbt/dbt_project.yml) · [staging/schema.yml](transformation/retailpulse_dbt/models/staging/schema.yml) · [marts/schema.yml](transformation/retailpulse_dbt/models/marts/schema.yml) · [int_sales_enriched.sql](transformation/retailpulse_dbt/models/intermediate/int_sales_enriched.sql)
- Delivered a three-page Power BI report for executive, product and customer analysis, connecting line-level sales and margin metrics to product and customer dimensions. [retailpulse_BI.pbix](retailpulse_BI.pbix) · [int_sales_enriched.sql](transformation/retailpulse_dbt/models/intermediate/int_sales_enriched.sql) · [fact_sales.sql](transformation/retailpulse_dbt/models/marts/fact_sales.sql) · [powerbi_executive_overview.png](docs/images/powerbi_executive_overview.png) · [powerbi_product_analysis.png](docs/images/powerbi_product_analysis.png) · [powerbi_customer_analysis.png](docs/images/powerbi_customer_analysis.png)

### Short portfolio description

RetailPulse turns synthetic retail transactions into a warehouse for analyzing sales, profitability, and customer behavior. A Python extractor tracks changes in six PostgreSQL tables and writes dated CSV batches to Amazon S3. AWS Glue standardizes the records, quarantines invalid rows, and publishes deduplicated Parquet datasets. Airflow coordinates six parallel Glue tasks, refreshes Snowflake, and runs dbt models and data tests before checking the reporting tables. Separate facts preserve the distinct grains of order lines, payment attempts, and shipments. A three-page Power BI report exposes executive, product, and customer views. An independent order-event demonstration uses Amazon SQS and Lambda, with a dead-letter queue and CloudWatch alarms for investigating delivery failures. [001_create_schema.sql](source/postgres/init/001_create_schema.sql) · [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [dbt_project.yml](transformation/retailpulse_dbt/dbt_project.yml) · [retailpulse_BI.pbix](retailpulse_BI.pbix) · [order_event_producer.py](source/streaming/producer/order_event_producer.py) · [aws_cloudwatch_alarms.png](docs/images/aws_cloudwatch_alarms.png) · [aws_sqs_queues.png](docs/images/aws_sqs_queues.png) · [aws_lambda_consumer.png](docs/images/aws_lambda_consumer.png)

### Deep-dive interview talking points

1. **What happens if an extract crashes just after S3 confirms an upload?** The old checkpoint can still be present. A retry can write the same source rows to a new Bronze file. The Silver window usually collapses repeated business keys. Quarantine appends and processing timestamps can change. Replay is a layer-specific property. [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [bronze_to_silver.py](source/glue/bronze_to_silver.py)
2. **Why can payment retries inflate sales even when every primary key is unique?** An order can have several lines and several payment attempts. Joining the two on order ID repeats each line once per attempt. RetailPulse keeps them in separate facts. For an order-level comparison, first sum lines by order and aggregate payments independently under a defined success/refund policy. [generate_seed_data.py](source/data_generator/generate_seed_data.py) · [int_sales_enriched.sql](transformation/retailpulse_dbt/models/intermediate/int_sales_enriched.sql) · [fact_sales.sql](transformation/retailpulse_dbt/models/marts/fact_sales.sql) · [fact_payments.sql](transformation/retailpulse_dbt/models/marts/fact_payments.sql)
3. **Which stage is actually incremental?** PostgreSQL extraction applies a per-table cursor. Glue reads every Bronze file under the selected prefix, Snowflake reloads the Silver tables, and dbt rematerializes Gold tables. The default design simplifies reconstruction. As history grows, measure bytes scanned and critical-path runtime before choosing an incremental merge strategy. [incremental_load_to_s3.py](source/ingestion/incremental_load_to_s3.py) · [bronze_to_silver.py](source/glue/bronze_to_silver.py) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [dbt_project.yml](transformation/retailpulse_dbt/dbt_project.yml)
4. **What does a green run prove about data quality?** One captured run reached its final nonempty Gold checks, and the SQL project defines 43 key and relationship tests. Neither proves every source row survived transformation or that revenue reconciles. A blank product cost is a concrete example where SQL null semantics warrant a row-balance assertion. [airflow_pipeline_success.png](docs/images/airflow_pipeline_success.png) · [retailpulse_pipeline.py](orchestration/airflow/dags/retailpulse_pipeline.py) · [staging/schema.yml](transformation/retailpulse_dbt/models/staging/schema.yml) · [marts/schema.yml](transformation/retailpulse_dbt/models/marts/schema.yml) · [bronze_to_silver.py](source/glue/bronze_to_silver.py)
5. **Which performance and business numbers would you defend in an interview?** I can cite 2m 35s for one manual DAG run, 10,040 customers from one Athena query, and $426M in rounded synthetic sales on the captured report. To claim sustained throughput, SLA performance, or cost savings, I would first collect comparable runs with data-volume and billing records. [airflow_pipeline_success.png](docs/images/airflow_pipeline_success.png) · [aws_athena_validation.png](docs/images/aws_athena_validation.png) · [powerbi_executive_overview.png](docs/images/powerbi_executive_overview.png)
