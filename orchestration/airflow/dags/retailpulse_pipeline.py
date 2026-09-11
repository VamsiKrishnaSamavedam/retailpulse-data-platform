from __future__ import annotations

import os
from datetime import timedelta

import pendulum
import snowflake.connector

from cryptography.hazmat.primitives import serialization

from airflow.sdk import DAG, task

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator


# ============================================================
# RETAILPULSE PIPELINE CONFIGURATION
# ============================================================

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
S3_BUCKET = os.getenv(
    "S3_BUCKET",
    "retailpulse-data-bronze-bucket",
)

GLUE_JOB_NAME = "retailpulse_bronze_to_silver"

TABLES = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "shipments",
]


# ============================================================
# SNOWFLAKE CONFIGURATION
# ============================================================

SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_ROLE = os.getenv("SNOWFLAKE_ROLE")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")
SNOWFLAKE_DATABASE = os.getenv(
    "SNOWFLAKE_DATABASE",
    "RETAILPULSE",
)

SNOWFLAKE_PRIVATE_KEY_PATH = os.getenv(
    "SNOWFLAKE_PRIVATE_KEY_PATH",
    "/opt/airflow/snowflake_keys/retailpulse_dbt_key.p8",
)


# ============================================================
# HELPER: SNOWFLAKE CONNECTION
# ============================================================

def get_snowflake_connection():

    with open(
        SNOWFLAKE_PRIVATE_KEY_PATH,
        "rb",
    ) as key_file:

        private_key = serialization.load_pem_private_key(
            key_file.read(),
            password=None,
        )

    private_key_der = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )

    connection = snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        private_key=private_key_der,
        role=SNOWFLAKE_ROLE,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        schema="SILVER",
    )

    return connection


# ============================================================
# DAG DEFINITION
# ============================================================

with DAG(
    dag_id="retailpulse_end_to_end_pipeline",

    description=(
        "RetailPulse end-to-end data engineering pipeline: "
        "PostgreSQL -> S3 Bronze -> Glue Silver -> "
        "Snowflake -> dbt Gold"
    ),

    start_date=pendulum.datetime(
        2026,
        9,
        9,
        tz="UTC",
    ),

    # Manual execution while developing.
    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args={
        "owner": "retailpulse",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },

    tags=[
        "retailpulse",
        "aws",
        "snowflake",
        "dbt",
        "data-engineering",
    ],
) as dag:


    # ========================================================
    # TASK 1
    # POSTGRESQL -> S3 BRONZE INCREMENTAL INGESTION
    # ========================================================

    incremental_ingestion = BashOperator(
        task_id="incremental_ingestion",

        bash_command="""
        set -e

        echo "============================================"
        echo "Starting PostgreSQL incremental ingestion"
        echo "============================================"

        cd /opt/airflow/retailpulse

        python source/ingestion/incremental_load_to_s3.py

        echo "============================================"
        echo "Incremental ingestion completed"
        echo "============================================"
        """,
    )


    # ========================================================
    # TASKS 2-7
    # ONE PARAMETERIZED GLUE JOB -> SIX PARALLEL RUNS
    # ========================================================

    glue_tasks = []

    for table in TABLES:

        glue_task = GlueJobOperator(

            task_id=f"glue_{table}",

            job_name=GLUE_JOB_NAME,

            script_args={
                "--S3_BUCKET": S3_BUCKET,
                "--TABLE_NAME": table,
            },

            # Use boto3 credentials mounted into the worker.
            aws_conn_id=None,

            region_name=AWS_REGION,

            # Existing Glue job allows six concurrent runs.
            concurrent_run_limit=6,

            wait_for_completion=True,

            verbose=True,

            stop_job_run_on_kill=True,

            # Airflow 3.3 + Amazon provider supports
            # reconnecting to an existing Glue run on retry.
            durable=True,

            sleep_before_return=10,
        )

        glue_tasks.append(glue_task)


    # ========================================================
    # TASK 8
    # REFRESH SNOWFLAKE SILVER TABLES
    # ========================================================

    @task(
        task_id="refresh_snowflake_silver",
        retries=1,
    )
    def refresh_snowflake_silver():

        tables = [
            "customers",
            "products",
            "orders",
            "order_items",
            "payments",
            "shipments",
        ]

        connection = get_snowflake_connection()

        cursor = connection.cursor()

        try:

            cursor.execute(
                "USE WAREHOUSE RETAILPULSE_WH"
            )

            cursor.execute(
                "USE DATABASE RETAILPULSE"
            )

            cursor.execute(
                "USE SCHEMA SILVER"
            )

            for table in tables:

                table_upper = table.upper()

                print(
                    f"Refreshing Snowflake SILVER.{table_upper}"
                )

                # ------------------------------------------------
                # Remove previous canonical Silver state
                # ------------------------------------------------

                cursor.execute(
                    f"TRUNCATE TABLE {table_upper}"
                )

                # ------------------------------------------------
                # Reload canonical Parquet output from S3
                # ------------------------------------------------

                copy_sql = f"""
                    COPY INTO {table_upper}

                    FROM
                    @RETAILPULSE_SILVER_STAGE/{table}/

                    FILE_FORMAT = (
                        FORMAT_NAME =
                        'RETAILPULSE_PARQUET_FORMAT'
                    )

                    MATCH_BY_COLUMN_NAME =
                        CASE_INSENSITIVE

                    FORCE = TRUE
                """

                cursor.execute(copy_sql)

                print(
                    f"Loaded {table_upper}"
                )

                # ------------------------------------------------
                # Basic row-count validation
                # ------------------------------------------------

                cursor.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM {table_upper}
                    """
                )

                row_count = cursor.fetchone()[0]

                print(
                    f"{table_upper}: "
                    f"{row_count} rows"
                )

                if row_count == 0:

                    raise ValueError(
                        f"{table_upper} loaded 0 rows"
                    )

        finally:

            cursor.close()
            connection.close()

        print(
            "Snowflake SILVER refresh completed."
        )


    snowflake_refresh = refresh_snowflake_silver()


    # ========================================================
    # TASK 9
    # DBT BUILD
    # ========================================================

    dbt_build = BashOperator(

        task_id="dbt_build",

        bash_command="""
        set -e

        echo "============================================"
        echo "Starting dbt build"
        echo "============================================"

        cd /opt/airflow/retailpulse/transformation/retailpulse_dbt

        dbt build \
          --profiles-dir /opt/airflow/config/dbt

        echo "============================================"
        echo "dbt build completed successfully"
        echo "============================================"
        """,
    )


    # ========================================================
    # TASK 10
    # FINAL VALIDATION
    # ========================================================

    @task(
        task_id="validate_gold_layer",
    )
    def validate_gold_layer():

        connection = get_snowflake_connection()

        cursor = connection.cursor()

        gold_tables = [
            "DIM_CUSTOMER",
            "DIM_PRODUCT",
            "DIM_DATE",
            "FACT_SALES",
            "FACT_PAYMENTS",
            "FACT_SHIPMENTS",
        ]

        try:

            cursor.execute(
                "USE DATABASE RETAILPULSE"
            )

            cursor.execute(
                "USE SCHEMA GOLD"
            )

            print(
                "============================================"
            )

            print(
                "RetailPulse Gold Validation"
            )

            print(
                "============================================"
            )

            for table in gold_tables:

                cursor.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM {table}
                    """
                )

                count = cursor.fetchone()[0]

                print(
                    f"{table}: {count} rows"
                )

                if count == 0:

                    raise ValueError(
                        f"{table} contains 0 rows"
                    )

            print(
                "============================================"
            )

            print(
                "RetailPulse pipeline completed successfully."
            )

            print(
                "============================================"
            )

        finally:

            cursor.close()
            connection.close()


    validate_gold = validate_gold_layer()


    # ========================================================
    # DEPENDENCIES
    # ========================================================

    incremental_ingestion >> glue_tasks

    glue_tasks >> snowflake_refresh

    snowflake_refresh >> dbt_build

    dbt_build >> validate_gold