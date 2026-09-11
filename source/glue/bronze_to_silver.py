import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# 1. JOB PARAMETERS
# ============================================================

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "S3_BUCKET",
        "TABLE_NAME",
    ],
)

S3_BUCKET = args["S3_BUCKET"]
TABLE_NAME = args["TABLE_NAME"]


# ============================================================
# 2. GLUE / SPARK INITIALIZATION
# ============================================================

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session

job = Job(glue_context)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.session.timeZone", "UTC")


# ============================================================
# 3. TABLE CONFIGURATION
# ============================================================

TABLE_CONFIG = {

    "customers": {
        "primary_key": "customer_id",
        "dedupe_column": "updated_at",

        "casts": {
            "customer_id": "long",
            "signup_date": "date",
            "created_at": "timestamp",
            "updated_at": "timestamp",
        },

        "required": [
            "customer_id",
            "first_name",
            "last_name",
            "email",
        ],
    },


    "products": {
        "primary_key": "product_id",
        "dedupe_column": "updated_at",

        "casts": {
            "product_id": "long",
            "unit_price": "decimal(12,2)",
            "cost_price": "decimal(12,2)",
            "is_active": "boolean",
            "created_at": "timestamp",
            "updated_at": "timestamp",
        },

        "required": [
            "product_id",
            "product_name",
            "unit_price",
        ],
    },


    "orders": {
        "primary_key": "order_id",
        "dedupe_column": "updated_at",

        "casts": {
            "order_id": "long",
            "customer_id": "long",
            "order_timestamp": "timestamp",
            "created_at": "timestamp",
            "updated_at": "timestamp",
        },

        "required": [
            "order_id",
            "customer_id",
            "order_timestamp",
        ],
    },


    "order_items": {
        "primary_key": "order_item_id",
        "dedupe_column": "created_at",

        "casts": {
            "order_item_id": "long",
            "order_id": "long",
            "product_id": "long",
            "quantity": "int",
            "unit_price": "decimal(12,2)",
            "discount_amount": "decimal(12,2)",
            "created_at": "timestamp",
        },

        "required": [
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
        ],
    },


    "payments": {
        "primary_key": "payment_id",
        "dedupe_column": "created_at",

        "casts": {
            "payment_id": "long",
            "order_id": "long",
            "amount": "decimal(12,2)",
            "payment_timestamp": "timestamp",
            "created_at": "timestamp",
        },

        "required": [
            "payment_id",
            "order_id",
            "amount",
        ],
    },


    "shipments": {
        "primary_key": "shipment_id",
        "dedupe_column": "updated_at",

        "casts": {
            "shipment_id": "long",
            "order_id": "long",
            "shipped_at": "timestamp",
            "delivered_at": "timestamp",
            "created_at": "timestamp",
            "updated_at": "timestamp",
        },

        "required": [
            "shipment_id",
            "order_id",
        ],
    },
}


# ============================================================
# 4. VALIDATE TABLE PARAMETER
# ============================================================

if TABLE_NAME not in TABLE_CONFIG:
    raise ValueError(
        f"Unsupported TABLE_NAME: {TABLE_NAME}. "
        f"Valid tables: {list(TABLE_CONFIG.keys())}"
    )

config = TABLE_CONFIG[TABLE_NAME]

primary_key = config["primary_key"]
dedupe_column = config["dedupe_column"]


# ============================================================
# 5. S3 PATHS
# ============================================================

bronze_path = (
    f"s3://{S3_BUCKET}/bronze/postgres/{TABLE_NAME}/"
)

silver_path = (
    f"s3://{S3_BUCKET}/silver/postgres/{TABLE_NAME}/"
)

quarantine_path = (
    f"s3://{S3_BUCKET}/quarantine/postgres/{TABLE_NAME}/"
)


print(f"Processing table: {TABLE_NAME}")
print(f"Bronze path: {bronze_path}")
print(f"Silver path: {silver_path}")
print(f"Quarantine path: {quarantine_path}")


# ============================================================
# 6. READ BRONZE CSV
# ============================================================

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv(bronze_path)
)

df = df.withColumn(
    "_source_file",
    F.input_file_name()
)


print(f"Bronze rows read: {df.count()}")


# ============================================================
# 7. VALIDATE EXPECTED COLUMNS
# ============================================================

required_for_processing = set(
    config["required"]
    + list(config["casts"].keys())
    + [primary_key, dedupe_column]
)

missing_columns = [
    column
    for column in required_for_processing
    if column not in df.columns
]

if missing_columns:
    raise ValueError(
        f"{TABLE_NAME} is missing expected columns: "
        f"{missing_columns}. "
        f"Available columns: {df.columns}"
    )


# ============================================================
# 8. CLEAN BLANK STRINGS
# ============================================================

for column_name, data_type in df.dtypes:

    if data_type == "string":

        df = df.withColumn(
            column_name,
            F.when(
                F.trim(F.col(column_name)) == "",
                None
            ).otherwise(
                F.trim(F.col(column_name))
            )
        )


# ============================================================
# 9. APPLY TYPE CASTS
# ============================================================

for column_name, target_type in config["casts"].items():

    df = df.withColumn(
        column_name,
        F.col(column_name).cast(target_type)
    )


# ============================================================
# 10. DATA QUALITY RULES
# ============================================================

valid_condition = F.lit(True)

# Required columns cannot be NULL
for column_name in config["required"]:

    valid_condition = (
        valid_condition
        & F.col(column_name).isNotNull()
    )


# Products
if TABLE_NAME == "products":

    valid_condition = (
        valid_condition
        & (F.col("unit_price") >= 0)
        & (F.col("cost_price") >= 0)
    )


# Order items
elif TABLE_NAME == "order_items":

    valid_condition = (
        valid_condition
        & (F.col("quantity") > 0)
        & (F.col("unit_price") >= 0)
        & (
            F.col("discount_amount").isNull()
            | (F.col("discount_amount") >= 0)
        )
    )


# Payments
elif TABLE_NAME == "payments":

    valid_condition = (
        valid_condition
        & (F.col("amount") >= 0)
    )


# Shipments
elif TABLE_NAME == "shipments":

    valid_condition = (
        valid_condition
        & (
            F.col("delivered_at").isNull()
            | F.col("shipped_at").isNull()
            | (
                F.col("delivered_at")
                >= F.col("shipped_at")
            )
        )
    )


# ============================================================
# 11. VALID / INVALID SPLIT
# ============================================================

valid_df = df.filter(valid_condition)

invalid_df = df.filter(~valid_condition)


valid_count = valid_df.count()
invalid_count = invalid_df.count()

print(f"Valid rows: {valid_count}")
print(f"Invalid rows: {invalid_count}")


# ============================================================
# 12. QUARANTINE BAD DATA
# ============================================================

if invalid_count > 0:

    invalid_df = invalid_df.withColumn(
        "_quarantined_at",
        F.current_timestamp()
    )

    (
        invalid_df.write
        .mode("append")
        .option("compression", "snappy")
        .parquet(quarantine_path)
    )


# ============================================================
# 13. DEDUPLICATE
# ============================================================

window_spec = (
    Window
    .partitionBy(primary_key)
    .orderBy(
        F.col(dedupe_column).desc_nulls_last(),
        F.col("_source_file").desc()
    )
)


silver_df = (
    valid_df
    .withColumn(
        "_row_number",
        F.row_number().over(window_spec)
    )
    .filter(
        F.col("_row_number") == 1
    )
    .drop("_row_number")
)


# ============================================================
# 14. ADD SILVER METADATA
# ============================================================

silver_df = silver_df.withColumn(
    "_silver_processed_at",
    F.current_timestamp()
)


silver_count = silver_df.count()

print(f"Silver rows after deduplication: {silver_count}")


# ============================================================
# 15. WRITE SILVER PARQUET
# ============================================================

(
    silver_df.write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(silver_path)
)


print(
    f"Successfully processed {TABLE_NAME}: "
    f"{bronze_path} -> {silver_path}"
)


# ============================================================
# 16. COMMIT GLUE JOB
# ============================================================

job.commit()