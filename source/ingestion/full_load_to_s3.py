import csv
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg

from config import (
    POSTGRES_CONFIG,
    AWS_REGION,
    S3_BUCKET,
)


TABLES = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "shipments",
]


def get_s3_client():

    return boto3.client(
        "s3",
        region_name=AWS_REGION,
    )


def export_table_to_csv(
    conn,
    table_name,
    output_path,
):

    with conn.cursor() as cur:

        cur.execute(
            f"SELECT * FROM {table_name};"
        )

        column_names = [
            description.name
            for description
            in cur.description
        ]

        with open(
            output_path,
            "w",
            newline="",
            encoding="utf-8",
        ) as file:

            writer = csv.writer(file)

            writer.writerow(
                column_names
            )

            while True:

                rows = cur.fetchmany(5000)

                if not rows:
                    break

                writer.writerows(rows)


def upload_to_s3(
    s3_client,
    local_path,
    s3_key,
):

    s3_client.upload_file(
        str(local_path),
        S3_BUCKET,
        s3_key,
    )


def build_s3_key(
    table_name,
    batch_id,
):

    ingestion_date = (
        datetime.now(timezone.utc)
        .strftime("%Y-%m-%d")
    )

    return (
        f"bronze/postgres/"
        f"{table_name}/"
        f"ingestion_date={ingestion_date}/"
        f"{table_name}_{batch_id}.csv"
    )


def main():

    batch_id = uuid.uuid4().hex[:12]

    print(
        f"Starting full load. "
        f"Batch ID: {batch_id}"
    )

    s3_client = get_s3_client()

    with psycopg.connect(
        **POSTGRES_CONFIG
    ) as conn:

        with tempfile.TemporaryDirectory() as temp_dir:

            temp_path = Path(
                temp_dir
            )

            for table_name in TABLES:

                print(
                    f"Extracting {table_name}..."
                )

                local_file = (
                    temp_path
                    / f"{table_name}.csv"
                )

                export_table_to_csv(
                    conn,
                    table_name,
                    local_file,
                )

                s3_key = build_s3_key(
                    table_name,
                    batch_id,
                )

                print(
                    f"Uploading to "
                    f"s3://{S3_BUCKET}/{s3_key}"
                )

                upload_to_s3(
                    s3_client,
                    local_file,
                    s3_key,
                )

                print(
                    f"{table_name} complete."
                )

    print(
        "RetailPulse full load complete."
    )


if __name__ == "__main__":
    main()