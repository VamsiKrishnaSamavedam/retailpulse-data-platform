import json

import boto3
import psycopg

from config import (
    POSTGRES_CONFIG,
    AWS_REGION,
    S3_BUCKET,
)

from table_config import TABLE_CONFIG


WATERMARK_KEY = (
    "control/postgres/watermarks.json"
)


def get_s3_client():

    return boto3.client(
        "s3",
        region_name=AWS_REGION,
    )


def get_latest_position(
    cur,
    table_name,
    primary_key,
    watermark_column,
):

    query = f"""
        SELECT
            {watermark_column},
            {primary_key}
        FROM {table_name}
        ORDER BY
            {watermark_column} DESC,
            {primary_key} DESC
        LIMIT 1;
    """

    cur.execute(query)

    return cur.fetchone()


def main():

    print(
        "Initializing RetailPulse watermarks..."
    )

    watermarks = {}

    with psycopg.connect(
        **POSTGRES_CONFIG
    ) as conn:

        with conn.cursor() as cur:

            for (
                table_name,
                table_settings,
            ) in TABLE_CONFIG.items():

                primary_key = (
                    table_settings[
                        "primary_key"
                    ]
                )

                watermark_column = (
                    table_settings[
                        "watermark_column"
                    ]
                )

                result = get_latest_position(
                    cur,
                    table_name,
                    primary_key,
                    watermark_column,
                )

                if result is None:

                    watermarks[table_name] = {
                        "timestamp": None,
                        "last_id": 0,
                    }

                    continue

                timestamp_value = result[0]
                last_id = result[1]

                watermarks[table_name] = {
                    "timestamp":
                        timestamp_value.isoformat(),
                    "last_id":
                        last_id,
                }

                print(
                    f"{table_name}: "
                    f"{timestamp_value} / "
                    f"{last_id}"
                )

    s3_client = get_s3_client()

    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=WATERMARK_KEY,
        Body=json.dumps(
            watermarks,
            indent=2,
        ).encode("utf-8"),
        ContentType="application/json",
    )

    print(
        f"Watermarks saved to "
        f"s3://{S3_BUCKET}/"
        f"{WATERMARK_KEY}"
    )


if __name__ == "__main__":
    main()