import csv
import json
import tempfile
import uuid

from datetime import (
    datetime,
    timezone,
)

from pathlib import Path

import boto3
import psycopg

from config import (
    POSTGRES_CONFIG,
    AWS_REGION,
    S3_BUCKET,
)

from table_config import (
    TABLE_CONFIG,
)


WATERMARK_KEY = (
    "control/postgres/watermarks.json"
)


def get_s3_client():

    return boto3.client(
        "s3",
        region_name=AWS_REGION,
    )


def load_watermarks(
    s3_client,
):

    response = s3_client.get_object(
        Bucket=S3_BUCKET,
        Key=WATERMARK_KEY,
    )

    content = (
        response["Body"]
        .read()
        .decode("utf-8")
    )

    return json.loads(content)


def save_watermarks(
    s3_client,
    watermarks,
):

    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=WATERMARK_KEY,
        Body=json.dumps(
            watermarks,
            indent=2,
        ).encode("utf-8"),
        ContentType="application/json",
    )


def build_s3_key(
    table_name,
    batch_id,
):

    now = datetime.now(
        timezone.utc
    )

    ingestion_date = (
        now.strftime("%Y-%m-%d")
    )

    return (
        f"bronze/postgres/"
        f"{table_name}/"
        f"ingestion_date={ingestion_date}/"
        f"{table_name}_incremental_"
        f"{batch_id}.csv"
    )


def extract_incremental_rows(
    conn,
    table_name,
    primary_key,
    watermark_column,
    timestamp_value,
    last_id,
    output_path,
):

    query = f"""
        SELECT *
        FROM {table_name}

        WHERE
            {watermark_column} > %s

        OR
        (
            {watermark_column} = %s
            AND {primary_key} > %s
        )

        ORDER BY
            {watermark_column},
            {primary_key};
    """

    row_count = 0
    final_timestamp = timestamp_value
    final_id = last_id

    with conn.cursor() as cur:

        cur.execute(
            query,
            (
                timestamp_value,
                timestamp_value,
                last_id,
            ),
        )

        column_names = [
            description.name
            for description
            in cur.description
        ]

        watermark_index = (
            column_names.index(
                watermark_column
            )
        )

        id_index = (
            column_names.index(
                primary_key
            )
        )

        with open(
            output_path,
            "w",
            newline="",
            encoding="utf-8",
        ) as file:

            writer = csv.writer(
                file
            )

            writer.writerow(
                column_names
            )

            while True:

                rows = cur.fetchmany(
                    5000
                )

                if not rows:
                    break

                writer.writerows(
                    rows
                )

                row_count += len(
                    rows
                )

                last_row = rows[-1]

                final_timestamp = (
                    last_row[
                        watermark_index
                    ]
                )

                final_id = (
                    last_row[
                        id_index
                    ]
                )

    return (
        row_count,
        final_timestamp,
        final_id,
    )


def main():

    batch_id = (
        uuid.uuid4()
        .hex[:12]
    )

    print(
        f"Starting incremental load. "
        f"Batch ID: {batch_id}"
    )

    s3_client = (
        get_s3_client()
    )

    watermarks = (
        load_watermarks(
            s3_client
        )
    )

    with psycopg.connect(
        **POSTGRES_CONFIG
    ) as conn:

        with tempfile.TemporaryDirectory() \
                as temp_dir:

            temp_path = Path(
                temp_dir
            )

            for (
                table_name,
                settings,
            ) in TABLE_CONFIG.items():

                primary_key = (
                    settings[
                        "primary_key"
                    ]
                )

                watermark_column = (
                    settings[
                        "watermark_column"
                    ]
                )

                previous_state = (
                    watermarks[
                        table_name
                    ]
                )

                previous_timestamp = (
                    datetime.fromisoformat(
                        previous_state[
                            "timestamp"
                        ]
                    )
                )

                previous_id = (
                    previous_state[
                        "last_id"
                    ]
                )

                print(
                    f"\nProcessing "
                    f"{table_name}..."
                )

                local_file = (
                    temp_path /
                    f"{table_name}.csv"
                )

                (
                    row_count,
                    new_timestamp,
                    new_id,
                ) = extract_incremental_rows(
                    conn,
                    table_name,
                    primary_key,
                    watermark_column,
                    previous_timestamp,
                    previous_id,
                    local_file,
                )

                if row_count == 0:

                    print(
                        "No new rows."
                    )

                    continue

                s3_key = (
                    build_s3_key(
                        table_name,
                        batch_id,
                    )
                )

                print(
                    f"Uploading "
                    f"{row_count:,} rows..."
                )

                s3_client.upload_file(
                    str(local_file),
                    S3_BUCKET,
                    s3_key,
                )

                print(
                    f"Uploaded to "
                    f"s3://{S3_BUCKET}/"
                    f"{s3_key}"
                )

                # IMPORTANT:
                # watermark moves only AFTER
                # the upload succeeds.

                watermarks[
                    table_name
                ] = {
                    "timestamp":
                        new_timestamp.isoformat(),
                    "last_id":
                        new_id,
                }

                save_watermarks(
                    s3_client,
                    watermarks,
                )

                print(
                    f"Watermark updated: "
                    f"{new_timestamp} / "
                    f"{new_id}"
                )

    print(
        "\nIncremental load complete."
    )


if __name__ == "__main__":
    main()