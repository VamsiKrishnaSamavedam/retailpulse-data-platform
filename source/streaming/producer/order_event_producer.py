import json
import random
import uuid
from datetime import datetime, timezone

import boto3


AWS_REGION = "us-east-1"
QUEUE_NAME = "retailpulse-order-events"
EVENT_COUNT = 10


sqs = boto3.client(
    "sqs",
    region_name=AWS_REGION,
)


def get_queue_url():
    response = sqs.get_queue_url(
        QueueName=QUEUE_NAME
    )

    return response["QueueUrl"]


def generate_order_event():

    quantity = random.randint(1, 5)

    unit_price = round(
        random.uniform(5.00, 500.00),
        2,
    )

    event = {
        "event_id": str(uuid.uuid4()),

        "event_type": "order_created",

        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),

        "order_id": random.randint(
            200000,
            999999,
        ),

        "customer_id": random.randint(
            1,
            10020,
        ),

        "product_id": random.randint(
            1,
            1000,
        ),

        "quantity": quantity,

        "unit_price": unit_price,

        "order_amount": round(
            quantity * unit_price,
            2,
        ),

        "order_status": "created",
    }

    return event


def send_event(queue_url, event):

    response = sqs.send_message(
        QueueUrl=queue_url,
        MessageBody=json.dumps(event),
    )

    print(
        f"Sent | "
        f"event_id={event['event_id']} | "
        f"order_id={event['order_id']} | "
        f"message_id={response['MessageId']}"
    )


def main():

    print(
        "Starting RetailPulse SQS producer"
    )

    queue_url = get_queue_url()

    print(
        f"Queue URL: {queue_url}"
    )

    for _ in range(EVENT_COUNT):

        event = generate_order_event()

        send_event(
            queue_url,
            event,
        )

    print(
        f"\nCompleted. "
        f"{EVENT_COUNT} events sent to SQS."
    )


if __name__ == "__main__":
    main()