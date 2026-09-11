import random
from datetime import datetime, timedelta
from decimal import Decimal

from faker import Faker

from db import get_connection


fake = Faker("en_US")

NUM_NEW_CUSTOMERS = 20
NUM_NEW_ORDERS = 250

PAYMENT_METHODS = [
    "CREDIT_CARD",
    "DEBIT_CARD",
    "PAYPAL",
    "APPLE_PAY",
    "GOOGLE_PAY",
]


def create_new_customers(cur):

    customer_ids = []

    for _ in range(NUM_NEW_CUSTOMERS):

        unique_value = fake.uuid4()

        cur.execute(
            """
            INSERT INTO customers (
                first_name,
                last_name,
                email,
                phone,
                city,
                state,
                country,
                signup_date
            )
            VALUES (
                %s, %s, %s, %s,
                %s, %s, %s, CURRENT_DATE
            )
            RETURNING customer_id;
            """,
            (
                fake.first_name(),
                fake.last_name(),
                f"{unique_value}@retailpulse-demo.com",
                fake.phone_number()[:30],
                fake.city(),
                fake.state(),
                "USA",
            ),
        )

        customer_ids.append(
            cur.fetchone()[0]
        )

    print(
        f"Created {len(customer_ids)} new customers."
    )

    return customer_ids


def get_existing_customer_ids(cur):

    cur.execute("""
        SELECT customer_id
        FROM customers;
    """)

    return [
        row[0]
        for row in cur.fetchall()
    ]


def get_products(cur):

    cur.execute("""
        SELECT
            product_id,
            unit_price
        FROM products
        WHERE is_active = TRUE;
    """)

    return {
        row[0]: row[1]
        for row in cur.fetchall()
    }


def generate_new_orders(
    cur,
    customer_ids,
    product_lookup,
):

    product_ids = list(
        product_lookup.keys()
    )

    created_orders = 0

    for _ in range(NUM_NEW_ORDERS):

        customer_id = random.choice(
            customer_ids
        )

        order_timestamp = datetime.now()

        order_status = random.choices(
            [
                "PENDING",
                "CONFIRMED",
                "PROCESSING",
            ],
            weights=[
                20,
                60,
                20,
            ],
            k=1,
        )[0]

        cur.execute(
            """
            INSERT INTO orders (
                customer_id,
                order_status,
                order_timestamp,
                shipping_city,
                shipping_state,
                shipping_country
            )
            VALUES (
                %s, %s, %s,
                %s, %s, %s
            )
            RETURNING order_id;
            """,
            (
                customer_id,
                order_status,
                order_timestamp,
                fake.city(),
                fake.state(),
                "USA",
            ),
        )

        order_id = cur.fetchone()[0]

        item_count = random.randint(
            1,
            4,
        )

        selected_products = random.sample(
            product_ids,
            k=item_count,
        )

        order_total = Decimal("0.00")

        for product_id in selected_products:

            unit_price = (
                product_lookup[product_id]
            )

            quantity = random.randint(
                1,
                3,
            )

            cur.execute(
                """
                INSERT INTO order_items (
                    order_id,
                    product_id,
                    quantity,
                    unit_price,
                    discount_amount
                )
                VALUES (
                    %s, %s, %s, %s, 0
                );
                """,
                (
                    order_id,
                    product_id,
                    quantity,
                    unit_price,
                ),
            )

            order_total += (
                unit_price * quantity
            )

        cur.execute(
            """
            INSERT INTO payments (
                order_id,
                payment_method,
                payment_status,
                amount,
                payment_timestamp
            )
            VALUES (
                %s, %s, %s, %s, %s
            );
            """,
            (
                order_id,
                random.choice(
                    PAYMENT_METHODS
                ),
                random.choices(
                    [
                        "SUCCESS",
                        "FAILED",
                        "PENDING",
                    ],
                    weights=[
                        90,
                        5,
                        5,
                    ],
                    k=1,
                )[0],
                order_total,
                datetime.now()
                + timedelta(
                    minutes=random.randint(
                        1,
                        5,
                    )
                ),
            ),
        )

        created_orders += 1

    print(
        f"Created {created_orders} new orders."
    )


def update_existing_customers(cur):

    cur.execute("""
        SELECT customer_id
        FROM customers
        ORDER BY RANDOM()
        LIMIT 10;
    """)

    customers = cur.fetchall()

    for row in customers:

        cur.execute(
            """
            UPDATE customers
            SET
                city = %s,
                state = %s,
                updated_at = CURRENT_TIMESTAMP
            WHERE customer_id = %s;
            """,
            (
                fake.city(),
                fake.state(),
                row[0],
            ),
        )

    print(
        f"Updated {len(customers)} existing customers."
    )


def main():

    print(
        "Starting incremental source simulation..."
    )

    with get_connection() as conn:

        with conn.cursor() as cur:

            create_new_customers(cur)

            customer_ids = (
                get_existing_customer_ids(cur)
            )

            product_lookup = (
                get_products(cur)
            )

            generate_new_orders(
                cur,
                customer_ids,
                product_lookup,
            )

            update_existing_customers(cur)

    print(
        "Incremental source simulation complete."
    )


if __name__ == "__main__":
    main()