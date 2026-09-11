import random
from datetime import datetime, timedelta
from decimal import Decimal

from faker import Faker

from db import get_connection


NUM_CUSTOMERS = 10000
NUM_PRODUCTS = 1000
NUM_ORDERS = 100000

fake = Faker("en_US")

Faker.seed(42)
random.seed(42)


PRODUCT_CATALOG = {
    "Electronics": [
        "Wireless Headphones",
        "Bluetooth Speaker",
        "Smart Watch",
        "Mechanical Keyboard",
        "Wireless Mouse",
        "USB-C Hub",
        "Portable SSD",
        "Webcam",
    ],
    "Home": [
        "Coffee Maker",
        "Air Fryer",
        "Desk Lamp",
        "Vacuum Cleaner",
        "Electric Kettle",
        "Storage Organizer",
    ],
    "Fitness": [
        "Yoga Mat",
        "Resistance Bands",
        "Dumbbell Set",
        "Fitness Tracker",
        "Water Bottle",
        "Foam Roller",
    ],
    "Office": [
        "Office Chair",
        "Standing Desk",
        "Notebook Set",
        "Monitor Stand",
        "Desk Organizer",
    ],
    "Clothing": [
        "Running Shoes",
        "T-Shirt",
        "Hoodie",
        "Jacket",
        "Sports Shorts",
    ],
}


BRANDS = [
    "NovaTech",
    "PulseGear",
    "UrbanWorks",
    "ApexLiving",
    "Vertex",
    "Nexora",
    "BluePeak",
    "CoreLine",
]


PAYMENT_METHODS = [
    "CREDIT_CARD",
    "DEBIT_CARD",
    "PAYPAL",
    "APPLE_PAY",
    "GOOGLE_PAY",
]


CARRIERS = [
    "UPS",
    "FedEx",
    "USPS",
    "DHL",
]


def reset_tables(cur):

    cur.execute("""
        TRUNCATE TABLE
            shipments,
            payments,
            order_items,
            orders,
            products,
            customers
        RESTART IDENTITY CASCADE;
    """)

    print("Existing seed data cleared.")


def generate_customers(cur):

    customers = []

    for i in range(NUM_CUSTOMERS):

        first_name = fake.first_name()
        last_name = fake.last_name()

        email = f"user{i + 1}@retailpulse-demo.com"

        signup_date = fake.date_between(
            start_date="-2y",
            end_date="today",
        )

        customers.append(
            (
                first_name,
                last_name,
                email,
                fake.phone_number()[:30],
                fake.city(),
                fake.state(),
                "USA",
                signup_date,
            )
        )

    cur.executemany(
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
            %s, %s, %s, %s
        );
        """,
        customers,
    )

    print(f"Inserted {len(customers):,} customers.")


def generate_products(cur):

    products = []

    catalog_items = []

    for category, names in PRODUCT_CATALOG.items():

        for name in names:
            catalog_items.append(
                (category, name)
            )

    for i in range(NUM_PRODUCTS):

        category, product_name = random.choice(
            catalog_items
        )

        unit_price = Decimal(
            str(
                round(
                    random.uniform(10, 1500),
                    2
                )
            )
        )

        cost_ratio = Decimal(
            str(
                round(
                    random.uniform(0.45, 0.80),
                    2
                )
            )
        )

        cost_price = (
            unit_price * cost_ratio
        ).quantize(
            Decimal("0.01")
        )

        sku = f"RP-{i + 1:05d}"

        products.append(
            (
                sku,
                product_name,
                category,
                random.choice(BRANDS),
                unit_price,
                cost_price,
            )
        )

    cur.executemany(
        """
        INSERT INTO products (
            sku,
            product_name,
            category,
            brand,
            unit_price,
            cost_price
        )
        VALUES (
            %s, %s, %s,
            %s, %s, %s
        );
        """,
        products,
    )

    print(f"Inserted {len(products):,} products.")


def get_customer_ids(cur):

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
        FROM products;
    """)

    return {
        row[0]: row[1]
        for row in cur.fetchall()
    }


def generate_orders(
    cur,
    customer_ids,
):

    orders = []

    start_date = (
        datetime.now()
        - timedelta(days=180)
    )

    for _ in range(NUM_ORDERS):

        customer_id = random.choice(
            customer_ids
        )

        order_timestamp = (
            fake.date_time_between(
                start_date=start_date,
                end_date="now",
            )
        )

        order_status = random.choices(
            population=[
                "PENDING",
                "CONFIRMED",
                "PROCESSING",
                "SHIPPED",
                "DELIVERED",
                "CANCELLED",
            ],
            weights=[
                3,
                7,
                10,
                15,
                60,
                5,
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

        orders.append(
            (
                order_id,
                order_status,
                order_timestamp,
            )
        )

    print(f"Inserted {len(orders):,} orders.")

    return orders


def generate_order_items(
    cur,
    orders,
    product_lookup,
):

    order_totals = {}

    product_ids = list(
        product_lookup.keys()
    )

    item_count = 0

    for (
        order_id,
        order_status,
        order_timestamp,
    ) in orders:

        number_of_items = random.randint(
            1,
            5,
        )

        selected_products = random.sample(
            product_ids,
            k=number_of_items,
        )

        order_total = Decimal("0.00")

        for product_id in selected_products:

            product_price = (
                product_lookup[product_id]
            )

            quantity = random.randint(
                1,
                3,
            )

            discount_percentage = random.choice(
                [
                    Decimal("0"),
                    Decimal("0"),
                    Decimal("0"),
                    Decimal("0.05"),
                    Decimal("0.10"),
                    Decimal("0.15"),
                ]
            )

            gross_amount = (
                product_price
                * quantity
            )

            discount_amount = (
                gross_amount
                * discount_percentage
            ).quantize(
                Decimal("0.01")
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
                    %s, %s, %s,
                    %s, %s
                );
                """,
                (
                    order_id,
                    product_id,
                    quantity,
                    product_price,
                    discount_amount,
                ),
            )

            order_total += (
                gross_amount
                - discount_amount
            )

            item_count += 1

        order_totals[order_id] = (
            order_total.quantize(
                Decimal("0.01")
            )
        )

    print(
        f"Inserted {item_count:,} order items."
    )

    return order_totals


def generate_payments(
    cur,
    orders,
    order_totals,
):

    payment_count = 0

    for (
        order_id,
        order_status,
        order_timestamp,
    ) in orders:

        amount = order_totals[order_id]

        payment_method = random.choice(
            PAYMENT_METHODS
        )

        if order_status == "CANCELLED":

            payment_status = random.choice(
                [
                    "FAILED",
                    "REFUNDED",
                ]
            )

        elif order_status == "PENDING":

            payment_status = "PENDING"

        else:

            payment_status = random.choices(
                population=[
                    "SUCCESS",
                    "FAILED",
                ],
                weights=[
                    95,
                    5,
                ],
                k=1,
            )[0]

        payment_timestamp = (
            order_timestamp
            + timedelta(
                minutes=random.randint(
                    1,
                    30,
                )
            )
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
                %s, %s, %s,
                %s, %s
            );
            """,
            (
                order_id,
                payment_method,
                payment_status,
                amount,
                payment_timestamp,
            ),
        )

        payment_count += 1

        if (
            payment_status == "FAILED"
            and random.random() < 0.60
        ):

            retry_timestamp = (
                payment_timestamp
                + timedelta(
                    minutes=random.randint(
                        5,
                        60,
                    )
                )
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
                    %s, %s, %s,
                    %s, %s
                );
                """,
                (
                    order_id,
                    payment_method,
                    "SUCCESS",
                    amount,
                    retry_timestamp,
                ),
            )

            payment_count += 1

    print(
        f"Inserted {payment_count:,} payment attempts."
    )


def generate_shipments(
    cur,
    orders,
):

    shipment_count = 0

    for (
        order_id,
        order_status,
        order_timestamp,
    ) in orders:

        if order_status not in {
            "SHIPPED",
            "DELIVERED",
        }:
            continue

        shipped_at = (
            order_timestamp
            + timedelta(
                days=random.randint(
                    1,
                    3,
                )
            )
        )

        if order_status == "DELIVERED":

            delivered_at = (
                shipped_at
                + timedelta(
                    days=random.randint(
                        1,
                        7,
                    )
                )
            )

            shipping_status = "DELIVERED"

        else:

            delivered_at = None

            shipping_status = random.choice(
                [
                    "SHIPPED",
                    "IN_TRANSIT",
                ]
            )

        tracking_number = (
            f"RPTRACK-{order_id}"
        )

        cur.execute(
            """
            INSERT INTO shipments (
                order_id,
                carrier,
                tracking_number,
                shipping_status,
                shipped_at,
                delivered_at
            )
            VALUES (
                %s, %s, %s,
                %s, %s, %s
            );
            """,
            (
                order_id,
                random.choice(CARRIERS),
                tracking_number,
                shipping_status,
                shipped_at,
                delivered_at,
            ),
        )

        shipment_count += 1

    print(
        f"Inserted {shipment_count:,} shipments."
    )


def main():

    print(
        "Starting RetailPulse seed generation..."
    )

    with get_connection() as conn:

        with conn.cursor() as cur:

            reset_tables(cur)

            generate_customers(cur)

            generate_products(cur)

            customer_ids = (
                get_customer_ids(cur)
            )

            product_lookup = (
                get_products(cur)
            )

            orders = generate_orders(
                cur,
                customer_ids,
            )

            order_totals = (
                generate_order_items(
                    cur,
                    orders,
                    product_lookup,
                )
            )

            generate_payments(
                cur,
                orders,
                order_totals,
            )

            generate_shipments(
                cur,
                orders,
            )

    print(
        "RetailPulse seed generation complete."
    )


if __name__ == "__main__":
    main()