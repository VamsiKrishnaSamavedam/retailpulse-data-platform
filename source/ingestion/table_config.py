TABLE_CONFIG = {

    "customers": {
        "primary_key": "customer_id",
        "watermark_column": "updated_at",
    },

    "products": {
        "primary_key": "product_id",
        "watermark_column": "updated_at",
    },

    "orders": {
        "primary_key": "order_id",
        "watermark_column": "updated_at",
    },

    "order_items": {
        "primary_key": "order_item_id",
        "watermark_column": "created_at",
    },

    "payments": {
        "primary_key": "payment_id",
        "watermark_column": "created_at",
    },

    "shipments": {
        "primary_key": "shipment_id",
        "watermark_column": "updated_at",
    },
}