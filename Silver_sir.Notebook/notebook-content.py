# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "cccb5b96-cadb-483d-a435-71e5007323ca",
# META       "default_lakehouse_name": "Eccomerce_Lakehouse",
# META       "default_lakehouse_workspace_id": "fe0aa301-c408-411a-81e3-201ccfa9250c",
# META       "known_lakehouses": [
# META         {
# META           "id": "cccb5b96-cadb-483d-a435-71e5007323ca"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from delta.tables import DeltaTable

spark.conf.set("spark.sql.session.timeZone", "UTC")

# paramater
run_id = "48718230-b7a6-43b1-b58b-ec25a67f3881"

table_config = {
    "customers": ["customer_id"],
    "products": ["product_id"],
    "orders": ["order_id"],
    "order_items": ["order_item_id"],
    "shipments": ["shipment_id"],
    "shipment_items": ["shipment_id", "order_item_id"],
    "payments": ["payment_event_id"],
    "settlement_lines": ["processor", "settlement_line_id"],
    "return_items": ["return_item_id"],
    "inventory_daily": [
        "snapshot_date",
        "product_id",
        "warehouse_code"
    ]
}

def clean_data(df):

    # Remove leading and trailing spaces
    for column_name, data_type in df.dtypes:

        if data_type == "string":

            df = df.withColumn(
                column_name,
                F.trim(F.col(column_name))
            )

    # Columns requiring standardization
    standard_columns = [
        "order_status",
        "shipment_status",
        "payment_status",
        "return_status",
        "event_type",
        "line_type",
        "currency_code",
        "reason_code"
    ]

    # Convert status and code columns to uppercase
    for column_name in standard_columns:

        if column_name in df.columns:

            df = df.withColumn(
                column_name,
                F.upper(F.col(column_name))
            )

    return df


#Instead of immediately removing invalid records, we will maintain an _error_reason column.
def add_error(df, condition, message):

    return df.withColumn(
        "_error_reason",

        F.when(
            F.coalesce(condition, F.lit(False)),

            F.concat_ws(
                "; ",
                F.col("_error_reason"),
                F.lit(message)
            )
        ).otherwise(F.col("_error_reason"))
    )


# mandatory column validation
def validate_required(df, columns):

    for column_name in columns:

        condition = (
            F.col(column_name).isNull() |
            (
                F.trim(
                    F.col(column_name).cast("string")
                ) == ""
            )
        )

        df = add_error(
            df,
            condition,
            f"{column_name} is mandatory"
        )

    return df


def validate_business_rules(df, table_name):

    # CUSTOMERS
    if table_name == "customers":

        df = validate_required(
            df,
            ["customer_name", "signup_date",
             "is_premium_customer"]
        )

    # PRODUCTS
    elif table_name == "products":

        df = validate_required(
            df,
            ["sku", "product_name", "category"]
        )

    # ORDERS
    elif table_name == "orders":

        df = validate_required(
            df,
            ["customer_id", "order_status",
             "ordered_at", "order_total_amount"]
        )

        df = add_error(
            df,
            ~F.col("order_status").isin(
                "DRAFT",
                "PENDING",
                "CONFIRMED",
                "PROCESSING",
                "SHIPPED",
                "IN_TRANSIT",
                "DELIVERED",
                "CANCELLED",
                "RETURNED"
            ),
            "Invalid order status"
        )

        df = add_error(
            df,
            F.col("order_total_amount") < 0,
            "Order amount cannot be negative"
        )

    # ORDER ITEMS
    elif table_name == "order_items":

        df = validate_required(
            df,
            ["quantity", "unit_price",
             "line_discount_amount"]
        )

        df = add_error(
            df,
            F.col("quantity") <= 0,
            "Quantity must be greater than zero"
        )

        df = add_error(
            df,
            F.col("unit_price") < 0,
            "Unit price cannot be negative"
        )

        df = add_error(
            df,
            F.col("line_discount_amount") < 0,
            "Discount cannot be negative"
        )

    # SHIPMENTS
    elif table_name == "shipments":

        df = validate_required(
            df,
            ["warehouse_code", "carrier_code",
             "shipped_at", "shipment_status"]
        )

        df = add_error(
            df,
            F.col("actual_delivered_at") <
            F.col("shipped_at"),
            "Delivery date cannot be before shipping date"
        )

        df = add_error(
            df,
            F.col("actual_shipping_cost") < 0,
            "Shipping cost cannot be negative"
        )

    # SHIPMENT ITEMS
    elif table_name == "shipment_items":

        df = validate_required(
            df,
            ["shipped_quantity"]
        )

        df = add_error(
            df,
            F.col("shipped_quantity") <= 0,
            "Shipped quantity must be greater than zero"
        )

    # PAYMENTS
    elif table_name == "payments":

        df = validate_required(
            df,
            ["processor", "processor_txn_id",
             "event_type", "payment_status",
             "amount", "currency_code", "event_at"]
        )

        df = add_error(
            df,
            F.col("amount") < 0,
            "Payment amount cannot be negative"
        )

        df = add_error(
            df,
            ~F.col("event_type").isin(
                "CAPTURE",
                "REFUND",
                "AUTHORIZATION",
                "VOID",
                "CHARGEBACK"
            ),
            "Invalid payment event type"
        )

    # SETTLEMENT LINES
    elif table_name == "settlement_lines":

        df = validate_required(
            df,
            ["processor_txn_id", "settlement_batch_id",
             "gross_amount", "fee_amount",
             "net_amount", "currency_code",
             "line_type", "settled_at"]
        )

        df = add_error(
            df,
            F.col("net_amount") != (
                F.col("gross_amount") -
                F.col("fee_amount")
            ),
            "Settlement amount calculation is incorrect"
        )

    # RETURN ITEMS
    elif table_name == "return_items":

        df = validate_required(
            df,
            ["requested_quantity", "received_quantity",
             "reason_code", "return_status",
             "requested_at"]
        )

        df = add_error(
            df,
            F.col("requested_quantity") <= 0,
            "Requested return quantity must be greater than zero"
        )

        df = add_error(
            df,
            F.col("received_quantity") < 0,
            "Received quantity cannot be negative"
        )

        df = add_error(
            df,
            F.col("received_quantity") >
            F.col("requested_quantity"),
            "Received quantity exceeds requested quantity"
        )

        df = add_error(
            df,
            F.col("received_at") <
            F.col("requested_at"),
            "Received date cannot be before requested date"
        )

    # INVENTORY DAILY
    elif table_name == "inventory_daily":

        df = validate_required(
            df,
            ["on_hand_qty", "reserved_qty",
             "sellable_available_qty", "snapshot_at"]
        )

        df = add_error(
            df,
            F.col("on_hand_qty") < 0,
            "On-hand quantity cannot be negative"
        )

        df = add_error(
            df,
            F.col("reserved_qty") < 0,
            "Reserved quantity cannot be negative"
        )

        df = add_error(
            df,
            F.col("sellable_available_qty") < 0,
            "Sellable quantity cannot be negative"
        )

        df = add_error(
            df,
            F.col("reserved_qty") >
            F.col("on_hand_qty"),
            "Reserved quantity exceeds on-hand quantity"
        )

    return df


def write_quarantine(df, table_name):

    quarantine_table = f"quarantine.{table_name}"

    df = (
        df.withColumn(
            "_silver_run_id",
            F.lit(run_id)
        )
        .withColumn(
            "_rejected_at",
            F.current_timestamp()
        )
    )

    if df.limit(1).count() > 0:

        (
            df.write
              .format("delta")
              .mode("append")
              .saveAsTable(quarantine_table)
        )

        print(f"Invalid records saved to {quarantine_table}")



def silver_upsert(df, table_name, primary_keys):

    target_table = f"silver.{table_name}"

    # Add Silver metadata columns
    df = (
        df.withColumn(
            "_silver_run_id",
            F.lit(run_id)
        )
        .withColumn(
            "_silver_processed_at",
            F.current_timestamp()
        )
    )

    # Initial load
    if not spark.catalog.tableExists(target_table):

        (
            df.write
              .format("delta")
              .mode("errorifexists")
              .saveAsTable(target_table)
        )

        print(f"{target_table}: Created successfully")

    # Subsequent loads
    else:

        delta_table = DeltaTable.forName(
            spark,
            target_table
        )

        merge_condition = " AND ".join(
            [
                f"t.`{key}` = s.`{key}`"
                for key in primary_keys
            ]
        )

        # Exclude metadata and primary keys from change check
        data_columns = [
            c for c in df.columns
            if c not in primary_keys
            and not c.startswith("_")
        ]

        change_condition = " OR ".join(
            [
                f"NOT (t.`{c}` <=> s.`{c}`)"
                for c in data_columns
            ]
        ) or "false"

        (
            delta_table.alias("t")
            .merge(
                df.alias("s"),
                merge_condition
            )
            .whenMatchedUpdateAll(
                condition=change_condition
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"{target_table}: UPSERT completed")



def process_silver(table_name, primary_keys):

    bronze_table = f"bronze.{table_name}"


    # Read Bronze table
    df = spark.table(bronze_table)

    # Clean data
    df = clean_data(df)

    # Initialize error reason
    df = df.withColumn(
        "_error_reason",
        F.lit(None).cast("string")
    )

    df = validate_required(
        df,
        ["source_updated_at"]
    )

    # Business validations
    df = validate_business_rules(
        df,
        table_name
    )

    df = df.cache()

    try:

        # Separate valid and invalid records
        valid_df = df.filter(
            F.col("_error_reason").isNull()
        )

        invalid_df = df.filter(
            F.col("_error_reason").isNotNull()
        )

        # Record counts
        source_count = df.count()
        valid_count = valid_df.count()
        invalid_count = source_count - valid_count

        # Write invalid records
        write_quarantine(
            invalid_df,
            table_name
        )

        # Load valid records to Silver
        silver_upsert(
            valid_df.drop("_error_reason"),
            table_name,
            primary_keys
        )

        print(f"Table          : {table_name}")
        print(f"Source records : {source_count}")
        print(f"Valid records  : {valid_count}")
        print(f"Invalid records: {invalid_count}")
        print("-" * 50)

    finally:

        df.unpersist()


if not run_id:
    raise ValueError("run_id is required")

for table_name, primary_keys in table_config.items():

    print(f"Processing table: {table_name}")

    process_silver(
        table_name,
        primary_keys
    )

print("All Silver tables processed successfully")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
