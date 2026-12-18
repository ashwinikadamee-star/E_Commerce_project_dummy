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

spark.conf.set("spark.sql.session.timeZone", "UTC")

def write_gold(df, table_name):

    df = df.withColumn(
        "_gold_processed_at",
        F.current_timestamp()
    )

    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(table_name)
    )

    print(f"{table_name}: Successfully created")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_monthly_sales = spark.sql("""

    SELECT
        DATE_FORMAT(ordered_at, 'yyyy-MM') AS sales_month,
        currency_code,
        COUNT(DISTINCT order_id) AS total_orders,
        COUNT(DISTINCT customer_id) AS total_customers,
        ROUND(SUM(order_total_amount), 2) AS total_sales,
        ROUND(AVG(order_total_amount), 2) AS avg_order_value

    FROM silver.orders

    WHERE order_status = 'DELIVERED'

    GROUP BY
        DATE_FORMAT(ordered_at, 'yyyy-MM'),
        currency_code

""")

write_gold(
    df_monthly_sales,
    "gold.gold_monthly_sales"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_product_sales = spark.sql("""

    SELECT
        p.product_id,
        p.product_name,
        p.category,
        o.currency_code,

        COUNT(DISTINCT o.order_id) AS total_orders,

        SUM(oi.quantity) AS total_quantity_sold,

        ROUND(
            SUM(oi.quantity * oi.unit_price), 2
        ) AS gross_sales,

        ROUND(
            SUM(oi.line_discount_amount), 2
        ) AS total_discount,

        ROUND(
            SUM(
                (oi.quantity * oi.unit_price)
                - oi.line_discount_amount
            ), 2
        ) AS net_product_sales

    FROM silver.order_items oi

    INNER JOIN silver.orders o
        ON oi.order_id = o.order_id

    INNER JOIN silver.products p
        ON oi.product_id = p.product_id

    WHERE o.order_status = 'DELIVERED'

    GROUP BY
        p.product_id,
        p.product_name,
        p.category,
        o.currency_code

""")

write_gold(
    df_product_sales,
    "gold.gold_product_sales"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



df_delivery_performance = spark.sql("""

    WITH shipment_summary AS (

        SELECT
            order_id,
            MAX(actual_delivered_at) AS final_delivery_at,

            COUNT(*) AS total_shipments,

            SUM(
                CASE
                    WHEN shipment_status = 'DELIVERED'
                     AND actual_delivered_at IS NOT NULL
                    THEN 1
                    ELSE 0
                END
            ) AS delivered_shipments

        FROM silver.shipments

        GROUP BY order_id
    )

    SELECT
        DATE_FORMAT(o.ordered_at, 'yyyy-MM') AS order_month,
        o.region,

        COUNT(*) AS total_delivered_orders,

        SUM(
            CASE
                WHEN s.final_delivery_at
                     <= o.original_promised_delivery_at
                THEN 1
                ELSE 0
            END
        ) AS on_time_orders,

        SUM(
            CASE
                WHEN s.final_delivery_at
                     > o.original_promised_delivery_at
                THEN 1
                ELSE 0
            END
        ) AS late_orders,

        ROUND(
            100.0 * SUM(
                CASE
                    WHEN s.final_delivery_at
                         <= o.original_promised_delivery_at
                    THEN 1
                    ELSE 0
                END
            ) / COUNT(*), 2
        ) AS on_time_delivery_pct

    FROM silver.orders o

    INNER JOIN shipment_summary s
        ON o.order_id = s.order_id

    WHERE o.order_status = 'DELIVERED'
      AND o.original_promised_delivery_at IS NOT NULL
      AND s.total_shipments = s.delivered_shipments

    GROUP BY
        DATE_FORMAT(o.ordered_at, 'yyyy-MM'),
        o.region

""")

write_gold(
    df_delivery_performance,
    "gold.gold_delivery_performance"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_payment_reconciliation = spark.sql("""

    WITH payment_summary AS (

        SELECT
            processor,
            processor_txn_id,
            currency_code,
            SUM(amount) AS payment_amount

        FROM silver.payments

        WHERE payment_status = 'SUCCEEDED'
          AND event_type = 'CAPTURE'

        GROUP BY
            processor,
            processor_txn_id,
            currency_code
    ),

    settlement_summary AS (

        SELECT
            processor,
            processor_txn_id,
            currency_code,

            SUM(gross_amount) AS settlement_amount,
            SUM(fee_amount) AS total_fee,
            SUM(net_amount) AS net_settlement_amount

        FROM silver.settlement_lines

        WHERE line_type = 'CAPTURE'

        GROUP BY
            processor,
            processor_txn_id,
            currency_code
    )

    SELECT

        COALESCE(
            p.processor, s.processor
        ) AS processor,

        COALESCE(
            p.processor_txn_id, s.processor_txn_id
        ) AS processor_txn_id,

        COALESCE(
            p.currency_code, s.currency_code
        ) AS currency_code,

        COALESCE(p.payment_amount, 0) AS payment_amount,

        COALESCE(
            s.settlement_amount, 0
        ) AS settlement_amount,

        COALESCE(s.total_fee, 0) AS total_fee,

        COALESCE(
            s.net_settlement_amount, 0
        ) AS net_settlement_amount,

        ROUND(
            COALESCE(p.payment_amount, 0)
            - COALESCE(s.settlement_amount, 0), 2
        ) AS difference_amount,

        CASE

            WHEN p.processor_txn_id IS NULL
                THEN 'MISSING_PAYMENT'

            WHEN s.processor_txn_id IS NULL
                THEN 'MISSING_SETTLEMENT'

            WHEN p.payment_amount = s.settlement_amount
                THEN 'MATCHED'

            ELSE 'AMOUNT_MISMATCH'

        END AS reconciliation_status

    FROM payment_summary p

    FULL OUTER JOIN settlement_summary s

        ON p.processor = s.processor

        AND p.processor_txn_id = s.processor_txn_id

        AND p.currency_code = s.currency_code

""")

write_gold(
    df_payment_reconciliation,
    "gold.gold_payment_reconciliation"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_inventory_availability = spark.sql("""

    WITH latest_inventory AS (

        SELECT
            *,

            ROW_NUMBER() OVER (

                PARTITION BY product_id, warehouse_code

                ORDER BY
                    snapshot_date DESC,
                    snapshot_at DESC,
                    source_updated_at DESC

            ) AS rn

        FROM silver.inventory_daily
    )

    SELECT

        i.snapshot_date,
        i.product_id,
        p.product_name,
        p.category,
        i.warehouse_code,
        i.on_hand_qty,
        i.reserved_qty,
        i.sellable_available_qty,

        CASE

            WHEN i.sellable_available_qty = 0
                THEN 'OUT_OF_STOCK'

            WHEN i.sellable_available_qty <= 5
                THEN 'LOW_STOCK'

            ELSE 'IN_STOCK'

        END AS stock_status

    FROM latest_inventory i

    INNER JOIN silver.products p
        ON i.product_id = p.product_id

    WHERE i.rn = 1

""")

write_gold(
    df_inventory_availability,
    "gold.gold_inventory_availability"
)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
