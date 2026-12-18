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

run_path = f"Files/bronze/mysql/run_id={run_id}"
display(run_path)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

# change cell to parameter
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


def bronze_upsert(table_name, primary_keys):

    source_path = (
        # f"Files/bronze/mysql/run_id-{run_id}/{table_name}.parquet"
        "abfss://_AshEccomerce@onelake.dfs.fabric.microsoft.com/Eccomerce_Lakehouse.Lakehouse/Files/bronze/mysql/run_id-48718230-b7a6-43b1-b58b-ec25a67f3881/customers.parquet"
    )

    target_table = f"bronze.{table_name}"
    

    # Read Parquet files
    df = spark.read.parquet(source_path)

    # Validate primary keys
    for key in primary_keys:
        if df.filter(F.col(key).isNull()).limit(1).count() > 0:
            raise ValueError(f"Null primary key: {table_name}.{key}")

    duplicates = (
        df.groupBy(*primary_keys)
          .count()
          .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count() > 0:
        raise ValueError(f"Duplicate keys in {table_name}")

    # Add metadata columns
    df = (
        df.withColumn("_run_id", F.lit(run_id))
          .withColumn("_ingestion_time", F.current_timestamp())
          .withColumn("_source_system", F.lit("MySQL"))
    )


    # Initial load
    if not spark.catalog.tableExists(target_table):

        df.write \
            .format("delta") \
            .mode("errorifexists") \
            .saveAsTable(target_table)

        print(f"{target_table}: Created successfully")

    # Subsequent loads
    else:

        delta_table = DeltaTable.forName(
            spark, target_table
        )

        merge_condition = " AND ".join(
            [f"t.`{key}` = s.`{key}`"
             for key in primary_keys]
        )

        # Check whether source data has changed
        data_columns = [
            c for c in df.columns
            if c not in primary_keys
            and c not in [
                "_run_id",
                "_ingestion_time",
                "_source_system"
            ]
        ]

        update_condition = " OR ".join(
            [f"NOT (t.`{c}` <=> s.`{c}`)"
             for c in data_columns]
        ) or "false"

        (
            delta_table.alias("t")
            .merge(df.alias("s"), merge_condition)
            .whenMatchedUpdateAll(
                condition=update_condition
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"{target_table}: Upsert completed")


if not run_id:
    raise ValueError("run_id is required")

for table_name, primary_keys in table_config.items():

    print(f"Processing: {table_name}")

    bronze_upsert(table_name, primary_keys)





# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
