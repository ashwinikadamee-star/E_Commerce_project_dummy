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

from pyspark.sql.functions import *

audit_row = spark.createDataFrame(
    [(run_id, source_schema, source_table, int(rows_read), int(rows_copied))],
    "run_id STRING, source_schema STRING, source_table STRING, "
    "rows_read BIGINT, rows_copied BIGINT",
).withColumn("logged_at_utc", current_timestamp())

audit_row.write.format("delta").mode("append").saveAsTable("mysql_ingestion_audit")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
