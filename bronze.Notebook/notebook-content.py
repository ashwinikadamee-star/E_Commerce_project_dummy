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

import json
from pyspark.sql.functions import *

dbutils.widgets.text('batch_id', '')
dbutils.widgets.text('batch_info', '[]')
dbutils.widgets.text('container', 'landing')

batch_id = dbutils.widgets.get('batch_id')
batch_info = json.loads(dbutils.widgets.get('batch_info'))
container = dbutils.widgets.get('container')

container = "landing"

for item in batch_info:
    table_name = item['table_name']
    expected_rows = int(item['copied_rows'])
    target = f'bronze.{table_name}'

    if expected_rows == 0:
        print(f'No source rows: {table_name}')
        continue

    df = spark.read.parquet(f'{source_root}/{table_name}')

    bronze_df = df.select(
        '*',
        lit(batch_id).alias('batch_id'),
        lit(item['load_mode']).alias('load_mode'),
        col('_metadata.file_path').alias('source'),
        current_timestamp().alias('ingestion_time')
    )

    bronze_df.write \
    .format('delta') \
        .mode('append') \
        .option('mergeSchema', 'true') \
        .saveAsTable(target)

    print(f'Loaded: {target}, rows: {expected_rows}')




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
