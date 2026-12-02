# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "2ed269a9-332d-4eec-8044-e3967e158aca",
# META       "default_lakehouse_name": "A100_LH_Bronze",
# META       "default_lakehouse_workspace_id": "cf28debb-4c91-4092-82c5-6ca5e8ed2988",
# META       "known_lakehouses": [
# META         {
# META           "id": "2ed269a9-332d-4eec-8044-e3967e158aca"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

for t in spark.sql("SHOW TABLES IN src").collect():
    spark.sql(f"DROP TABLE IF EXISTS src.{t.tableName}")
    print("silindi:", t.tableName)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
