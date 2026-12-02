# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "5ad0bad8-d365-47c3-b51a-d26a58afaee8",
# META       "default_lakehouse_name": "A200_LH_Silver",
# META       "default_lakehouse_workspace_id": "cf28debb-4c91-4092-82c5-6ca5e8ed2988",
# META       "known_lakehouses": [
# META         {
# META           "id": "5ad0bad8-d365-47c3-b51a-d26a58afaee8"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
from pyspark.sql import functions as F
BR = "A100_LH_bronze.src"
for t_b, t_s in [("FACT_PRODUCT_EVENTS", "fact_product_events"),
                 ("FACT_FIN_COLLATERAL", "fact_fin_collateral")]:
    s = spark.table(f"silver.{t_s}")
    b = spark.table(f"{BR}.{t_b}")
    print("==", t_s, "| silver:", s.count(), "| bronze:", b.count())
    s.groupBy("_run_id").agg(
        F.count("*").alias("satir"),
        F.min("_silver_loaded_at").alias("ilk_yukleme"),
        F.max("_silver_loaded_at").alias("son_yukleme")
    ).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

BR = "A100_LH_bronze.src"
for t in spark.sql(f"SHOW TABLES IN {BR}").collect():
    name = t.tableName.lower()
    spark.sql(f"DROP TABLE IF EXISTS silver.{name}")
    print("silindi: silver." + name)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
