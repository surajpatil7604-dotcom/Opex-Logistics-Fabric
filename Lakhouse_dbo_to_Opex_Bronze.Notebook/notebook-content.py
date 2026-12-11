# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "f65d21fd-61a6-4908-ae60-140a2ff86878",
# META       "default_lakehouse_name": "Opex_Logistics_Lakehouse",
# META       "default_lakehouse_workspace_id": "d286ae84-6262-4fbe-acfd-d796473217f9",
# META       "known_lakehouses": [
# META         {
# META           "id": "f65d21fd-61a6-4908-ae60-140a2ff86878"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_ship_raw = spark.read.table("Opex_Bronze.shipments")

display(df_ship_raw)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
# Step 2: Update NULL ingestion_timestamp values
df_ship_silver = df_ship_raw.withColumn(
    "ingestion_timestamp",
    F.coalesce(
        F.to_timestamp(F.col("ingestion_timestamp")),
        F.current_timestamp()
    )
)
display(df_ship_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_ship_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Silver.shipments")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_ship_check = spark.read.table("Opex_Silver.shipments")

display(df_ship_check)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Step 1: Read customer table from dbo
df_customer = spark.read.table("Opex_Logistics_Lakehouse.dbo.customers")

# Step 2: Write data into Bronze layer
df_customer.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Bronze.customers")

# Step 3: Read and verify Bronze table
df_customer_bronze = spark.read.table("Opex_Bronze.customers")

# Step 4: Display data
display(df_customer_bronze)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Step 1: Read fuel surcharge rates from Bronze
df_fuel_bronze = spark.read.table("Opex_Bronze.fuel_surcharge_rates")

# Step 2: Save data into Silver
df_fuel_bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Silver.fuel_surcharge_rates")

# Step 3: Read Silver table
df_fuel_silver = spark.read.table("Opex_Silver.fuel_surcharge_rates")

# Step 4: Display data
display(df_fuel_silver)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# Step 1: Read CSV file from Lakehouse Files
df_carriers = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("multiLine", "true") \
    .csv("Files/Carriers Updated Mapping 2026.csv")

# Step 2: Display source data
display(df_carriers)

# Step 3: Save into Bronze table
df_carriers.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Bronze.carriers_updated_mapping_2026")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Step 4: Read Bronze table
df_carriers_bronze = spark.read.table(
    "Opex_Bronze.carriers_updated_mapping_2026"
)

# Step 5: Verify data
display(df_carriers_bronze)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_carriers_bronze.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
