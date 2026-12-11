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

from pyspark.sql import functions as F
from pyspark.sql.window import Window

df_ship_silver = spark.read.table("Opex_Silver.shipments")
display(df_ship_silver)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_ship_transformed = (
    df_ship_silver

    .withColumn("customer_id", F.trim("customer_id"))
    .withColumn("carrier_id", F.trim("carrier_id"))
    .withColumn("route_id", F.trim("route_id"))

    .withColumn("shipment_status", F.upper(F.trim("shipment_status")))
    .withColumn("freight_type", F.upper(F.trim("freight_type")))

    .withColumn("origin_port_code", F.upper(F.trim("origin_port_code")))
    .withColumn("destination_port_code", F.upper(F.trim("destination_port_code")))

    .withColumn("delay_reason", F.trim("delay_reason"))
    .withColumn("is_void", F.upper(F.trim("is_void")))

    .withColumn("weight_kg", F.col("weight_kg").cast("double"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("freight_rate", F.col("freight_rate").cast("double"))
    .withColumn("freight_revenue", F.col("freight_revenue").cast("double"))
)

# Remove NULL or blank shipment IDs
df_ship_transformed = df_ship_transformed.filter(
    F.col("shipment_id").isNotNull() &
    (F.trim(F.col("shipment_id")) != "")
)

# Remove duplicate shipment IDs, keeping latest ingestion record
window_spec = Window.partitionBy("shipment_id").orderBy(
    F.col("ingestion_timestamp").desc_nulls_last()
)

df_ship_transformed = (
    df_ship_transformed
    .withColumn("row_num", F.row_number().over(window_spec))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# Save transformed Silver table
df_ship_transformed.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Silver.shipments")

display(df_ship_transformed)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



from pyspark.sql import functions as F

# Step 1: Refresh and read Silver shipments
spark.catalog.refreshTable("Opex_Silver.shipments")
df_ship_silver = spark.read.table("Opex_Silver.shipments")

# Step 2: Apply transformations
df_ship_transformed = (
    df_ship_silver

    # Weight validation flag
    .withColumn(
        "weight_valid",
        F.when(
            F.col("weight_kg").isNull() | (F.col("weight_kg") < 0),
            F.lit(False)
        ).otherwise(F.lit(True))
    )

    # Freight rate: convert to integer
    .withColumn(
        "freight_rate",
        F.col("freight_rate").cast("int")
    )

    # Shipment date: convert to date
    .withColumn(
        "shipment_date",
        F.to_date("shipment_date")
    )

    # Freight revenue: convert to integer
    .withColumn(
        "freight_revenue",
        F.col("freight_revenue").cast("int")
    )
)

# Step 3: Save transformed data
df_ship_transformed.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.shipments")

# Step 4: Read updated Silver table
df_final = spark.read.table("Opex_Silver.shipments")

# Step 5: Display result
display(df_final)




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Shipment status validation
df_final = df_final.withColumn(
    "shipment_status_valid",
    F.when(
        F.upper(F.trim(F.col("shipment_status"))) == "LOST",
        F.lit(False)
    ).otherwise(F.lit(True))
)

# Display result
display(df_final)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

 
# Step 1: Read customer data from Bronze
df_customer_bronze = spark.read.table("Opex_Bronze.customers")

# Step 2: Write data into Silver
df_customer_bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Silver.customers")

# Step 3: Read Silver table
df_customer_silver = spark.read.table("Opex_Silver.customers")

# Step 4: Display Silver data
display(df_customer_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

# Step 1: Read customer data from Silver
df_customer = spark.read.table("Opex_Silver.customers")

# Step 2: Count total records before removing duplicates
total_before = df_customer.count()

# Step 3: Count duplicate customer IDs
duplicate_count = (
    total_before -
    df_customer.select("customer_id").distinct().count()
)

print("Duplicate customer IDs found:", duplicate_count)

# Step 4: Remove duplicate customer IDs
df_customer_clean = df_customer.dropDuplicates(["customer_id"])

total_after = df_customer_clean.count()

print("Records before removing duplicates:", total_before)
print("Records after removing duplicates:", total_after)
print("Duplicate records removed:", total_before - total_after)

# Step 5: Mask customer_id (keep last 3 characters)
df_customer_clean = df_customer_clean.withColumn(
    "customer_id",
    F.when(
        F.col("customer_id").isNotNull(),
        F.concat(
            F.lit("***"),
            F.substring(
                F.col("customer_id"),
                -3,
                3
            )
        )
    ).otherwise(F.lit(None))
)

# Step 6: Mask credit_limit
df_customer_clean = df_customer_clean.withColumn(
    "credit_limit",
    F.when(
        F.col("credit_limit").isNotNull(),
        F.lit("****")
    ).otherwise(F.lit(None))
)

# Step 7: Rename city to customer_city
df_customer_clean = df_customer_clean.withColumnRenamed(
    "city", "customer_city"
)

# Step 8: Rename state to customer_state
df_customer_clean = df_customer_clean.withColumnRenamed(
    "state", "customer_state"
)

# Step 9: Create active_valid column
df_customer_clean = df_customer_clean.withColumn(
    "active_valid",
    F.when(
        F.upper(F.trim(F.col("is_active"))) == "Y",
        F.lit(True)
    ).when(
        F.upper(F.trim(F.col("is_active"))) == "N",
        F.lit(False)
    ).otherwise(F.lit(None).cast("boolean"))
)

# Step 10: Save transformed data into Silver
df_customer_clean.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.customers")

# Step 11: Read final Silver table
df_customer_final = spark.read.table("Opex_Silver.customers")

# Step 12: Display final data
display(df_customer_final)

# Step 13: Verify final count and schema
print("Final customer records:", df_customer_final.count())



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Step 1: Read data from Bronze
df_fuel_bronze = spark.read.table("Opex_Bronze.fuel_surcharge_rates")

# Step 2: Save data into Silver
df_fuel_bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Silver.fuel_surcharge_rates")

# Step 3: Read data from Silver
df_fuel_silver = spark.read.table("Opex_Silver.fuel_surcharge_rates")

# Step 4: Display Silver data
display(df_fuel_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Step 1: Read data from Bronze
df_fuel = spark.read.table("Opex_Bronze.fuel_surcharge_rates")

# Step 2: Select required columns
df_fuel_selected = df_fuel.select(
    "period_month",
    "diesel_price_usd",
    "effective_from",
    "effective_to"
)

# Step 3: Extract year
df_fuel_selected = df_fuel_selected.withColumn(
    "year",
    F.year("period_month")
)

# Step 4: Sort year in descending order
df_fuel_sorted = df_fuel_selected.orderBy(
    F.col("year").desc(),
    F.col("period_month").desc()
)

# Step 5: Save into Silver
df_fuel_sorted.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.fuel_surcharge_rates")

# Step 6: Read final Silver table
df_fuel_final = spark.read.table("Opex_Silver.fuel_surcharge_rates")

# Step 7: Display result
display(df_fuel_final)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************




from pyspark.sql import functions as F

# Step 1: Read existing carriers from dbo
df_carriers = spark.read.table(
    "Opex_logistics_project.Opex_Logistics_Lakehouse.dbo.carriers"
)

# Step 2: Read updated mapping from dbo
df_carriers_updated = spark.read.table(
    "`Opex_logistics_project`.`Opex_Logistics_Lakehouse`.`dbo`.`carriers updated mapping 2026`"
)

# Step 3: Rename column if required
if "Acquired By" in df_carriers_updated.columns:
    df_carriers_updated = df_carriers_updated.withColumnRenamed(
        "Acquired By", "acquired_by"
    )

# Step 4: Check source counts
print("Existing carriers:", df_carriers.count())
print("Updated mapping:", df_carriers_updated.count())

# Step 5: Remove duplicate carrier IDs from updated mapping
df_carriers_updated = df_carriers_updated.dropDuplicates(
    ["carrier_id"]
)

# Step 6: Get updated carrier IDs
updated_ids = df_carriers_updated.select(
    "carrier_id"
).distinct()

# Step 7: Keep existing records not available in updated mapping
df_existing_only = df_carriers.join(
    updated_ids,
    on="carrier_id",
    how="left_anti"
)

# Step 8: Merge both datasets
df_carriers_merged = df_existing_only.unionByName(
    df_carriers_updated,
    allowMissingColumns=True
)

# Step 9: Save merged data into Bronze
df_carriers_merged.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Bronze.carriers")

# Step 10: Read final Bronze table
df_carriers_bronze = spark.read.table(
    "Opex_Bronze.carriers"
)

# Step 11: Display final result
display(df_carriers_bronze)

# Step 12: Validate records
print("Final Bronze records:", df_carriers_bronze.count())

duplicate_count = (
    df_carriers_bronze.count()
    - df_carriers_bronze.select("carrier_id").distinct().count()
)

print("Duplicate carrier IDs:", duplicate_count)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# Step 1: Read merged carriers from Bronze
df_carriers_bronze = spark.read.table(
    "Opex_Bronze.carriers"
)

# Step 2: Save data into Silver
df_carriers_bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.carriers")

# Step 3: Read Silver table
df_carriers_silver = spark.read.table(
    "Opex_Silver.carriers"
)

# Step 4: Display Silver data
display(df_carriers_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



from pyspark.sql import functions as F

# Step 1: Read original data from Bronze
df_carriers = spark.read.table("Opex_Bronze.carriers")

# Step 2: Handle Acquired_By column name
if "Acquired By" in df_carriers.columns:
    df_carriers = df_carriers.withColumnRenamed(
        "Acquired By", "Acquired_By"
    )
elif "acquired_by" in df_carriers.columns:
    df_carriers = df_carriers.withColumnRenamed(
        "acquired_by", "Acquired_By"
    )

# Step 3: Select required columns
df_carriers_selected = df_carriers.select(
    "carrier_id",
    "carrier_name",
    "transport_mode",
    "contract_start",
    "contract_end",
    "contact_email",
    "is_active",
    "Acquired_By"
)

# Step 4: Clean and convert data types
df_carriers_clean = (
    df_carriers_selected

    .withColumn("carrier_id", F.col("carrier_id").cast("string"))
    .withColumn("carrier_name", F.trim(F.col("carrier_name").cast("string")))
    .withColumn("transport_mode", F.trim(F.col("transport_mode").cast("string")))
    .withColumn("contact_email", F.trim(F.col("contact_email").cast("string")))

    # Convert dd-MM-yyyy string into DateType
    .withColumn(
        "contract_start",
        F.to_date(F.trim(F.col("contract_start")), "dd-MM-yyyy")
    )
    .withColumn(
        "contract_end",
        F.to_date(F.trim(F.col("contract_end")), "dd-MM-yyyy")
    )

    # Remove special characters from Acquired_By
    .withColumn(
        "Acquired_By",
        F.trim(
            F.regexp_replace(
                F.regexp_replace(
                    F.col("Acquired_By").cast("string"),
                    "[^A-Za-z0-9 ]", ""
                ),
                r"\s+", " "
            )
        )
    )
)

# Step 5: Create separate Boolean validation column
active_value = F.upper(F.trim(F.col("is_active").cast("string")))

df_carriers_clean = df_carriers_clean.withColumn(
    "active_valid",
    F.when(active_value == "Y", F.lit(True))
     .when(active_value == "N", F.lit(False))
     .otherwise(F.lit(None).cast("boolean"))
)

# Step 6: Check date values
display(
    df_carriers_clean.select(
        "carrier_id",
        "contract_start",
        "contract_end"
    )
)

# Step 7: Check active and inactive counts
df_carriers_clean.groupBy(
    "is_active", "active_valid"
).count().show()

# Step 8: Save into Silver
df_carriers_clean.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.carriers")

# Step 9: Verify final Silver table
df_carriers_final = spark.read.table("Opex_Silver.carriers")
display(df_carriers_final)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# Step 1: Read carrier_sla from dbo
df_carrier_sla = spark.read.table(
    "Opex_logistics_project.Opex_Logistics_Lakehouse.dbo.carrier_sla"
)


# Step 2: Save into Bronze layer
df_carrier_sla.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Bronze.carrier_sla")

# Step 3: Read and verify Bronze table
df_carrier_sla_bronze = spark.read.table(
    "Opex_Bronze.carrier_sla"
)

display(df_carrier_sla_bronze)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



from pyspark.sql import functions as F

# Step 1: Read Bronze table
df_carrier_sla = spark.read.table("Opex_Bronze.carrier_sla")

# Step 2: Select required columns
df_carrier_sla_selected = df_carrier_sla.select(
    "sla_id",
    "carrier_id",
    "carrier_name",
    "max_delay_days",
    "damage_rate_threshold",
    "penalty_per_breach_usd",
    "managed_by",
    "review_frequency",
    "on_time_threshold_pct"
)

# Step 3: Trim all string columns
df_carrier_sla_clean = df_carrier_sla_selected

for column_name, data_type in df_carrier_sla_clean.dtypes:
    if data_type == "string":
        df_carrier_sla_clean = df_carrier_sla_clean.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )


# Step 5: Save into Silver
df_carrier_sla_clean.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.carrier_sla")

# Step 6: Verify Silver table
df_carrier_sla_final = spark.read.table("Opex_Silver.carrier_sla")

display(df_carrier_sla_final)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# Step 1: Read lane_mapping from dbo
df_lane_mapping = spark.read.table(
    "Opex_logistics_project.Opex_Logistics_Lakehouse.dbo.lane_mapping"
)

# Step 2: Display source data
display(df_lane_mapping)

# Step 3: Save into Bronze
df_lane_mapping.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Bronze.lane_mapping")

# Step 4: Read and verify Bronze table
df_lane_mapping_bronze = spark.read.table(
    "Opex_Bronze.lane_mapping"
)

df_lane_mapping_bronze.printSchema()

display(df_lane_mapping_bronze)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

# ==========================================
# STEP 1: READ BRONZE TABLE
# ==========================================

df_lane = spark.read.table("Opex_Bronze.lane_mapping")

# ==========================================
# STEP 2: SELECT REQUIRED COLUMNS
# ==========================================

df_lane_selected = df_lane.select(
    "lane_id",
    "route_id",
    "lane_code",
    "region",
    "avg_freight_rate",
    "effective_date",
    "expiry_date",
    "last_updated_by",
    "file_version"
)


# ==========================================
# STEP 3: TRIM ALL STRING COLUMNS
# ==========================================

df_lane_clean = df_lane_selected

for column_name, data_type in df_lane_clean.dtypes:
    if data_type == "string":
        df_lane_clean = df_lane_clean.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )


# ==========================================
# STEP 4: CONVERT DATE COLUMNS
# Source format: dd-MM-yyyy
# ==========================================

df_lane_clean = (
    df_lane_clean
    .withColumn(
        "effective_date",
        F.to_date(F.col("effective_date"), "dd-MM-yyyy")
    )
    .withColumn(
        "expiry_date",
        F.to_date(F.col("expiry_date"), "dd-MM-yyyy")
    )
)


# ==========================================
# STEP 5: CHECK EMAIL FORMAT
# No additional column created
# ==========================================

email_pattern = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"

df_invalid_emails = df_lane_clean.filter(
    F.col("last_updated_by").isNull() |
    (~F.col("last_updated_by").rlike(email_pattern))
)

print("Invalid or NULL email records:")
df_invalid_emails.select("last_updated_by").show(
    truncate=False
)

print(
    "Invalid or NULL email count:",
    df_invalid_emails.count()
)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

# Step 1: Convert data types
df_lane_final = (
    df_lane_final
    .withColumn(
        "effective_date",
        F.to_date(F.col("effective_date"), "dd-MM-yyyy")
    )
    .withColumn(
        "expiry_date",
        F.to_date(F.col("expiry_date"), "dd-MM-yyyy")
    )
    .withColumn(
        "avg_freight_rate",
        F.col("avg_freight_rate").cast("integer")
    )
)

# Step 2: Display final data
display(df_lane_final)

# Step 3: Save into Silver layer
df_lane_final.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.lane_mapping")

# Step 4: Read and verify Silver table
df_lane_final = spark.read.table("Opex_Silver.lane_mapping")

df_lane_final.printSchema()

print("Total Silver lane_mapping records:", df_lane_final.count())

display(df_lane_final)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# Step 1: Read routes from dbo
df_routes = spark.read.table(
    "Opex_logistics_project.Opex_Logistics_Lakehouse.dbo.routes"
)


# Step 3: Save into Bronze layer
df_routes.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Opex_Bronze.routes")

# Step 4: Read and verify Bronze table
df_routes_bronze = spark.read.table("Opex_Bronze.routes")

df_routes_bronze.printSchema()
display(df_routes_bronze)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

# Step 1: Read Bronze table
df_routes = spark.read.table("Opex_Bronze.routes")

# Step 2: Select required columns
df_routes_selected = df_routes.select(
    "route_id",
    "origin_city",
    "destination_city",
    "origin_state",
    "destination_state",
    "distance_miles",
    "estimated_transit_days",
    "lane_type",
    "is_active"
)

# Step 3: Trim all string columns
df_routes_clean = df_routes_selected

for column_name, data_type in df_routes_clean.dtypes:
    if data_type == "string":
        df_routes_clean = df_routes_clean.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )

# Step 4: Create Boolean column for is_active
active_value = F.upper(F.trim(F.col("is_active").cast("string")))

df_routes_clean = df_routes_clean.withColumn(
    "is_active_valid",
    F.when(active_value == "Y", F.lit(True))
     .when(active_value == "N", F.lit(False))
     .otherwise(F.lit(None).cast("boolean"))
)

# Step 5: Check Y and N counts
df_routes_clean.groupBy(
    "is_active", "is_active_valid"
).count().show()

# Step 6: Display cleaned data
display(df_routes_clean)

# Step 7: Save into Silver
df_routes_clean.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.routes")

# Step 8: Verify Silver table
df_routes_final = spark.read.table("Opex_Silver.routes")

df_routes_final.printSchema()

display(df_routes_final)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


tables = [
    "shipments",
    "customers",
    "carriers",
    "routes",
    "lane_mapping",
    "carrier_sla",
    "fuel_surcharge_rates"
]

for table_name in tables:
    print("\n================================")
    print("TABLE:", table_name)
    print("================================")

    df = spark.read.table(f"Opex_Silver.{table_name}")

    df.printSchema()

    print("Total records:", df.count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

tables_to_check = [
    ("Opex_Silver.customers", "customer_id"),
    ("Opex_Silver.carriers", "carrier_id"),
    ("Opex_Silver.routes", "route_id"),
    ("Opex_Silver.lane_mapping", "lane_id"),
    ("Opex_Silver.carrier_sla", "sla_id")
]

for table_name, key_column in tables_to_check:

    df = spark.read.table(table_name)

    total_rows = df.count()

    duplicate_keys = (
        df.groupBy(key_column)
          .count()
          .filter(F.col("count") > 1)
          .count()
    )

    null_keys = df.filter(
        F.col(key_column).isNull()
    ).count()

    print("Table:", table_name)
    print("Total rows:", total_rows)
    print("Duplicate keys:", duplicate_keys)
    print("Null keys:", null_keys)
    print("-----------------------------")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS Opex_Gold")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Read Silver tables
df_customers = spark.read.table("Opex_Silver.customers")
df_carriers = spark.read.table("Opex_Silver.carriers")
df_routes = spark.read.table("Opex_Silver.routes")
df_lane = spark.read.table("Opex_Silver.lane_mapping")
df_sla = spark.read.table("Opex_Silver.carrier_sla")
df_fuel = spark.read.table("Opex_Silver.fuel_surcharge_rates")
df_shipments = spark.read.table("Opex_Silver.shipments")


# Helper function to generate deterministic surrogate keys
def add_surrogate_key(df, natural_key, surrogate_key):
    window_spec = Window.orderBy(F.col(natural_key))
    return df.withColumn(
        surrogate_key,
        F.row_number().over(window_spec)
    )


# 1. Customer dimension
dim_customers = df_customers.select(
    "customer_id",
    "customer_name",
    "contact_name",
    "customer_city",
    "customer_state",
    "sector",
    "account_tier",
    "join_date",
    "active_valid"
)

dim_customers = add_surrogate_key(
    dim_customers, "customer_id", "customer_key"
)


# 2. Carrier dimension
dim_carriers = df_carriers.select(
    "carrier_id",
    "carrier_name",
    "transport_mode",
    "contract_start",
    "contract_end",
    "is_active",
    "active_valid",
    "Acquired_By"
)

dim_carriers = add_surrogate_key(
    dim_carriers, "carrier_id", "carrier_key"
)


# 3. Route dimension
dim_routes = df_routes.select(
    "route_id",
    "origin_city",
    "destination_city",
    "origin_state",
    "destination_state",
    "distance_miles",
    "estimated_transit_days",
    "lane_type",
    "is_active_valid"
)

dim_routes = add_surrogate_key(
    dim_routes, "route_id", "route_key"
)


# 4. Lane mapping dimension
dim_lane_mapping = df_lane.select(
    "lane_id",
    "route_id",
    "lane_code",
    "region",
    "avg_freight_rate",
    "effective_date",
    "expiry_date",
    "last_updated_by",
    "file_version"
)

dim_lane_mapping = add_surrogate_key(
    dim_lane_mapping, "lane_id", "lane_key"
)


# 5. Carrier SLA dimension
dim_carrier_sla = df_sla.select(
    "sla_id",
    "carrier_id",
    "max_delay_days",
    "damage_rate_threshold",
    "penalty_per_breach_usd",
    "managed_by",
    "review_frequency",
    "on_time_threshold_pct"
)

dim_carrier_sla = add_surrogate_key(
    dim_carrier_sla, "sla_id", "sla_key"
)


# 6. Fuel surcharge dimension
# Current Silver schema does not contain fuel_surcharge_pct
# or applied_to_modes. We will restore them before using
# this dimension for shipment matching.

dim_fuel_surcharge = df_fuel.select(
    "period_month",
    "diesel_price_usd",
    "effective_from",
    "effective_to",
    "year"
)

dim_fuel_surcharge = add_surrogate_key(
    dim_fuel_surcharge, "period_month", "fuel_surcharge_key"
)


# 7. Date dimension
# Include shipment, estimated delivery and actual delivery dates.

all_dates = (
    df_shipments.select(F.col("shipment_date").alias("date_value"))
    .union(df_shipments.select(F.col("estimated_delivery").alias("date_value")))
    .union(df_shipments.select(F.col("actual_delivery").alias("date_value")))
    .filter(F.col("date_value").isNotNull())
)

date_range = all_dates.agg(
    F.min("date_value").alias("min_date"),
    F.max("date_value").alias("max_date")
).first()

min_date = str(date_range["min_date"])
max_date = str(date_range["max_date"])

dim_date = spark.sql(f"""
    SELECT explode(
        sequence(
            DATE '{min_date}',
            DATE '{max_date}',
            INTERVAL 1 DAY
        )
    ) AS full_date
""")

dim_date = (
    dim_date
    .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("integer"))
    .withColumn("day", F.dayofmonth("full_date"))
    .withColumn("month", F.month("full_date"))
    .withColumn("month_name", F.date_format("full_date", "MMMM"))
    .withColumn("quarter", F.quarter("full_date"))
    .withColumn("year", F.year("full_date"))
    .withColumn("weekday", F.date_format("full_date", "EEEE"))
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


gold_dimensions = {
    "dim_customers": dim_customers,
    "dim_carriers": dim_carriers,
    "dim_routes": dim_routes,
    "dim_date": dim_date,
    "dim_lane_mapping": dim_lane_mapping,
    "dim_carrier_sla": dim_carrier_sla,
    "dim_fuel_surcharge": dim_fuel_surcharge
}

for table_name, dataframe in gold_dimensions.items():

    dataframe.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(f"Opex_Gold.{table_name}")

    print(table_name, "created:", dataframe.count(), "rows")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


for table_name in gold_dimensions.keys():

    df = spark.read.table(f"Opex_Gold.{table_name}")

    print("\nTable:", table_name)
    print("Rows:", df.count())
    df.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

gold_key_checks = [
    ("Opex_Gold.dim_customers", "customer_key"),
    ("Opex_Gold.dim_carriers", "carrier_key"),
    ("Opex_Gold.dim_routes", "route_key"),
    ("Opex_Gold.dim_date", "date_key"),
    ("Opex_Gold.dim_lane_mapping", "lane_key"),
    ("Opex_Gold.dim_carrier_sla", "sla_key"),
    ("Opex_Gold.dim_fuel_surcharge", "fuel_surcharge_key")
]

for table_name, key_column in gold_key_checks:

    df = spark.read.table(table_name)

    null_count = df.filter(
        F.col(key_column).isNull()
    ).count()

    duplicate_count = (
        df.groupBy(key_column)
          .count()
          .filter(F.col("count") > 1)
          .count()
    )

    print(
        table_name,
        "| Null keys:", null_count,
        "| Duplicate keys:", duplicate_count
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

# Check multiple lanes per route
df_lane = spark.read.table("Opex_Gold.dim_lane_mapping")

duplicate_routes = (
    df_lane.groupBy("route_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Routes having multiple lane mappings:")
duplicate_routes.show(truncate=False)


# Check multiple SLA records per carrier
df_sla = spark.read.table("Opex_Gold.dim_carrier_sla")

duplicate_carriers = (
    df_sla.groupBy("carrier_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Carriers having multiple SLA records:")
duplicate_carriers.show(truncate=False)


# Check total duplicate groups
print("Multiple lane mappings:", duplicate_routes.count())
print("Multiple SLA records:", duplicate_carriers.count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


df_fuel_bronze = spark.read.table(
    "Opex_Bronze.fuel_surcharge_rates"
)

print("Bronze Fuel Schema:")
df_fuel_bronze.printSchema()

print("Total records:", df_fuel_bronze.count())

display(df_fuel_bronze)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Step 1: Read Bronze fuel table
df_fuel_bronze = spark.read.table(
    "Opex_Bronze.fuel_surcharge_rates"
)

# Step 2: Select existing columns only
dim_fuel_surcharge = df_fuel_bronze.select(
    "period_month",
    "fuel_surcharge_pct",
    "diesel_price_usd",
    "effective_from",
    "effective_to",
    "applied_to_modes",
    "rate_source"
)

# Step 3: Clean string columns
for column_name, data_type in dim_fuel_surcharge.dtypes:
    if data_type == "string":
        dim_fuel_surcharge = dim_fuel_surcharge.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )

# Step 4: Derive year from period_month
dim_fuel_surcharge = dim_fuel_surcharge.withColumn(
    "year",
    F.year(F.col("period_month"))
)

# Step 5: Generate surrogate key
window_spec = Window.orderBy(
    "period_month",
    "applied_to_modes",
    "effective_from",
    "effective_to",
    "diesel_price_usd",
    "fuel_surcharge_pct"
)

dim_fuel_surcharge = dim_fuel_surcharge.withColumn(
    "fuel_surcharge_key",
    F.row_number().over(window_spec)
)

# Step 6: Save Gold dimension
dim_fuel_surcharge.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.dim_fuel_surcharge")

# Step 7: Validate
print("Fuel dimension count:", dim_fuel_surcharge.count())

dim_fuel_surcharge.printSchema()

display(dim_fuel_surcharge)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


df_fuel_gold = spark.read.table(
    "Opex_Gold.dim_fuel_surcharge"
)

print("Available transport modes:")

display(
    df_fuel_gold
    .select("applied_to_modes")
    .distinct()
    .orderBy("applied_to_modes")
)

print("Fuel surcharge records by mode:")

display(
    df_fuel_gold
    .groupBy("applied_to_modes")
    .count()
    .orderBy("applied_to_modes")
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    spark.read.table("Opex_Gold.dim_carriers")
    .select("transport_mode")
    .distinct()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


df_fuel_gold = spark.read.table(
    "Opex_Gold.dim_fuel_surcharge"
)

df_carriers_gold = spark.read.table(
    "Opex_Gold.dim_carriers"
)

print("Fuel surcharge modes:")
display(
    df_fuel_gold
    .select("applied_to_modes")
    .distinct()
)

print("Carrier transport modes:")
display(
    df_carriers_gold
    .select("transport_mode")
    .distinct()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

# Read fuel dimension
df_fuel = spark.read.table(
    "Opex_Gold.dim_fuel_surcharge"
)

# Split comma-separated modes into individual rows
bridge_fuel_surcharge_mode = (
    df_fuel
    .select(
        "fuel_surcharge_key",
        F.explode(
            F.split(F.col("applied_to_modes"), ",")
        ).alias("transport_mode")
    )
    .withColumn(
        "transport_mode",
        F.trim(F.col("transport_mode"))
    )
    .filter(F.col("transport_mode") != "")
    .dropDuplicates([
        "fuel_surcharge_key",
        "transport_mode"
    ])
)

# Save bridge table
bridge_fuel_surcharge_mode.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.bridge_fuel_surcharge_mode")

print("Bridge table count:", bridge_fuel_surcharge_mode.count())

display(
    bridge_fuel_surcharge_mode.orderBy(
        "fuel_surcharge_key",
        "transport_mode"
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

df_bridge = spark.read.table(
    "Opex_Gold.bridge_fuel_surcharge_mode"
)

df_fuel = spark.read.table(
    "Opex_Gold.dim_fuel_surcharge"
)

df_rates = (
    df_bridge.alias("b")
    .join(
        df_fuel.alias("f"),
        F.col("b.fuel_surcharge_key") ==
        F.col("f.fuel_surcharge_key")
    )
    .select(
        F.col("b.transport_mode"),
        F.col("f.fuel_surcharge_key"),
        F.col("f.effective_from"),
        F.col("f.effective_to")
    )
)

a = df_rates.alias("a")
b = df_rates.alias("b")

overlaps = a.join(
    b,
    (
        (F.col("a.transport_mode") == F.col("b.transport_mode")) &
        (F.col("a.fuel_surcharge_key") != F.col("b.fuel_surcharge_key")) &
        (F.col("a.effective_from") <= F.col("b.effective_to")) &
        (F.col("b.effective_from") <= F.col("a.effective_to"))
    ),
    "inner"
)

print("Overlapping fuel rate pairs:", overlaps.count())
display(overlaps)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

df_bridge = spark.read.table(
    "Opex_Gold.bridge_fuel_surcharge_mode"
)

df_fuel = spark.read.table(
    "Opex_Gold.dim_fuel_surcharge"
)

# Join bridge and fuel dimension
df_rates = (
    df_bridge.alias("b")
    .join(
        df_fuel.alias("f"),
        F.col("b.fuel_surcharge_key") ==
        F.col("f.fuel_surcharge_key"),
        "inner"
    )
    .select(
        F.col("b.transport_mode").alias("mode_a"),
        F.col("f.fuel_surcharge_key").alias("key_a"),
        F.col("f.effective_from").alias("start_a"),
        F.col("f.effective_to").alias("end_a")
    )
)

# Self join to identify overlapping periods
a = df_rates.alias("a")
b = df_rates.alias("b")

overlaps = (
    a.join(
        b,
        (
            (F.col("a.mode_a") == F.col("b.mode_a")) &
            (F.col("a.key_a") < F.col("b.key_a")) &
            (F.col("a.start_a") <= F.col("b.end_a")) &
            (F.col("b.start_a") <= F.col("a.end_a"))
        ),
        "inner"
    )
    .select(
        F.col("a.mode_a").alias("transport_mode"),
        F.col("a.key_a").alias("first_fuel_key"),
        F.col("b.key_a").alias("second_fuel_key"),
        F.col("a.start_a").alias("first_start"),
        F.col("a.end_a").alias("first_end"),
        F.col("b.start_a").alias("second_start"),
        F.col("b.end_a").alias("second_end")
    )
)

print("Overlapping fuel rate pairs:", overlaps.count())

display(overlaps)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

df_fuel = spark.read.table("Opex_Gold.dim_fuel_surcharge")
df_bridge = spark.read.table("Opex_Gold.bridge_fuel_surcharge_mode")

fuel_rates = (
    df_bridge.alias("b")
    .join(
        df_fuel.alias("f"),
        F.col("b.fuel_surcharge_key") ==
        F.col("f.fuel_surcharge_key"),
        "inner"
    )
    .select(
        F.col("b.transport_mode").alias("fuel_mode"),
        F.col("f.fuel_surcharge_key"),
        F.col("f.fuel_surcharge_pct"),
        F.col("f.effective_from"),
        F.col("f.effective_to")
    )
)

print("Fuel rate matching records:", fuel_rates.count())
display(fuel_rates)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

# Read Silver shipments
s = spark.read.table("Opex_Silver.shipments").alias("s")

# Read Gold dimensions
c = spark.read.table("Opex_Gold.dim_customers").alias("c")
ca = spark.read.table("Opex_Gold.dim_carriers").alias("ca")
r = spark.read.table("Opex_Gold.dim_routes").alias("r")
l = spark.read.table("Opex_Gold.dim_lane_mapping").alias("l")
sla = spark.read.table("Opex_Gold.dim_carrier_sla").alias("sla")

# Date dimension - three roles
sd = spark.read.table("Opex_Gold.dim_date").alias("sd")
ed = spark.read.table("Opex_Gold.dim_date").alias("ed")
ad = spark.read.table("Opex_Gold.dim_date").alias("ad")

# Fuel matching data
fr = fuel_rates.alias("fr")

# Open-ended date handling
last_date = F.lit("9999-12-31").cast("date")

# Build fact table
df_fact_shipments = (
    s

    # Customer
    .join(
        c,
        F.col("s.customer_id") == F.col("c.customer_id"),
        "left"
    )

    # Carrier
    .join(
        ca,
        F.col("s.carrier_id") == F.col("ca.carrier_id"),
        "left"
    )

    # Route
    .join(
        r,
        F.col("s.route_id") == F.col("r.route_id"),
        "left"
    )

    # Lane mapping: route and effective shipment date
    .join(
        l,
        (
            (F.col("s.route_id") == F.col("l.route_id")) &
            (F.col("s.shipment_date") >= F.col("l.effective_date")) &
            (
                F.col("s.shipment_date") <=
                F.coalesce(F.col("l.expiry_date"), last_date)
            )
        ),
        "left"
    )

    # Carrier SLA
    .join(
        sla,
        F.col("s.carrier_id") == F.col("sla.carrier_id"),
        "left"
    )

    # Shipment date key
    .join(
        sd,
        F.col("s.shipment_date") == F.col("sd.full_date"),
        "left"
    )

    # Estimated delivery date key
    .join(
        ed,
        F.col("s.estimated_delivery") == F.col("ed.full_date"),
        "left"
    )

    # Actual delivery date key
    .join(
        ad,
        F.col("s.actual_delivery") == F.col("ad.full_date"),
        "left"
    )

    # Fuel surcharge: transport mode and effective shipment date
    .join(
        fr,
        (
            (F.col("ca.transport_mode") == F.col("fr.fuel_mode")) &
            (F.col("s.shipment_date") >= F.col("fr.effective_from")) &
            (
                F.col("s.shipment_date") <=
                F.coalesce(F.col("fr.effective_to"), last_date)
            )
        ),
        "left"
    )

    # Select shipment details and foreign keys
    .select(
        "s.*",

        F.col("c.customer_key"),
        F.col("ca.carrier_key"),
        F.col("r.route_key"),
        F.col("sd.date_key").alias("shipment_date_key"),
        F.col("ed.date_key").alias("estimated_delivery_date_key"),
        F.col("ad.date_key").alias("actual_delivery_date_key"),
        F.col("l.lane_key"),
        F.col("sla.sla_key"),
        F.col("fr.fuel_surcharge_key")
    )

    # Delivery performance metrics
    .withColumn(
        "delay_days",
        F.when(
            F.col("actual_delivery").isNotNull() &
            F.col("estimated_delivery").isNotNull(),
            F.datediff(
                F.col("actual_delivery"),
                F.col("estimated_delivery")
            )
        )
    )

    .withColumn(
        "is_delayed",
        F.when(
            F.col("actual_delivery").isNull() |
            F.col("estimated_delivery").isNull(),
            F.lit(None).cast("boolean")
        ).otherwise(
            F.col("actual_delivery") > F.col("estimated_delivery")
        )
    )
)

# Validate fact table
source_count = spark.read.table(
    "Opex_Silver.shipments"
).count()

fact_count = df_fact_shipments.count()

distinct_shipments = df_fact_shipments.select(
    "shipment_id"
).distinct().count()

print("Source shipment count:", source_count)
print("Fact shipment count:", fact_count)
print("Unique shipment IDs:", distinct_shipments)

if source_count != fact_count:
    raise ValueError("Shipment count mismatch. Do not save the fact table.")

if fact_count != distinct_shipments:
    raise ValueError("Duplicate shipment IDs found. Do not save the fact table.")

# Save Gold fact table
df_fact_shipments.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.fact_shipments")

print("Fact shipments table created successfully!")

display(df_fact_shipments.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


ey"
]

# Count null foreign keys
null_checks = df_fact.agg(
    *[
        F.sum(from pyspark.sql import functions as F

df_fact = spark.read.table("Opex_Gold.fact_shipments")

foreign_keys = [
    "customer_key",
    "carrier_key",
    "route_key",
    "shipment_date_key",
    "lane_key",
    "sla_key",
    "fuel_surcharge_k
            F.when(F.col(key).isNull(), 1).otherwise(0)
        ).alias(key)
        for key in foreign_keys
    ]
)

print("Null foreign key counts:")
display(null_checks)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

df_shipments = spark.read.table("Opex_Silver.shipments")
df_customers = spark.read.table("Opex_Gold.dim_customers")

print("Shipment customer IDs:")
display(df_shipments.select("customer_id").distinct().limit(10))

print("Dimension customer IDs:")
display(df_customers.select("customer_id").distinct().limit(10))

# Check unmatched customer IDs
unmatched_customers = (
    df_shipments.select("customer_id").distinct()
    .join(
        df_customers.select("customer_id").distinct(),
        on="customer_id",
        how="left_anti"
    )
)

print("Unmatched customer IDs:", unmatched_customers.count())
display(unmatched_customers)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fact = spark.read.table("Opex_Gold.fact_shipments")

display(
    df_fact.filter(F.col("lane_key").isNull())
    .select("shipment_id", "route_id", "shipment_date")
    .limit(20)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fact = spark.read.table("Opex_Gold.fact_shipments")
df_lane = spark.read.table("Opex_Gold.dim_lane_mapping")

unmatched_lane = (
    df_fact.filter(F.col("lane_key").isNull())
    .select("shipment_id", "route_id", "shipment_date")
    .join(
        df_lane,
        on="route_id",
        how="left"
    )
    .select(
        "shipment_id",
        "route_id",
        "shipment_date",
        "lane_id",
        "effective_date",
        "expiry_date"
    )
    .orderBy("shipment_date")
)

display(unmatched_lane.limit(30))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_lane = spark.read.table("Opex_Silver.lane_mapping")

display(
    df_lane.select(
        "lane_id",
        "route_id",
        "effective_date",
        "expiry_date"
    ).orderBy("route_id")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_lane = spark.read.table("Opex_Silver.lane_mapping")

df_lane_updated = df_lane.withColumn(
    "expiry_date",
    F.lit("2026-12-31").cast("date")
)

df_lane_updated.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.lane_mapping")

print("Lane mapping expiry dates updated successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.window import Window

df_lane = spark.read.table("Opex_Silver.lane_mapping")

window_spec = Window.orderBy("lane_id")

dim_lane = df_lane.withColumn(
    "lane_key",
    F.row_number().over(window_spec)
)

dim_lane.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.dim_lane_mapping")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_lane_check = spark.read.table("Opex_Gold.dim_lane_mapping")

display(
    df_lane_check.select(
        "lane_id",
        "route_id",
        "effective_date",
        "expiry_date",
        "lane_key"
    ).orderBy("route_id")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_customers_bronze = spark.read.table("Opex_Bronze.customers")

display(
    df_customers_bronze.select("customer_id").limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_customers = spark.read.table("Opex_Bronze.customers")

df_customers_silver = (
    df_customers
    .dropDuplicates(["customer_id"])
    .select(
        F.trim("customer_id").alias("customer_id"),
        F.trim("customer_name").alias("customer_name"),
        F.trim("contact_name").alias("contact_name"),
        F.trim("contact_email").alias("contact_email"),
        F.trim("contact_phone").alias("contact_phone"),
        F.trim("city").alias("customer_city"),
        F.trim("state").alias("customer_state"),
        F.trim("sector").alias("sector"),
        F.trim("account_tier").alias("account_tier"),
        F.lit("****").alias("credit_limit"),
        F.to_date("join_date").alias("join_date"),
        F.upper(F.trim("is_active")).alias("is_active")
    )
    .withColumn(
        "active_valid",
        F.when(F.col("is_active") == "Y", True)
         .when(F.col("is_active") == "N", False)
         .otherwise(None)
    )
)

df_customers_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Silver.customers")

print("Silver customers rebuilt successfully")
print("Total rows:", df_customers_silver.count())

display(
    df_customers_silver.select(
        "customer_id", "customer_name", "customer_city", "active_valid"
    ).limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.window import Window

df_customers = spark.read.table("Opex_Silver.customers")

window_spec = Window.orderBy("customer_id")

dim_customers = (
    df_customers
    .select(
        "customer_id",
        "customer_name",
        "contact_name",
        "customer_city",
        "customer_state",
        "sector",
        "account_tier",
        "join_date",
        "active_valid"
    )
    .withColumn(
        "customer_key",
        F.row_number().over(window_spec)
    )
)

dim_customers.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.dim_customers")

print("Gold customer dimension rebuilt successfully")
print("Total rows:", dim_customers.count())

display(dim_customers.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_dim = spark.read.table("Opex_Gold.dim_customers")

df_dim.select(
    F.count("*").alias("total_rows"),
    F.countDistinct("customer_id").alias("unique_customers"),
    F.sum(F.when(F.col("customer_id").isNull(), 1).otherwise(0))
     .alias("null_customer_ids"),
    F.sum(F.when(F.col("customer_key").isNull(), 1).otherwise(0))
     .alias("null_customer_keys")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_shipments = spark.read.table("Opex_Silver.shipments")
df_customers = spark.read.table("Opex_Gold.dim_customers")

unmatched_customers = (
    df_shipments.select("customer_id").distinct()
    .join(
        df_customers.select("customer_id").distinct(),
        on="customer_id",
        how="left_anti"
    )
)

print("Unmatched customer IDs:", unmatched_customers.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fact = spark.read.table("Opex_Gold.fact_shipments")

foreign_keys = [
    "customer_key",
    "carrier_key",
    "route_key",
    "shipment_date_key",
    "estimated_delivery_date_key",
    "actual_delivery_date_key",
    "lane_key",
    "sla_key",
    "fuel_surcharge_key"
]

null_checks = df_fact.agg(
    *[
        F.sum(
            F.when(F.col(key).isNull(), 1).otherwise(0)
        ).alias(key)
        for key in foreign_keys
    ]
)

print("Null foreign key counts:")
display(null_checks)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fact = spark.read.table("Opex_Gold.fact_shipments")

df_fact.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

# --------------------------------------------------
# 1. Read source shipments and Gold dimensions
# --------------------------------------------------

df_shipments = spark.read.table("Opex_Silver.shipments")

df_customers = spark.read.table("Opex_Gold.dim_customers")
df_carriers = spark.read.table("Opex_Gold.dim_carriers")
df_routes = spark.read.table("Opex_Gold.dim_routes")
df_dates = spark.read.table("Opex_Gold.dim_date")
df_lanes = spark.read.table("Opex_Gold.dim_lane_mapping")
df_sla = spark.read.table("Opex_Gold.dim_carrier_sla")
df_fuel = spark.read.table("Opex_Gold.dim_fuel_surcharge")
df_bridge = spark.read.table("Opex_Gold.bridge_fuel_surcharge_mode")


# --------------------------------------------------
# 2. Prepare fuel rates using the bridge table
# --------------------------------------------------

fuel_rates = (
    df_bridge.alias("b")
    .join(
        df_fuel.alias("f"),
        F.col("b.fuel_surcharge_key") ==
        F.col("f.fuel_surcharge_key"),
        "inner"
    )
    .select(
        F.col("b.transport_mode").alias("fuel_mode"),
        F.col("f.fuel_surcharge_key"),
        F.col("f.effective_from"),
        F.col("f.effective_to")
    )
)


# --------------------------------------------------
# 3. Join shipments with all dimensions
# --------------------------------------------------

fact = (
    df_shipments.alias("s")

    # Customer dimension
    .join(
        df_customers.alias("c"),
        F.col("s.customer_id") == F.col("c.customer_id"),
        "left"
    )

    # Carrier dimension
    .join(
        df_carriers.alias("ca"),
        F.col("s.carrier_id") == F.col("ca.carrier_id"),
        "left"
    )

    # Route dimension
    .join(
        df_routes.alias("r"),
        F.col("s.route_id") == F.col("r.route_id"),
        "left"
    )

    # Lane mapping: route and shipment date
    .join(
        df_lanes.alias("l"),
        (
            (F.col("s.route_id") == F.col("l.route_id")) &
            (F.col("s.shipment_date") >= F.col("l.effective_date")) &
            (
                F.col("s.shipment_date") <=
                F.coalesce(
                    F.col("l.expiry_date"),
                    F.lit("9999-12-31").cast("date")
                )
            )
        ),
        "left"
    )

    # Carrier SLA
    .join(
        df_sla.alias("sl"),
        F.col("s.carrier_id") == F.col("sl.carrier_id"),
        "left"
    )

    # Shipment date
    .join(
        df_dates.alias("ds"),
        F.col("s.shipment_date") == F.col("ds.full_date"),
        "left"
    )

    # Estimated delivery date
    .join(
        df_dates.alias("de"),
        F.col("s.estimated_delivery") == F.col("de.full_date"),
        "left"
    )

    # Actual delivery date
    .join(
        df_dates.alias("da"),
        F.col("s.actual_delivery") == F.col("da.full_date"),
        "left"
    )

    # Fuel surcharge: carrier mode and shipment date
    .join(
        fuel_rates.alias("fu"),
        (
            (F.col("ca.transport_mode") == F.col("fu.fuel_mode")) &
            (F.col("s.shipment_date") >= F.col("fu.effective_from")) &
            (
                F.col("s.shipment_date") <=
                F.coalesce(
                    F.col("fu.effective_to"),
                    F.lit("9999-12-31").cast("date")
                )
            )
        ),
        "left"
    )
)


# --------------------------------------------------
# 4. Select shipment columns and foreign keys
# --------------------------------------------------

df_fact = fact.select(
    "s.*",

    F.col("c.customer_key").alias("customer_key"),
    F.col("ca.carrier_key").alias("carrier_key"),
    F.col("r.route_key").alias("route_key"),

    F.col("ds.date_key").alias("shipment_date_key"),
    F.col("de.date_key").alias("estimated_delivery_date_key"),
    F.col("da.date_key").alias("actual_delivery_date_key"),

    F.col("l.lane_key").alias("lane_key"),
    F.col("sl.sla_key").alias("sla_key"),
    F.col("fu.fuel_surcharge_key").alias("fuel_surcharge_key"),

    # Actual delivery minus estimated delivery
    F.when(
        F.col("s.actual_delivery").isNotNull() &
        F.col("s.estimated_delivery").isNotNull(),
        F.datediff(
            F.col("s.actual_delivery"),
            F.col("s.estimated_delivery")
        )
    ).otherwise(None).alias("delay_days"),

    # True if actual delivery is later than estimated delivery
    F.when(
        F.col("s.actual_delivery").isNull() |
        F.col("s.estimated_delivery").isNull(),
        None
    ).otherwise(
        F.col("s.actual_delivery") >
        F.col("s.estimated_delivery")
    ).alias("is_delayed")
)


# --------------------------------------------------
# 5. Validate before saving
# --------------------------------------------------

source_count = df_shipments.count()
fact_count = df_fact.count()
unique_shipments = df_fact.select("shipment_id").distinct().count()

print("Source shipment count:", source_count)
print("Fact shipment count:", fact_count)
print("Unique shipment IDs:", unique_shipments)

if source_count != fact_count or fact_count != unique_shipments:
    raise Exception(
        "Validation failed: shipment rows were lost or duplicated. "
        "Fact table was not overwritten."
    )


# --------------------------------------------------
# 6. Save Gold fact table
# --------------------------------------------------

df_fact.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.fact_shipments")

print("Fact shipments table rebuilt successfully!")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fact = spark.read.table("Opex_Gold.fact_shipments")

foreign_keys = [
    "customer_key",
    "carrier_key",
    "route_key",
    "shipment_date_key",
    "estimated_delivery_date_key",
    "actual_delivery_date_key",
    "lane_key",
    "sla_key",
    "fuel_surcharge_key"
]

null_checks = df_fact.agg(
    *[
        F.sum(
            F.when(F.col(key).isNull(), 1).otherwise(0)
        ).alias(key)
        for key in foreign_keys
    ]
)

display(null_checks)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fact.groupBy("shipment_status").agg(
    F.count("*").alias("total_shipments"),
    F.sum(
        F.when(F.col("actual_delivery").isNull(), 1).otherwise(0)
    ).alias("missing_actual_delivery")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fact = spark.read.table("Opex_Gold.fact_shipments")
df_carriers = spark.read.table("Opex_Gold.dim_carriers")

fuel_check = (
    df_fact.alias("f")
    .join(
        df_carriers.alias("c"),
        F.col("f.carrier_key") == F.col("c.carrier_key"),
        "left"
    )
    .filter(F.col("f.fuel_surcharge_key").isNull())
    .groupBy("c.transport_mode")
    .count()
)

display(fuel_check)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fact = spark.read.table("Opex_Gold.fact_shipments")
df_carriers = spark.read.table("Opex_Gold.dim_carriers")

missing_fuel = (
    df_fact.alias("f")
    .join(
        df_carriers.alias("c"),
        F.col("f.carrier_key") == F.col("c.carrier_key"),
        "left"
    )
    .filter(
        F.col("f.fuel_surcharge_key").isNull() &
        F.col("c.transport_mode").isin("Road", "Rail")
    )
    .select(
        F.col("f.shipment_id"),
        F.col("f.shipment_date"),
        F.col("c.transport_mode")
    )
    .orderBy("shipment_date")
)

print("Missing Road/Rail fuel records:", missing_fuel.count())
display(missing_fuel)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fuel = spark.read.table("Opex_Gold.dim_fuel_surcharge")

display(
    df_fuel.select(
        "applied_to_modes",
        "effective_from",
        "effective_to",
        "fuel_surcharge_pct"
    ).orderBy("effective_from")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fact = spark.read.table("Opex_Gold.fact_shipments")
df_carriers = spark.read.table("Opex_Gold.dim_carriers")

missing_fuel = (
    df_fact.alias("f")
    .join(
        df_carriers.alias("c"),
        F.col("f.carrier_key") == F.col("c.carrier_key"),
        "left"
    )
    .filter(
        F.col("f.fuel_surcharge_key").isNull() &
        F.col("c.transport_mode").isin("Road", "Rail")
    )
)

display(
    missing_fuel
    .groupBy(
        F.year("f.shipment_date").alias("year"),
        F.month("f.shipment_date").alias("month"),
        F.col("c.transport_mode").alias("transport_mode")
    )
    .count()
    .orderBy("year", "month", "transport_mode")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fuel_bronze = spark.read.table(
    "Opex_Bronze.fuel_surcharge_rates"
)

display(
    df_fuel_bronze
    .filter(F.year("period_month") == 2025)
    .select(
        "period_month",
        "fuel_surcharge_pct",
        "diesel_price_usd",
        "effective_from",
        "effective_to",
        "applied_to_modes"
    )
    .orderBy("period_month")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(
    "2025 Bronze fuel records:",
    df_fuel_bronze.filter(
        F.year("period_month") == 2025
    ).count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fuel_2025 = spark.read.table(
    "Opex_logistics_project.Opex_Logistics_Lakehouse.dbo.fuel_surcharge_rates_2025"
)

print("2025 source record count:", df_fuel_2025.count())

df_fuel_2025.printSchema()

display(
    df_fuel_2025.orderBy("effective_from")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    df_fuel_2025.select(
        "period_month",
        "effective_from",
        "effective_to",
        "upload_timestamp",
        "applied_to_modes",
        "fuel_surcharge_pct"
    ).orderBy("period_month")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Read existing Bronze table
df_bronze = spark.read.table("Opex_Bronze.fuel_surcharge_rates")

# Read 2025 source data
df_2025 = spark.read.table(
    "Opex_logistics_project.Opex_Logistics_Lakehouse.dbo.fuel_surcharge_rates_2025"
)

# Convert source columns to match Bronze schema
df_2025_clean = df_2025.select(
    F.col("period_month").cast("timestamp"),
    F.col("fuel_surcharge_pct").cast("double"),
    F.col("diesel_price_usd").cast("double"),
    F.to_date("effective_from", "dd-MM-yyyy").alias("effective_from"),
    F.to_date("effective_to", "dd-MM-yyyy").alias("effective_to"),
    F.trim("applied_to_modes").alias("applied_to_modes"),
    F.col("rate_source").cast("string"),
    F.col("uploaded_by").cast("string"),
    F.to_timestamp(
        "upload_timestamp", "dd-MM-yyyy HH:mm"
    ).alias("upload_timestamp"),
    F.col("notes").cast("string")
)

# Keep the latest uploaded record for each monthly rate
window_spec = Window.partitionBy(
    "period_month",
    "applied_to_modes",
    "effective_from",
    "effective_to"
).orderBy(F.col("upload_timestamp").desc())

df_2025_dedup = (
    df_2025_clean
    .withColumn("row_num", F.row_number().over(window_spec))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

print("Original 2025 records:", df_2025.count())
print("Unique 2025 records:", df_2025_dedup.count())

# Combine existing Bronze data with 2025 records
df_combined = df_bronze.unionByName(df_2025_dedup)

# Remove any duplicate monthly rate records
window_all = Window.partitionBy(
    "period_month",
    "applied_to_modes",
    "effective_from",
    "effective_to"
).orderBy(F.col("upload_timestamp").desc())

df_final = (
    df_combined
    .withColumn("row_num", F.row_number().over(window_all))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# Save updated Bronze table
df_final.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Bronze.fuel_surcharge_rates")

print("Updated Bronze count:", df_final.count())

display(
    spark.read.table("Opex_Bronze.fuel_surcharge_rates")
    .filter(F.year("period_month") == 2025)
    .orderBy("period_month")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

df_fuel_bronze = spark.read.table(
    "Opex_Bronze.fuel_surcharge_rates"
)

dim_fuel_surcharge = df_fuel_bronze.select(
    "period_month",
    "fuel_surcharge_pct",
    "diesel_price_usd",
    "effective_from",
    "effective_to",
    "applied_to_modes",
    "rate_source"
)

dim_fuel_surcharge = dim_fuel_surcharge.withColumn(
    "year", F.year("period_month")
)

window_spec = Window.orderBy(
    "period_month",
    "applied_to_modes",
    "effective_from",
    "effective_to"
)

dim_fuel_surcharge = dim_fuel_surcharge.withColumn(
    "fuel_surcharge_key",
    F.row_number().over(window_spec)
)

dim_fuel_surcharge.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.dim_fuel_surcharge")

print("Gold fuel dimension count:", dim_fuel_surcharge.count())

display(
    dim_fuel_surcharge
    .groupBy("year")
    .count()
    .orderBy("year")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fuel = spark.read.table("Opex_Gold.dim_fuel_surcharge")

bridge_fuel_surcharge_mode = (
    df_fuel
    .select(
        "fuel_surcharge_key",
        F.explode(
            F.split(F.col("applied_to_modes"), ",")
        ).alias("transport_mode")
    )
    .withColumn("transport_mode", F.trim("transport_mode"))
    .filter(F.col("transport_mode") != "")
    .dropDuplicates(["fuel_surcharge_key", "transport_mode"])
)

bridge_fuel_surcharge_mode.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.bridge_fuel_surcharge_mode")

print(
    "Bridge table count:",
    bridge_fuel_surcharge_mode.count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fuel = spark.read.table("Opex_Gold.dim_fuel_surcharge")
df_bridge = spark.read.table("Opex_Gold.bridge_fuel_surcharge_mode")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fact = spark.read.table("Opex_Gold.fact_shipments")
df_carriers = spark.read.table("Opex_Gold.dim_carriers")

display(
    df_fact.alias("f")
    .join(
        df_carriers.alias("c"),
        F.col("f.carrier_key") == F.col("c.carrier_key"),
        "left"
    )
    .groupBy("c.transport_mode")
    .agg(
        F.count("*").alias("total_shipments"),
        F.sum(
            F.when(
                F.col("f.fuel_surcharge_key").isNull(), 1
            ).otherwise(0)
        ).alias("missing_fuel_key")
    )
    .orderBy("transport_mode")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fuel = spark.read.table("Opex_Gold.dim_fuel_surcharge")

display(
    df_fuel
    .filter(F.year("period_month") == 2025)
    .select(
        "fuel_surcharge_key",
        "period_month",
        "effective_from",
        "effective_to",
        "applied_to_modes"
    )
    .orderBy("period_month")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fact = spark.read.table("Opex_Gold.fact_shipments")
df_carriers = spark.read.table("Opex_Gold.dim_carriers")

missing_fuel = (
    df_fact.alias("f")
    .join(
        df_carriers.alias("c"),
        F.col("f.carrier_key") == F.col("c.carrier_key"),
        "left"
    )
    .filter(
        F.col("f.fuel_surcharge_key").isNull() &
        F.col("c.transport_mode").isin("Road", "Rail")
    )
)

display(
    missing_fuel
    .groupBy(
        F.year("f.shipment_date").alias("year"),
        F.month("f.shipment_date").alias("month"),
        F.col("c.transport_mode").alias("transport_mode")
    )
    .count()
    .orderBy("year", "month", "transport_mode")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_shipments = spark.read.table("Opex_Silver.shipments")
df_carriers = spark.read.table("Opex_Gold.dim_carriers")
df_fuel = spark.read.table("Opex_Gold.dim_fuel_surcharge")
df_bridge = spark.read.table("Opex_Gold.bridge_fuel_surcharge_mode")

# Expand fuel rates into individual transport modes
fuel_rates = (
    df_bridge.alias("b")
    .join(
        df_fuel.alias("f"),
        F.col("b.fuel_surcharge_key") ==
        F.col("f.fuel_surcharge_key"),
        "inner"
    )
    .select(
        F.col("b.transport_mode").alias("fuel_mode"),
        F.col("f.fuel_surcharge_key"),
        F.col("f.effective_from"),
        F.col("f.effective_to")
    )
)

# Test matching directly against Silver shipments
test_join = (
    df_shipments.alias("s")
    .join(
        df_carriers.alias("c"),
        F.col("s.carrier_id") == F.col("c.carrier_id"),
        "left"
    )
    .join(
        fuel_rates.alias("fu"),
        (F.col("c.transport_mode") == F.col("fu.fuel_mode")) &
        (F.col("s.shipment_date") >= F.col("fu.effective_from")) &
        (
            F.col("s.shipment_date") <=
            F.coalesce(
                F.col("fu.effective_to"),
                F.lit("9999-12-31").cast("date")
            )
        ),
        "left"
    )
)

display(
    test_join
    .groupBy(
        F.year("s.shipment_date").alias("year"),
        F.month("s.shipment_date").alias("month"),
        F.col("c.transport_mode").alias("transport_mode")
    )
    .agg(
        F.count("*").alias("total_shipments"),
        F.sum(
            F.when(
                F.col("fu.fuel_surcharge_key").isNull(), 1
            ).otherwise(0)
        ).alias("missing_fuel_key")
    )
    .orderBy("year", "month", "transport_mode")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# 1. Read source and Gold dimensions
df_shipments = spark.read.table("Opex_Silver.shipments")
df_customers = spark.read.table("Opex_Gold.dim_customers")
df_carriers = spark.read.table("Opex_Gold.dim_carriers")
df_routes = spark.read.table("Opex_Gold.dim_routes")
df_dates = spark.read.table("Opex_Gold.dim_date")
df_lanes = spark.read.table("Opex_Gold.dim_lane_mapping")
df_sla = spark.read.table("Opex_Gold.dim_carrier_sla")
df_fuel = spark.read.table("Opex_Gold.dim_fuel_surcharge")
df_bridge = spark.read.table("Opex_Gold.bridge_fuel_surcharge_mode")

# 2. Prepare fuel rates by transport mode
fuel_rates = (
    df_bridge.alias("b")
    .join(
        df_fuel.alias("f"),
        F.col("b.fuel_surcharge_key") ==
        F.col("f.fuel_surcharge_key"),
        "inner"
    )
    .select(
        F.col("b.transport_mode").alias("fuel_mode"),
        F.col("f.fuel_surcharge_key"),
        F.col("f.effective_from"),
        F.col("f.effective_to")
    )
)

# 3. Join all dimensions
fact = (
    df_shipments.alias("s")
    .join(
        df_customers.alias("c"),
        F.col("s.customer_id") == F.col("c.customer_id"),
        "left"
    )
    .join(
        df_carriers.alias("ca"),
        F.col("s.carrier_id") == F.col("ca.carrier_id"),
        "left"
    )
    .join(
        df_routes.alias("r"),
        F.col("s.route_id") == F.col("r.route_id"),
        "left"
    )
    .join(
        df_lanes.alias("l"),
        (F.col("s.route_id") == F.col("l.route_id")) &
        (F.col("s.shipment_date") >= F.col("l.effective_date")) &
        (
            F.col("s.shipment_date") <=
            F.coalesce(
                F.col("l.expiry_date"),
                F.lit("9999-12-31").cast("date")
            )
        ),
        "left"
    )
    .join(
        df_sla.alias("sl"),
        F.col("s.carrier_id") == F.col("sl.carrier_id"),
        "left"
    )
    .join(
        df_dates.alias("ds"),
        F.col("s.shipment_date") == F.col("ds.full_date"),
        "left"
    )
    .join(
        df_dates.alias("de"),
        F.col("s.estimated_delivery") == F.col("de.full_date"),
        "left"
    )
    .join(
        df_dates.alias("da"),
        F.col("s.actual_delivery") == F.col("da.full_date"),
        "left"
    )
    .join(
        fuel_rates.alias("fu"),
        (F.col("ca.transport_mode") == F.col("fu.fuel_mode")) &
        (F.col("s.shipment_date") >= F.col("fu.effective_from")) &
        (
            F.col("s.shipment_date") <=
            F.coalesce(
                F.col("fu.effective_to"),
                F.lit("9999-12-31").cast("date")
            )
        ),
        "left"
    )
)

# 4. Select fact columns and calculate measures
df_fact = fact.select(
    "s.*",
    F.col("c.customer_key").alias("customer_key"),
    F.col("ca.carrier_key").alias("carrier_key"),
    F.col("r.route_key").alias("route_key"),
    F.col("ds.date_key").alias("shipment_date_key"),
    F.col("de.date_key").alias("estimated_delivery_date_key"),
    F.col("da.date_key").alias("actual_delivery_date_key"),
    F.col("l.lane_key").alias("lane_key"),
    F.col("sl.sla_key").alias("sla_key"),
    F.col("fu.fuel_surcharge_key").alias("fuel_surcharge_key"),

    F.when(
        F.col("s.actual_delivery").isNotNull() &
        F.col("s.estimated_delivery").isNotNull(),
        F.datediff(
            F.col("s.actual_delivery"),
            F.col("s.estimated_delivery")
        )
    ).otherwise(None).alias("delay_days"),

    F.when(
        F.col("s.actual_delivery").isNull() |
        F.col("s.estimated_delivery").isNull(),
        None
    ).otherwise(
        F.col("s.actual_delivery") > F.col("s.estimated_delivery")
    ).alias("is_delayed")
)

# 5. Validate before saving
source_count = df_shipments.count()
fact_count = df_fact.count()
unique_count = df_fact.select("shipment_id").distinct().count()

print("Source count:", source_count)
print("Fact count:", fact_count)
print("Unique shipment IDs:", unique_count)

if source_count != fact_count or fact_count != unique_count:
    raise Exception("Fact validation failed. Table not saved.")

# 6. Save updated fact table
df_fact.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.fact_shipments")

print("Fact shipments rebuilt successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fact = spark.read.table("Opex_Gold.fact_shipments")
df_carriers = spark.read.table("Opex_Gold.dim_carriers")

display(
    df_fact.alias("f")
    .join(
        df_carriers.alias("c"),
        F.col("f.carrier_key") == F.col("c.carrier_key"),
        "left"
    )
    .groupBy("c.transport_mode")
    .agg(
        F.count("*").alias("total_shipments"),
        F.sum(
            F.when(
                F.col("f.fuel_surcharge_key").isNull(), 1
            ).otherwise(0)
        ).alias("missing_fuel_key")
    )
    .orderBy("transport_mode")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

gold_tables = [
    "dim_customers",
    "dim_carriers",
    "dim_routes",
    "dim_date",
    "dim_lane_mapping",
    "dim_carrier_sla",
    "dim_fuel_surcharge",
    "bridge_fuel_surcharge_mode",
    "fact_shipments"
]

# Check row counts
for table_name in gold_tables:
    df = spark.read.table(f"Opex_Gold.{table_name}")
    print(f"{table_name}: {df.count()} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

primary_keys = {
    "dim_customers": "customer_key",
    "dim_carriers": "carrier_key",
    "dim_routes": "route_key",
    "dim_date": "date_key",
    "dim_lane_mapping": "lane_key",
    "dim_carrier_sla": "sla_key",
    "dim_fuel_surcharge": "fuel_surcharge_key",
    "fact_shipments": "shipment_id"
}

for table_name, key in primary_keys.items():

    df = spark.read.table(f"Opex_Gold.{table_name}")

    total_rows = df.count()
    unique_keys = df.select(key).distinct().count()
    null_keys = df.filter(F.col(key).isNull()).count()

    print(
        table_name,
        "| Total:", total_rows,
        "| Unique:", unique_keys,
        "| Null:", null_keys
    )

    if total_rows != unique_keys or null_keys > 0:
        print("WARNING: Check primary key:", table_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_bridge = spark.read.table(
    "Opex_Gold.bridge_fuel_surcharge_mode"
)

print("Total rows:", df_bridge.count())

print(
    "Unique combinations:",
    df_bridge.select(
        "fuel_surcharge_key",
        "transport_mode"
    ).distinct().count()
)

print(
    "Null keys:",
    df_bridge.filter(
        F.col("fuel_surcharge_key").isNull() |
        F.col("transport_mode").isNull()
    ).count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
