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

# PARAMETERS CELL ********************

year_table = [2025, 2026]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



year_table = [2025, 2026]

for year in year_table:

    source_table = f"shipments_{year}"

    print(f"Processing: {source_table}")

    spark.sql(f"""
        INSERT INTO dbo.shipments
        SELECT src.*
        FROM dbo.{source_table} src
        WHERE NOT EXISTS (
            SELECT 1
            FROM dbo.shipments tgt
            WHERE tgt.shipment_id = src.shipment_id
        )
    """)

    print(f"Incremental loading completed for {source_table}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
