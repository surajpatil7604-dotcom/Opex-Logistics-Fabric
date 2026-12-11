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

# MAGIC %%sql
# MAGIC CREATE TABLE dbo.shipmentsContorlTable(
# MAGIC     TaskID Int NOT  NULL,
# MAGIC     SourceTableName varchar(255) NOT NULL,
# MAGIC     FilterQuery varchar(1000) NOT NULL ,
# MAGIC     DestinationTable varchar(255) NOT NULL,
# MAGIC     CopyEnable boolean 
# MAGIC )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC INSERT into dbo.shipmentsContorlTable(TaskID,SourceTableName,FilterQuery,DestinationTable,CopyEnable)
# MAGIC values
# MAGIC (1,'shipments',"select * from dbo.shipments where shipment_id BETWEEN 'SHP0000001' and 'SHP00001250'",'shipments',1),
# MAGIC (2,'shipments',"select * from dbo.shipments where shipment_id BETWEEN 'SHP00001251' and 'SHP00002500'",'shipments',1),
# MAGIC (3,'shipments',"select * from dbo.shipments where shipment_id BETWEEN 'SHP00002501' and 'SHP00003750'",'shipments',1),
# MAGIC (4,'shipments',"select * from dbo.shipments where shipment_id BETWEEN 'SHP00003751' and 'SHP00005000'",'shipments',1)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select * from dbo.shipmentsContorlTable

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
