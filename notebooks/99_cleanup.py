# Databricks notebook source
# MAGIC %md
# MAGIC # Clean up
# MAGIC Drops this video's schema, `workspace.pyspark_anti_patterns`, and nothing else. Run only when you are done.

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

catalog, name = SCHEMA.split(".")
existed = spark.catalog.databaseExists(SCHEMA)
spark.sql(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")

if spark.catalog.databaseExists(SCHEMA):
    raise Exception(f"{SCHEMA} is still there")
print(f"{SCHEMA}: " + ("dropped" if existed else "was already gone"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## What is left in the catalog
# MAGIC Other schemas belong to other work. Refresh the Catalog panel if the old one still shows.

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
