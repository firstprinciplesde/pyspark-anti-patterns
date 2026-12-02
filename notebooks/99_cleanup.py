# Databricks notebook source
# MAGIC %md
# MAGIC # Clean up
# MAGIC Drops the mock schema. Run only when you are done.

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

print(f"Dropping {SCHEMA} and everything in it")
spark.sql(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
