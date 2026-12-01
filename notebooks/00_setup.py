# Databricks notebook source
# MAGIC %md
# MAGIC # Mock data
# MAGIC Everything in this video runs on data made here. Change `rows` to make it bigger or smaller.

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

dbutils.widgets.text("rows", "10000000")
ROWS = int(dbutils.widgets.get("rows"))
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Orders: about 1 in 100 has no customer, 1 in 50 has no status

# COMMAND ----------

countries = F.array(*[F.lit(c) for c in ["CA", "US", "IN", "DE", "BR"]])
statuses = F.array(*[F.lit(s) for s in ["paid", "shipped", "cancelled"]])

orders = spark.range(ROWS).select(
    F.col("id").alias("order_id"),
    F.when(F.col("id") % 100 == 0, None).otherwise(F.col("id") % 100000).alias("customer_id"),
    F.round(F.rand(1) * 500, 2).alias("amount"),
    F.round(F.rand(2) * 50, 2).alias("tax"),
    F.when(F.col("id") % 50 == 0, None).otherwise(F.element_at(statuses, (F.col("id") % 3 + 1).cast("int"))).alias("status"),
    F.element_at(countries, (F.col("id") % 5 + 1).cast("int")).alias("country"),
    F.date_add(F.lit("2026-01-01"), (F.col("id") % 90).cast("int")).alias("order_date"),
)
orders.write.mode("overwrite").saveAsTable(f"{SCHEMA}.orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customers: 1,000 of them appear twice

# COMMAND ----------

customers = spark.range(100000).select(
    F.col("id").alias("customer_id"),
    F.concat(F.lit("customer_"), F.col("id")).alias("name"),
)
customers.unionByName(customers.where("customer_id < 1000")).write.mode("overwrite").saveAsTable(f"{SCHEMA}.customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## A late file with the same columns in a different order

# COMMAND ----------

(t("orders").where("order_id between 1000 and 1999")
    .select("order_id", "customer_id", "tax", "amount", "country", "status", "order_date")
    .write.mode("overwrite").saveAsTable(f"{SCHEMA}.orders_late"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Order changes: three versions of each order

# COMMAND ----------

changes = spark.range(300000).select(
    (F.col("id") % 100000).alias("order_id"),
    (F.col("id") / 100000).cast("int").alias("version"),
)
changes.repartition(8).write.mode("overwrite").saveAsTable(f"{SCHEMA}.order_changes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The same orders as CSV files

# COMMAND ----------

CSV = "/Volumes/workspace/pyspark_anti_patterns/files/orders_csv"
t("orders").where(f"order_id < {ROWS // 5}").write.mode("overwrite").option("header", True).csv(CSV)

# COMMAND ----------

for name in ["orders", "customers", "orders_late", "order_changes"]:
    print(f"{name:<16} {t(name).count():>12,} rows")
print("spark", spark.version)
