# Databricks notebook source
# MAGIC %md
# MAGIC # Wrong results
# MAGIC Every cell here succeeds. Only the numbers are wrong.
# MAGIC Each way has its own cell, with its own query profile under **See performance**.

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 7: union matches by position

# COMMAND ----------

first = t("orders").where("order_id < 1000")
late = t("orders_late")

def check(df):
    df.where("order_id in (999, 1000)").show()
    df.agg(F.round(F.sum("amount")).alias("amount"), F.round(F.sum("tax")).alias("tax"),
           F.countDistinct("country").alias("countries")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: union

# COMMAND ----------

check(first.union(late))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: unionByName

# COMMAND ----------

check(first.unionByName(late))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 8: dropDuplicates to keep the latest row

# COMMAND ----------

changes = t("order_changes")
newest_first = changes.orderBy(F.col("version").desc())
latest = Window.partitionBy("order_id").orderBy(F.col("version").desc())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: dropDuplicates

# COMMAND ----------

df = changes.dropDuplicates(["order_id"])
print(f"orders kept at an old version: {df.where('version < 2').count():,}")
df.where('version < 2').show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ### orderBy, then dropDuplicates

# COMMAND ----------

df = newest_first.dropDuplicates(["order_id"])
print(f"orders kept at an old version: {df.where('version < 2').count():,}")
df.where('version < 2').show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Same, with one repartition added

# COMMAND ----------

df = newest_first.repartition(16).dropDuplicates(["order_id"])
print(f"orders kept at an old version: {df.where('version < 2').count():,}")
df.where('version < 2').show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: row_number

# COMMAND ----------

df = changes.withColumn("n", F.row_number().over(latest)).where("n = 1")
print(f"orders kept at an old version: {df.where('version < 2').count():,}")
df.where('version < 2').show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 9: an overwrite that replaces the whole table

# COMMAND ----------

target = f"{SCHEMA}.orders_daily"
t("orders").where("order_id < 900000").write.mode("overwrite").saveAsTable(target)
one_day = t("orders").where("order_id < 900000 and order_date = '2026-01-05'")
before = spark.table(target).count()
print(f"before {before:>10,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: mode overwrite

# COMMAND ----------

one_day.write.mode("overwrite").saveAsTable(target)
print(f"after overwrite {spark.table(target).count():>10,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get it back: RESTORE

# COMMAND ----------

version = spark.sql(f"DESCRIBE HISTORY {target}").agg(F.max("version")).first()[0] - 1
spark.sql(f"RESTORE TABLE {target} TO VERSION AS OF {version}")
print(f"after RESTORE {spark.table(target).count():>10,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: replaceWhere

# COMMAND ----------

one_day.write.mode("overwrite").option("replaceWhere", "order_date = '2026-01-05'").saveAsTable(target)
print(f"after replaceWhere {spark.table(target).count():>10,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### What the table history shows

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {target}").select("version", "operation", "operationParameters"))
