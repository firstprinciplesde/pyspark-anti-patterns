# Databricks notebook source
# MAGIC %md
# MAGIC # Wrong results
# MAGIC Every cell here succeeds. Only the numbers are wrong.

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 7: union matches by position

# COMMAND ----------

first = t("orders").where("order_id < 1000")
late = t("orders_late")
for label, df in [("wrong: union", first.union(late)), ("better: unionByName", first.unionByName(late))]:
    print(label)
    df.agg(F.round(F.sum("amount")).alias("amount"), F.round(F.sum("tax")).alias("tax"),
           F.countDistinct("country").alias("countries")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 8: dropDuplicates to keep the latest row

# COMMAND ----------

changes = t("order_changes")
newest_first = changes.orderBy(F.col("version").desc())
latest = Window.partitionBy("order_id").orderBy(F.col("version").desc())

tries = {
    "wrong: dropDuplicates": changes.dropDuplicates(["order_id"]),
    "orderBy, then dropDuplicates": newest_first.dropDuplicates(["order_id"]),
    "same, with one repartition added": newest_first.repartition(16).dropDuplicates(["order_id"]),
    "better: row_number": changes.withColumn("n", F.row_number().over(latest)).where("n = 1"),
}
for label, df in tries.items():
    print(f"{label:<36} orders kept at an old version: {df.where('version < 2').count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 9: an overwrite that replaces the whole table

# COMMAND ----------

target = f"{SCHEMA}.orders_daily"
t("orders").where("order_id < 900000").write.mode("overwrite").saveAsTable(target)
one_day = t("orders").where("order_id < 900000 and order_date = '2026-01-05'")
before = spark.table(target).count()

one_day.write.mode("overwrite").saveAsTable(target)
print(f"before                      {before:>10,}")
print(f"wrong:  mode overwrite      {spark.table(target).count():>10,}")

version = spark.sql(f"DESCRIBE HISTORY {target}").agg(F.max("version")).first()[0] - 1
spark.sql(f"RESTORE TABLE {target} TO VERSION AS OF {version}")
print(f"after RESTORE               {spark.table(target).count():>10,}")

one_day.write.mode("overwrite").option("replaceWhere", "order_date = '2026-01-05'").saveAsTable(target)
print(f"better: replaceWhere        {spark.table(target).count():>10,}")
