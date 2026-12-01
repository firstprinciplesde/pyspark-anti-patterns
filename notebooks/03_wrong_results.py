# Databricks notebook source
# MAGIC %md
# MAGIC # Wrong results
# MAGIC Every cell here succeeds. Only the numbers are wrong.

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 8: duplicate join keys

# COMMAND ----------

orders = t("orders").where("customer_id is not null")
right = orders.agg(F.round(F.sum("amount")).alias("v")).first().v
wrong = orders.join(t("customers"), "customer_id").agg(F.round(F.sum("amount")).alias("v")).first().v
fixed = orders.join(t("customers").dropDuplicates(["customer_id"]), "customer_id").agg(F.round(F.sum("amount")).alias("v")).first().v
print(f"true total      {right:>18,.0f}\nwrong, joined   {wrong:>18,.0f}\nbetter, deduped {fixed:>18,.0f}")
t("customers").groupBy("customer_id").count().where("count > 1").agg(F.count(F.lit(1)).alias("duplicated_keys")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 9: NULLs in filters and joins

# COMMAND ----------

o = t("orders")
print("all orders                      ", f"{o.count():,}")
print("cancelled                       ", f"{o.where(F.col('status') == 'cancelled').count():,}")
print("wrong:  status != 'cancelled'   ", f"{o.where(F.col('status') != 'cancelled').count():,}")
print("better: not eqNullSafe          ", f"{o.where(~F.col('status').eqNullSafe('cancelled')).count():,}")

# COMMAND ----------

a = spark.createDataFrame([(1, "x"), (None, "y")], "k int, left_value string")
b = spark.createDataFrame([(1, "p"), (None, "q")], "k int, right_value string")
print("wrong:  ==          ", a.join(b, a.k == b.k).count(), "row")
print("better: eqNullSafe  ", a.join(b, a.k.eqNullSafe(b.k)).count(), "rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 10: union matches by position

# COMMAND ----------

first = t("orders").where("order_id < 1000")
late = t("orders_late")
for label, df in [("wrong: union", first.union(late)), ("better: unionByName", first.unionByName(late))]:
    print(label)
    df.agg(F.round(F.sum("amount")).alias("amount"), F.round(F.sum("tax")).alias("tax"),
           F.countDistinct("country").alias("countries")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 11: dropDuplicates to keep the latest row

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
# MAGIC ## Mistake 12: an overwrite that replaces the whole table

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
