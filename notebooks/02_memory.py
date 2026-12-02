# Databricks notebook source
# MAGIC %md
# MAGIC # Memory and single tasks

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 5: pulling rows to the driver
# MAGIC One million rows here. On the full table this is how drivers run out of memory.

# COMMAND ----------

small = lambda: t("orders").where("order_id < 1000000").select("country", "amount")

def loop_on_driver():
    totals = {}
    for row in small().collect():
        totals[row.country] = totals.get(row.country, 0) + row.amount

def pandas_on_driver():
    small().toPandas().groupby("country")["amount"].sum()

compare("Mistake 5", {
    "wrong: collect() and a Python loop": loop_on_driver,
    "still on the driver: toPandas()": pandas_on_driver,
    "better: groupBy in Spark": lambda: small().groupBy("country").agg(F.sum("amount")),
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 6: a window with no partitionBy

# COMMAND ----------

everything = Window.orderBy("amount", "order_id")
per_day = Window.partitionBy("order_date").orderBy("amount", "order_id")

compare("Mistake 6", {
    "wrong: one window over all rows": lambda: t("orders").withColumn("rank", F.row_number().over(everything)),
    "better: partitionBy a key": lambda: t("orders").withColumn("rank", F.row_number().over(per_day)),
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 7: coalesce(1) to get one file

# COMMAND ----------

def heavy():
    h = F.concat_ws("-", "order_id", "amount", "country")
    for _ in range(4):
        h = F.sha2(h, 256)
    return t("orders").withColumn("hash", h)

compare("Mistake 7", {
    "wrong: coalesce(1)": lambda: heavy().coalesce(1),
    "one file, work stays parallel: repartition(1)": lambda: heavy().repartition(1),
    "best: no single file": heavy,
})
