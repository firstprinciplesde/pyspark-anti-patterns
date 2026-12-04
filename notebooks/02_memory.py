# Databricks notebook source
# MAGIC %md
# MAGIC # Memory and single tasks
# MAGIC Each way has its own cell. Open **See performance** under a cell for its query profile. The timing cell comes last.

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 4: pulling rows to the driver
# MAGIC One million rows here. On the full table this is how drivers run out of memory.

# COMMAND ----------

small = lambda: t("orders").where("order_id < 1000000").select("country", "amount")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: collect() and a Python loop

# COMMAND ----------

totals = {}
for row in small().collect():
    totals[row.country] = totals.get(row.country, 0) + row.amount
print(totals)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Still on the driver: toPandas()

# COMMAND ----------

small().toPandas().groupby("country")["amount"].sum()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: groupBy in Spark

# COMMAND ----------

df = small().groupBy("country").agg(F.sum("amount"))
df.explain()
df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Timing

# COMMAND ----------

def loop_on_driver():
    totals = {}
    for row in small().collect():
        totals[row.country] = totals.get(row.country, 0) + row.amount

def pandas_on_driver():
    small().toPandas().groupby("country")["amount"].sum()

compare("Mistake 4", {
    "wrong: collect() and a Python loop": loop_on_driver,
    "still on the driver: toPandas()": pandas_on_driver,
    "better: groupBy in Spark": lambda: small().groupBy("country").agg(F.sum("amount")),
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 5: a window with no partitionBy

# COMMAND ----------

everything = Window.orderBy("amount", "order_id")
per_day = Window.partitionBy("order_date").orderBy("amount", "order_id")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: one window over all rows

# COMMAND ----------

df = t("orders").withColumn("rank", F.row_number().over(everything))
df.explain()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: partitionBy a key

# COMMAND ----------

df = t("orders").withColumn("rank", F.row_number().over(per_day))
df.explain()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Timing

# COMMAND ----------

compare("Mistake 5", {
    "wrong: one window over all rows": lambda: t("orders").withColumn("rank", F.row_number().over(everything)),
    "better: partitionBy a key": lambda: t("orders").withColumn("rank", F.row_number().over(per_day)),
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 6: coalesce(1) to get one file

# COMMAND ----------

def heavy():
    h = F.concat_ws("-", "order_id", "amount", "country")
    for _ in range(4):
        h = F.sha2(h, 256)
    return t("orders").withColumn("hash", h)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: coalesce(1)

# COMMAND ----------

df = heavy().coalesce(1)
df.explain()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### One file, work stays parallel: repartition(1)

# COMMAND ----------

df = heavy().repartition(1)
df.explain()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Best: no single file

# COMMAND ----------

df = heavy()
df.explain()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Timing

# COMMAND ----------

compare("Mistake 6", {
    "wrong: coalesce(1)": lambda: heavy().coalesce(1),
    "one file, work stays parallel: repartition(1)": lambda: heavy().repartition(1),
    "best: no single file": heavy,
})
