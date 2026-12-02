# Databricks notebook source
# MAGIC %md
# MAGIC # Plans before and after
# MAGIC `explain()` for the wrong and the better version of each mistake. Read-only: nothing is written.

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

from pyspark.sql.functions import udf
import pandas as pd

@udf("string")
def size_udf(amount):
    return "large" if amount > 250 else "small"

def show(title, df):
    print("=" * 20, title)
    df.explain()

o = t("orders")
show("1 wrong: Python UDF", o.withColumn("size", size_udf("amount")))
show("1 better: built-in when", o.withColumn("size", F.when(F.col("amount") > 250, "large").otherwise("small")))

# COMMAND ----------

base = spark.range(1000)
loop = base
for i in range(5):
    loop = loop.withColumn(f"c{i}", F.col("id") + i)
show("3 wrong: withColumn in a loop (5 columns)", loop)
show("3 better: one select (5 columns)", base.select("*", *[(F.col("id") + i).alias(f"c{i}") for i in range(5)]))

# COMMAND ----------

small = o.where("order_id < 1000000").select("country", "amount")
show("4 better: groupBy in Spark", small.groupBy("country").agg(F.sum("amount")))

# COMMAND ----------

everything = Window.orderBy("amount", "order_id")
per_day = Window.partitionBy("order_date").orderBy("amount", "order_id")
show("5 wrong: one window over all rows", o.withColumn("rank", F.row_number().over(everything)))
show("5 better: partitionBy order_date", o.withColumn("rank", F.row_number().over(per_day)))

# COMMAND ----------

def heavy():
    h = F.concat_ws("-", "order_id", "amount", "country")
    for _ in range(4):
        h = F.sha2(h, 256)
    return o.withColumn("hash", h)
show("6 wrong: coalesce(1)", heavy().coalesce(1))
show("6 better: repartition(1)", heavy().repartition(1))
show("6 best: no single file", heavy())

# COMMAND ----------

first = o.where("order_id < 1000")
late = t("orders_late")
show("7 wrong: union", first.union(late))
show("7 better: unionByName", first.unionByName(late))

# COMMAND ----------

changes = t("order_changes")
latest = Window.partitionBy("order_id").orderBy(F.col("version").desc())
show("8 wrong: dropDuplicates", changes.orderBy(F.col("version").desc()).dropDuplicates(["order_id"]))
show("8 better: row_number", changes.withColumn("n", F.row_number().over(latest)).where("n = 1"))

# COMMAND ----------

print("=" * 20, "9 table history")
if spark.catalog.tableExists(f"{SCHEMA}.orders_daily"):
    spark.sql(f"DESCRIBE HISTORY {SCHEMA}.orders_daily").select("version", "operation", "operationParameters").show(10, truncate=120)
else:
    print("orders_daily does not exist yet: run 03_wrong_results first, then run this cell again")

# COMMAND ----------

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compact form: node names only

# COMMAND ----------

import io, re, contextlib

def compact(title, df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain()
    print("=" * 20, title)
    for line in buf.getvalue().splitlines():
        if "Photon Explanation" in line:
            break
        line = re.sub(r"#\d+L?", "", line)
        print(re.sub(r"(\[.*)", "", line)[:110] if "Scan" in line or "Project" in line else line[:110])

compact("6 better", heavy())
compact("7 better", first.unionByName(late))
compact("8 better", changes.withColumn("n", F.row_number().over(latest)).where("n = 1"))
