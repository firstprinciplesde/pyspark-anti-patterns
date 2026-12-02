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

CSV = "/Volumes/workspace/pyspark_anti_patterns/files/orders_csv"
ddl = "order_id long, customer_id long, amount double, tax double, status string, country string, order_date date"
show("4 wrong: inferSchema", spark.read.option("header", True).option("inferSchema", True).csv(CSV).groupBy("country").agg(F.sum("amount")))
show("4 better: schema in code", spark.read.option("header", True).schema(ddl).csv(CSV).groupBy("country").agg(F.sum("amount")))
show("4 wrong: every column", o)
show("4 better: only what is used", o.select("order_id", "amount"))

# COMMAND ----------

small = o.where("order_id < 1000000").select("country", "amount")
show("5 better: groupBy in Spark", small.groupBy("country").agg(F.sum("amount")))

# COMMAND ----------

everything = Window.orderBy("amount", "order_id")
per_day = Window.partitionBy("order_date").orderBy("amount", "order_id")
show("6 wrong: one window over all rows", o.withColumn("rank", F.row_number().over(everything)))
show("6 better: partitionBy order_date", o.withColumn("rank", F.row_number().over(per_day)))

# COMMAND ----------

def heavy():
    h = F.concat_ws("-", "order_id", "amount", "country")
    for _ in range(4):
        h = F.sha2(h, 256)
    return o.withColumn("hash", h)
show("7 wrong: coalesce(1)", heavy().coalesce(1))
show("7 wrong: repartition(1)", heavy().repartition(1))
show("7 better: normal write", heavy())

# COMMAND ----------

orders = o.where("customer_id is not null")
show("8 wrong: join, then sum", orders.join(t("customers"), "customer_id").agg(F.sum("amount")))
show("8 better: dedupe the small side first", orders.join(t("customers").dropDuplicates(["customer_id"]), "customer_id").agg(F.sum("amount")))

# COMMAND ----------

show("9 wrong: status != cancelled", o.where(F.col("status") != "cancelled"))
show("9 better: not eqNullSafe", o.where(~F.col("status").eqNullSafe("cancelled")))

# COMMAND ----------

first = o.where("order_id < 1000")
late = t("orders_late")
show("10 wrong: union", first.union(late))
show("10 better: unionByName", first.unionByName(late))

# COMMAND ----------

changes = t("order_changes")
latest = Window.partitionBy("order_id").orderBy(F.col("version").desc())
show("11 wrong: dropDuplicates", changes.orderBy(F.col("version").desc()).dropDuplicates(["order_id"]))
show("11 better: row_number", changes.withColumn("n", F.row_number().over(latest)).where("n = 1"))

# COMMAND ----------

print("=" * 20, "12 table history")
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

compact("7 better", heavy())
compact("10 better", first.unionByName(late))
compact("11 better", changes.withColumn("n", F.row_number().over(latest)).where("n = 1"))

# COMMAND ----------

compact("8 wrong", orders.join(t("customers"), "customer_id").agg(F.sum("amount")))
compact("8 better", orders.join(t("customers").dropDuplicates(["customer_id"]), "customer_id").agg(F.sum("amount")))
compact("4 wrong: write every column", o)
compact("4 better: write what is used", o.select("order_id", "amount"))
