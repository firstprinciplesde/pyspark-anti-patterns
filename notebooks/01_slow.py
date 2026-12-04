# Databricks notebook source
# MAGIC %md
# MAGIC # Slow code
# MAGIC Each way has its own cell. Open **See performance** under a cell for its query profile. The timing cell comes last.
# MAGIC Timing cells warm up once, then take the middle of the runs.

# COMMAND ----------

# MAGIC %run ./00_helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 1: a Python UDF where a built-in exists

# COMMAND ----------

from pyspark.sql.functions import udf, pandas_udf
import pandas as pd

@udf("string")
def size_udf(amount):
    return "large" if amount > 250 else "small"

@pandas_udf("string")
def size_pandas(amount: pd.Series) -> pd.Series:
    return (amount > 250).map({True: "large", False: "small"})

builtin = F.when(F.col("amount") > 250, "large").otherwise("small")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: Python UDF

# COMMAND ----------

df = t("orders").withColumn("size", size_udf("amount"))
df.explain()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Middle: pandas UDF

# COMMAND ----------

df = t("orders").withColumn("size", size_pandas("amount"))
df.explain()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: built-in when()

# COMMAND ----------

df = t("orders").withColumn("size", builtin)
df.explain()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Timing

# COMMAND ----------

compare("Mistake 1", {
    "wrong: Python UDF": lambda: t("orders").withColumn("size", size_udf("amount")),
    "pandas UDF": lambda: t("orders").withColumn("size", size_pandas("amount")),
    "better: built-in when()": lambda: t("orders").withColumn("size", builtin),
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 2: count and show left in the job

# COMMAND ----------

def report():
    return (t("orders").where("customer_id is not null")
            .groupBy("customer_id").agg(F.sum("amount").alias("total")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: count, peek, count, then write
# MAGIC See performance lists one query per action.

# COMMAND ----------

df = report()
df.count()
df.limit(5).collect()
df.count()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: just write

# COMMAND ----------

df = report()
df.explain()
noop(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: the row count from the same run

# COMMAND ----------

from pyspark.sql import Observation
seen = Observation("write")
noop(report().observe(seen, F.count(F.lit(1)).alias("rows")))
print("row count without an extra action:", seen.get["rows"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Timing

# COMMAND ----------

def with_debug_actions():
    df = report()
    df.count()
    df.limit(5).collect()
    df.count()
    return df

compare("Mistake 2", {
    "wrong: count, take, count, then write": with_debug_actions,
    "better: just write": report,
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 3: withColumn in a loop

# COMMAND ----------

base = spark.range(1000)

def loop(n):
    df = base
    for i in range(n):
        df = df.withColumn(f"c{i}", F.col("id") + i)
    return df

def one_select(n):
    return base.select("*", *[(F.col("id") + i).alias(f"c{i}") for i in range(n)])

# COMMAND ----------

# MAGIC %md
# MAGIC ### The two plans, at 5 columns

# COMMAND ----------

loop(5).explain()
one_select(5).explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: loop, 100 columns

# COMMAND ----------

noop(loop(100))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: one select, 100 columns

# COMMAND ----------

noop(one_select(100))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wrong: loop, 500 columns
# MAGIC About 45 seconds.

# COMMAND ----------

start = time.perf_counter()
df = loop(500)
built = time.perf_counter()
noop(df)
print(f"building the DataFrame {built - start:6.1f} s")
print(f"running it             {time.perf_counter() - built:6.1f} s")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Better: one select, 500 columns

# COMMAND ----------

noop(one_select(500))
