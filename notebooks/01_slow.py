# Databricks notebook source
# MAGIC %md
# MAGIC # Slow code
# MAGIC Every pair runs three times after a warm-up. The number is the middle run.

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

compare("Mistake 1", {
    "wrong: Python UDF": lambda: t("orders").withColumn("size", size_udf("amount")),
    "pandas UDF": lambda: t("orders").withColumn("size", size_pandas("amount")),
    "better: built-in when()": lambda: t("orders").withColumn("size", builtin),
})

# COMMAND ----------

t("orders").withColumn("size", size_udf("amount")).explain()
t("orders").withColumn("size", builtin).explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 2: count and show left in the job

# COMMAND ----------

def report():
    return (t("orders").join(t("customers").dropDuplicates(["customer_id"]), "customer_id")
            .groupBy("country", "name").agg(F.sum("amount").alias("total")))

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

from pyspark.sql import Observation
seen = Observation("write")
report().observe(seen, F.count(F.lit(1)).alias("rows")).write.format("noop").mode("overwrite").save()
print("row count without an extra action:", seen.get["rows"])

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

for n in [100, 500]:
    compare(f"Mistake 3, {n} columns", {
        "wrong: withColumn in a loop": lambda: loop(n),
        "better: one select": lambda: one_select(n),
    })

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mistake 4: letting Spark guess the schema, and carrying columns you do not use

# COMMAND ----------

CSV = "/Volumes/workspace/pyspark_anti_patterns/files/orders_csv"
ddl = "order_id long, customer_id long, amount double, tax double, status string, country string, order_date date"

def total(df):
    return df.groupBy("country").agg(F.sum("amount"))

compare("Mistake 4, CSV", {
    "wrong: inferSchema": lambda: total(spark.read.option("header", True).option("inferSchema", True).csv(CSV)),
    "better: schema in code": lambda: total(spark.read.option("header", True).schema(ddl).csv(CSV)),
})

# COMMAND ----------

def save(df):
    df.write.mode("overwrite").saveAsTable(f"{SCHEMA}.tmp_columns")

compare("Mistake 4, columns", {
    "wrong: write every column": lambda: save(t("orders")),
    "better: write what is used": lambda: save(t("orders").select("order_id", "amount")),
})
