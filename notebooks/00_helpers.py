# Databricks notebook source
from pyspark.sql import functions as F, Window
import time, statistics

SCHEMA = "workspace.pyspark_anti_patterns"

def t(name):
    return spark.table(f"{SCHEMA}.{name}")

def noop(df):
    df.write.format("noop").mode("overwrite").save()

def run(work):
    out = work()
    if out is not None:
        noop(out)

def compare(title, variants, runs=3):
    for work in variants.values():
        run(work)
    rows = []
    for label, work in variants.items():
        seconds = []
        for _ in range(runs):
            start = time.perf_counter()
            run(work)
            seconds.append(time.perf_counter() - start)
        rows.append((label, round(statistics.median(seconds), 2)))
    slowest = rows[0][1]
    print(title)
    for label, s in rows:
        print(f"  {label:<44} {s:>8.2f} s   {slowest / s:>5.1f}x")
