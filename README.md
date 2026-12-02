<div align="center">

# PySpark Anti-Patterns

**12 PySpark mistakes that make a job slow, memory hungry or wrong, each run next to its fix on mock data.**

[Databricks Free Edition](https://signup.databricks.com/) · [Databricks 101 video](https://youtu.be/SelEvwHQQ2Y) · [10 platform anti-patterns video](https://youtu.be/7AuO5Wj-GOU)

Code for the First Principles Data Engineering video.

</div>

```mermaid
flowchart LR
  A["00_setup<br/>mock data"] --> B["01_slow<br/>mistakes 1 to 4"]
  A --> C["02_memory<br/>mistakes 5 to 7"]
  A --> D["03_wrong_results<br/>mistakes 8 to 12"]
```

## Try it

1. Sign up for [Databricks Free Edition](https://signup.databricks.com/).
2. In your workspace, create a **Git folder** with this repo's URL.
3. Open `notebooks/00_setup` and **Run all**. It makes 10 million mock orders (change the `rows` widget for less).
4. Run `01_slow`, `02_memory` and `03_wrong_results`.

Each timed pair prints like this:

```text
Mistake 1
  wrong: Python UDF                                2.61 s     1.0x
  pandas UDF                                       1.48 s     1.8x
  better: built-in when()                          0.37 s     7.1x
```

## Results

Free Edition serverless, Spark 4.2.0, 10 million orders. Seconds are the middle of 3 runs after a warm-up, seen across three runs. Yours will differ.

### Slow

| # | Mistake | Wrong | Better |
|---|---|---|---|
| 1 | Python UDF | 2.6 to 2.9 s | built-in `when()`: 0.4 to 0.5 s |
| 2 | `count` and peeks left in | 4.0 to 5.1 s | just write: 1.2 to 1.5 s |
| 3 | `withColumn` in a loop, 500 columns | 45 to 50 s | one `select`: 0.4 s |
| 4 | `inferSchema` on CSV | 2.0 to 2.2 s | schema in code: 1.0 s |
| 4 | writing every column | 3.3 to 3.5 s | only what is used: 2.1 s |

### Memory and single tasks

| # | Mistake | Wrong | Better |
|---|---|---|---|
| 5 | `collect()` and a Python loop (1M rows) | 7.0 to 7.4 s | `groupBy`: 0.6 s (`toPandas`: 1.0 s) |
| 6 | window with no `partitionBy` | 4.8 s | per-day window: 1.5 to 1.8 s |
| 7 | `coalesce(1)` for one file | 7.3 s | `repartition(1)`: 4.1 s (still one file); no single file: 1.5 s |

### Wrong results

| # | Mistake | Wrong | Better |
|---|---|---|---|
| 8 | duplicate join keys | total 2,499,577,620 | dedupe first: 2,474,829,405 (true) |
| 9 | `status != 'cancelled'` drops NULLs | 6,533,334 rows | `~eqNullSafe`: 6,733,334 rows |
| 10 | `union` with columns reordered | tax and amount mixed, 8 "countries" | `unionByName`: 5 countries |
| 11 | `dropDuplicates` for the latest row | 60,937 orders at an old version | `row_number`: 0 |
| 12 | `overwrite` for one day | 900,000 rows become 10,000 | `replaceWhere`: 900,000 rows |

## Read the numbers fairly

> [!NOTE]
> - Mistake 6 compares two different rankings (all rows vs per day). Ask whether you need one global order.
> - Mistake 11: `orderBy` then `dropDuplicates` was right in our run, and wrong (63,873 old rows) after adding one `repartition`. Do not rely on it.
> - Mistake 5: at 1 million rows `toPandas` is close in time. The risk is driver memory.
> - Shared serverless and small data: treat times as a comparison, not a benchmark.

## What is inside

| Notebook | What it does |
|---|---|
| [`00_helpers`](notebooks/00_helpers.py) | the `compare()` timer: warm-up, 3 runs, median, `noop` sink |
| [`00_setup`](notebooks/00_setup.py) | mock orders, customers with duplicate keys, a reordered file, order changes, CSV files |
| [`01_slow`](notebooks/01_slow.py) | mistakes 1 to 4 |
| [`02_memory`](notebooks/02_memory.py) | mistakes 5 to 7 |
| [`03_wrong_results`](notebooks/03_wrong_results.py) | mistakes 8 to 12 |
| [`04_plans`](notebooks/04_plans.py) | `explain()` of the wrong and the better version of each mistake (read-only, writes nothing) |
| [`99_cleanup`](notebooks/99_cleanup.py) | drops the mock schema |

## What it creates, and cost

The schema name is set once, in `notebooks/00_helpers` (`SCHEMA`), and every notebook runs that first, so there is nothing to type. If your catalog isn't called `workspace`, change that one line. Everything goes into `workspace.pyspark_anti_patterns` (tables and one volume). No secrets or tokens are needed. Free Edition costs nothing but has a daily compute quota. Run `99_cleanup` when you are done. On a paid workspace, compute is billed.

## License

[MIT](../LICENSE)
