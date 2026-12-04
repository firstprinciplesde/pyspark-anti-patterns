<div align="center">

# PySpark Anti-Patterns

**9 PySpark mistakes that make a job slow, memory hungry or wrong, each run next to its fix on mock data.**

[Databricks Free Edition](https://signup.databricks.com/) · [Databricks 101 video](https://youtu.be/SelEvwHQQ2Y) · [10 platform anti-patterns video](https://youtu.be/7AuO5Wj-GOU)

Code for the First Principles Data Engineering video.

</div>

```mermaid
flowchart LR
  A["00_setup<br/>mock data"] --> B["01_slow<br/>mistakes 1 to 3"]
  A --> C["02_memory<br/>mistakes 4 to 6"]
  A --> D["03_wrong_results<br/>mistakes 7 to 9"]
```

## Try it

1. Sign up for [Databricks Free Edition](https://signup.databricks.com/).
2. In your workspace, create a **Git folder** with this repo's URL.
3. Open `notebooks/00_setup` and **Run all**. It makes 10 million mock orders (change the `rows` widget for less).
4. Run `01_slow`, `02_memory` and `03_wrong_results`. Each wrong and better way has its own cell: open **See performance** under it for the query profile.

Each timed pair prints like this:

```text
Mistake 1
  wrong: Python UDF                                2.55 s     1.0x
  pandas UDF                                       1.64 s     1.6x
  better: built-in when()                          0.42 s     6.1x
```

## Results

Free Edition serverless, Spark 4.2.0, 10 million orders. Seconds are the middle of 3 runs after a warm-up, seen across several runs. Yours will differ.

### Slow

| # | Mistake | Wrong | Better |
|---|---|---|---|
| 1 | Python UDF | 2.5 to 2.9 s | built-in `when()`: 0.4 to 0.5 s |
| 2 | `count` and peeks left in | 2.5 to 2.6 s | just write: 0.75 to 0.8 s |
| 3 | `withColumn` in a loop, 500 columns | 45 to 50 s | one `select`: 0.3 to 0.4 s |

### Memory and single tasks

| # | Mistake | Wrong | Better |
|---|---|---|---|
| 4 | `collect()` and a Python loop (1M rows) | 7.0 to 7.5 s | `groupBy`: 0.6 to 0.7 s (`toPandas`: 1.0 s) |
| 5 | window with no `partitionBy` | 4.8 to 5.0 s | per-day window: 1.5 to 1.8 s |
| 6 | `coalesce(1)` for one file | 7.0 to 7.3 s | `repartition(1)`: 3.9 to 4.1 s (still one file); no single file: 1.2 to 1.5 s |

### Wrong results

| # | Mistake | Wrong | Better |
|---|---|---|---|
| 7 | `union` with columns reordered | tax and amount mixed, 8 "countries" | `unionByName`: 5 countries |
| 8 | `dropDuplicates` for the latest row | 60,937 orders at an old version | `row_number`: 0 |
| 9 | `overwrite` for one day | 900,000 rows become 10,000 | `replaceWhere`: 900,000 rows |

## Read the numbers fairly

> [!NOTE]
> - Mistake 5 compares two different rankings (all rows vs per day). Ask whether you need one global order.
> - Mistake 8: `orderBy` then `dropDuplicates` was right in our run, and wrong (63,873 old rows) after adding one `repartition`. Do not rely on it.
> - Mistake 3: on serverless the loop builds instantly and the time goes when it runs. In one run, 45 of 46.5 seconds were compile time.
> - Mistake 4: at 1 million rows `toPandas` is close in time. The risk is driver memory.
> - Shared serverless and small data: treat times as a comparison, not a benchmark.

## What is inside

| Notebook | What it does |
|---|---|
| [`00_helpers`](notebooks/00_helpers.py) | the `compare()` timer: warm-up, 3 runs, median, `noop` sink |
| [`00_setup`](notebooks/00_setup.py) | mock orders, a late file with reordered columns, order changes |
| [`01_slow`](notebooks/01_slow.py) | mistakes 1 to 3 |
| [`02_memory`](notebooks/02_memory.py) | mistakes 4 to 6 |
| [`03_wrong_results`](notebooks/03_wrong_results.py) | mistakes 7 to 9 |
| [`99_cleanup`](notebooks/99_cleanup.py) | drops the mock schema |

## What it creates, and cost

The schema name is set once, in `notebooks/00_helpers` (`SCHEMA`), and every notebook runs that first, so there is nothing to type. If your catalog isn't called `workspace`, change that one line. Everything goes into `workspace.pyspark_anti_patterns` (tables). No secrets or tokens are needed. Free Edition costs nothing but has a daily compute quota. Run `99_cleanup` when you are done. On a paid workspace, compute is billed.

## License

[MIT](LICENSE)
