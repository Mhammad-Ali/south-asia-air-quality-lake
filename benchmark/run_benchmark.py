"""Benchmark the same analytical queries on three engines:

  1. Spark on bronze  (raw gzipped CSV, ~475k small files)
  2. Spark on silver  (compacted, partitioned Parquet)
  3. PostgreSQL       (silver loaded into a table with an index)

    python -m benchmark.run_benchmark              # all three
    python -m benchmark.run_benchmark --skip-postgres

Each query runs 3 times per engine; the median time is reported. Results go to docs/.
The raw CSV runs take about an hour in total on a laptop.
"""
import argparse
import statistics
import time

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import functions as F

from spark.bronze_to_silver import RAW_SCHEMA
from spark.common import BRONZE, DOCS, LOCATIONS, SILVER, get_spark

# Same SQL for every engine: each exposes a table `t` with columns
# country, location_id, name, parameter, hour_utc, value
QUERIES = {
    "Q1 monthly PM2.5 by country (full scan)": """
        SELECT country, date_trunc('month', hour_utc) AS month, avg(value) AS pm25
        FROM t WHERE parameter = 'pm25' GROUP BY 1, 2""",
    "Q2 Pakistan daily PM2.5, Nov-Dec 2025 (filtered)": """
        SELECT location_id, date_trunc('day', hour_utc) AS day, avg(value) AS pm25
        FROM t WHERE country = 'PK' AND parameter = 'pm25'
          AND hour_utc >= '2025-11-01' AND hour_utc < '2026-01-01'
        GROUP BY 1, 2""",
    "Q3 top 10 stations by severe-smog hours": """
        SELECT location_id, name, count(*) AS severe_hours
        FROM t WHERE parameter = 'pm25' AND value > 150
        GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 10""",
    "Q4 rows per pollutant": """
        SELECT parameter, count(*) AS n FROM t GROUP BY 1""",
}
RUNS = 3


def dir_size(path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def time_spark(spark, sql: str, runs: int = RUNS) -> float:
    times = []
    for _ in range(runs):
        spark.catalog.clearCache()
        t0 = time.perf_counter()
        spark.sql(sql).collect()
        times.append(time.perf_counter() - t0)
    return statistics.median(times)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-postgres", action="store_true")
    args = parser.parse_args()
    results = []

    spark = get_spark("benchmark")
    stations = (spark.read.option("header", True).csv(str(LOCATIONS))
                .select(F.col("location_id").cast("long"), "name", "country"))
    bronze = (spark.read.option("header", True).schema(RAW_SCHEMA)
              .csv(str(BRONZE / "locationid=*" / "year=*" / "month=*" / "*.csv.gz"))
              .select(F.col("location_id").cast("long"), F.lower("parameter").alias("parameter"),
                      F.to_timestamp("datetime").alias("hour_utc"), F.col("value").cast("double"))
              .join(F.broadcast(stations), "location_id"))
    silver = spark.read.parquet(str(SILVER / "hourly"))

    for engine, df, runs in [("Spark on bronze CSV", bronze, RUNS), ("Spark on silver Parquet", silver, RUNS)]:
        df.createOrReplaceTempView("t")
        for name, sql in QUERIES.items():
            secs = time_spark(spark, sql, runs)
            results.append({"engine": engine, "query": name, "seconds": round(secs, 2)})
            print(f"{engine:26s} {name:50s} {secs:7.2f}s", flush=True)
    spark.stop()

    sizes = {"Bronze: gzipped CSV": dir_size(BRONZE), "Silver: Parquet": dir_size(SILVER / "hourly")}

    if not args.skip_postgres:
        from benchmark.pg import connect
        conn = connect()
        with conn.cursor() as cur:
            cur.execute("CREATE OR REPLACE VIEW openaq.t AS SELECT * FROM openaq.hourly")
            conn.commit()
            cur.execute("SET search_path TO openaq")
            for name, sql in QUERIES.items():
                times = []
                for _ in range(RUNS):
                    t0 = time.perf_counter()
                    cur.execute(sql)
                    cur.fetchall()
                    times.append(time.perf_counter() - t0)
                secs = statistics.median(times)
                results.append({"engine": "PostgreSQL", "query": name, "seconds": round(secs, 2)})
                print(f"{'PostgreSQL':26s} {name:50s} {secs:7.2f}s")
            cur.execute("SELECT pg_total_relation_size('openaq.hourly')")
            sizes["PostgreSQL table + index"] = cur.fetchone()[0]
        conn.close()

    DOCS.mkdir(exist_ok=True)
    res = pd.DataFrame(results)
    res.to_csv(DOCS / "benchmark.csv", index=False)
    size_df = pd.DataFrame([{"storage": k, "gb": round(v / 1e9, 3)} for k, v in sizes.items()])
    size_df.to_csv(DOCS / "storage.csv", index=False)
    print("\nStorage:\n" + size_df.to_string(index=False))

    piv = res.pivot(index="query", columns="engine", values="seconds")
    engines = [e for e in ["Spark on bronze CSV", "Spark on silver Parquet", "PostgreSQL"] if e in piv.columns]
    piv = piv[engines]
    colors = {"Spark on bronze CSV": "#9ca3af", "Spark on silver Parquet": "#b45309", "PostgreSQL": "#2563eb"}
    fig, ax = plt.subplots(figsize=(10, 4.8))
    width = 0.8 / len(engines)
    for i, e in enumerate(engines):
        ax.barh([y + i * width for y in range(len(piv))], piv[e], height=width, label=e, color=colors[e])
    ax.set_yticks([y + width * (len(engines) - 1) / 2 for y in range(len(piv))], piv.index)
    ax.set_xscale("log")
    ax.set_xlabel("Median query time, seconds (log scale) — lower is better")
    ax.set_title("Same queries on raw files, a Parquet lake and PostgreSQL")
    ax.legend(frameon=False, fontsize=8)
    ax.invert_yaxis()
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(DOCS / "benchmark.png", dpi=150)


if __name__ == "__main__":
    main()
