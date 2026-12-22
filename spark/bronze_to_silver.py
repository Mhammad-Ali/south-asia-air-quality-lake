"""Bronze -> silver: clean, deduplicate, average to hourly and compact into Parquet.

    python -m spark.bronze_to_silver

Bronze: ~475,000 small gzipped CSV files, one per station per day, readings every 1-60 minutes.
Silver: data/silver/hourly/, Parquet partitioned by country/year/month, one row per
station, pollutant and hour, joined to station metadata.
"""
import json
import time

from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark.common import BRONZE, DOCS, LOCATIONS, SILVER, get_spark

PARAMETERS = ["pm25", "pm10", "no2"]
MAX_PLAUSIBLE = {"pm25": 1500.0, "pm10": 3000.0, "no2": 1000.0}  # µg/m³; above = sensor fault
NO2_PPB_TO_UGM3 = 1.88  # at 25 °C and 1 atm; most Indian stations report NO2 in ppb

RAW_SCHEMA = T.StructType([
    T.StructField(c, T.StringType()) for c in
    ["location_id", "sensors_id", "location", "datetime", "lat", "lon", "parameter", "units", "value"]
])


def main() -> None:
    start = time.time()
    spark = get_spark("bronze_to_silver")

    raw = (spark.read.option("header", True).schema(RAW_SCHEMA)
           .csv(str(BRONZE / "locationid=*" / "year=*" / "month=*" / "*.csv.gz")))

    typed = raw.select(
        F.col("location_id").cast("long").alias("location_id"),
        F.col("sensors_id").cast("long").alias("sensor_id"),
        F.to_timestamp("datetime").alias("observed_at_utc"),   # offset in the string -> UTC
        F.lower("parameter").alias("parameter"),
        F.col("units"),
        F.col("value").cast("double").alias("value"),
    ).where(F.col("parameter").isin(PARAMETERS))

    # Harmonise units: convert NO2 from ppb to µg/m³ so every station is comparable
    is_no2_ppb = (F.col("parameter") == "no2") & (F.col("units") == "ppb")
    typed = (typed.withColumn("value", F.when(is_no2_ppb, F.col("value") * NO2_PPB_TO_UGM3).otherwise(F.col("value")))
                  .withColumn("units", F.when(is_no2_ppb, F.lit("µg/m³")).otherwise(F.col("units"))))

    # Data quality: flag what gets dropped, so the README can report it
    limit = F.create_map(*[x for p, v in MAX_PLAUSIBLE.items() for x in (F.lit(p), F.lit(v))])
    flagged = typed.withColumn(
        "issue",
        F.when(F.col("observed_at_utc").isNull(), "bad_timestamp")
        .when(F.col("value").isNull(), "missing_value")
        .when(F.col("value") < 0, "negative_value")
        .when(F.col("value") > limit[F.col("parameter")], "implausible_value")
        .when(F.col("units") != "µg/m³", "other_units"),
    ).cache()

    issues = {r["issue"] or "ok": r["count"] for r in flagged.groupBy("issue").count().collect()}
    clean = flagged.where(F.col("issue").isNull()).drop("issue", "units")
    deduped = clean.dropDuplicates(["sensor_id", "observed_at_utc"])

    hourly = (
        deduped.withColumn("hour_utc", F.date_trunc("hour", "observed_at_utc"))
        .groupBy("location_id", "sensor_id", "parameter", "hour_utc")
        .agg(F.avg("value").alias("value"), F.count("*").alias("n_readings"))
    )

    stations = (spark.read.option("header", True).csv(str(LOCATIONS))
                .select(F.col("location_id").cast("long"), "name", "locality", "country",
                        F.col("latitude").cast("double"), F.col("longitude").cast("double")))

    silver = (
        hourly.join(F.broadcast(stations), "location_id", "left")
        .withColumn("year", F.year("hour_utc"))
        .withColumn("month", F.month("hour_utc"))
    )

    out = SILVER / "hourly"
    # One file per country-month partition: this is the compaction step
    (silver.repartition("country", "year", "month")
     .write.mode("overwrite").partitionBy("country", "year", "month").parquet(str(out)))

    rows_out = spark.read.parquet(str(out)).count()
    total_in = sum(issues.values())
    report = {
        "raw_rows_selected_pollutants": total_in,
        "rows_by_issue": issues,
        "clean_rows": issues.get("ok", 0),
        "duplicates_removed": issues.get("ok", 0) - deduped.count(),
        "silver_hourly_rows": rows_out,
        "seconds": round(time.time() - start, 1),
    }
    DOCS.mkdir(exist_ok=True)
    (DOCS / "quality_bronze_to_silver.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
