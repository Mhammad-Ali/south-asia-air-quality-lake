"""Silver -> gold: analysis-ready tables.

    python -m spark.silver_to_gold

Gold tables (Parquet, data/gold/):
  station_daily     daily PM2.5 per station, with hours covered
  country_monthly   PM2.5 and coverage by country and month
  coverage          how many stations actually report, by country and month
  pk_city_hourly    hourly PM2.5 from ground stations within 25 km of each warehouse city
"""
import time

from pyspark.sql import functions as F

from spark.common import CITIES, GOLD, SILVER, get_spark

WHO_24H = 15.0          # WHO 2021 24-hour PM2.5 guideline, µg/m³
MIN_HOURS_PER_DAY = 18  # a station-day counts only with at least 75% of hours
CITY_RADIUS_KM = 25.0


def main() -> None:
    start = time.time()
    spark = get_spark("silver_to_gold")
    pm25 = spark.read.parquet(str(SILVER / "hourly")).where(F.col("parameter") == "pm25")

    # Station-level daily means; a station with several PM2.5 sensors is averaged per hour first
    station_hourly = pm25.groupBy("country", "location_id", "name", "latitude", "longitude", "hour_utc") \
                         .agg(F.avg("value").alias("pm25"))
    station_daily = (
        station_hourly.withColumn("date", F.to_date("hour_utc"))
        .groupBy("country", "location_id", "name", "latitude", "longitude", "date")
        .agg(F.avg("pm25").alias("pm25"), F.max("pm25").alias("pm25_max"), F.count("*").alias("hours"))
    )
    station_daily.write.mode("overwrite").partitionBy("country").parquet(str(GOLD / "station_daily"))
    sd = spark.read.parquet(str(GOLD / "station_daily"))
    complete = sd.where(F.col("hours") >= MIN_HOURS_PER_DAY)

    (complete.withColumn("month", F.date_format("date", "yyyy-MM"))
     .groupBy("country", "month")
     .agg(F.round(F.avg("pm25"), 1).alias("pm25_mean"),
          F.round(F.expr("percentile_approx(pm25, 0.5)"), 1).alias("pm25_median"),
          F.round(100 * F.avg((F.col("pm25") > WHO_24H).cast("int")), 1).alias("pct_station_days_above_who"),
          F.countDistinct("location_id").alias("stations"),
          F.count("*").alias("station_days"))
     .orderBy("country", "month")
     .coalesce(1).write.mode("overwrite").parquet(str(GOLD / "country_monthly")))

    # Coverage: stations listed vs stations with at least one complete day that month
    (sd.withColumn("month", F.date_format("date", "yyyy-MM"))
     .groupBy("country", "month")
     .agg(F.countDistinct("location_id").alias("stations_reporting"),
          F.countDistinct(F.when(F.col("hours") >= MIN_HOURS_PER_DAY, F.col("location_id"))).alias("stations_complete"))
     .orderBy("country", "month")
     .coalesce(1).write.mode("overwrite").parquet(str(GOLD / "coverage")))

    # Ground stations near the 8 warehouse cities (haversine distance)
    cities = spark.createDataFrame(CITIES, ["city", "city_lat", "city_lon"])
    km = 6371 * 2 * F.asin(F.sqrt(
        F.sin(F.radians(F.col("latitude") - F.col("city_lat")) / 2) ** 2
        + F.cos(F.radians("city_lat")) * F.cos(F.radians("latitude"))
        * F.sin(F.radians(F.col("longitude") - F.col("city_lon")) / 2) ** 2))
    near = (station_hourly.where(F.col("country") == "PK")
            .crossJoin(F.broadcast(cities)).withColumn("km", km).where(F.col("km") <= CITY_RADIUS_KM))
    (near.groupBy("city", "hour_utc")
     .agg(F.avg("pm25").alias("pm25_ground"), F.countDistinct("location_id").alias("stations"))
     .coalesce(1).write.mode("overwrite").parquet(str(GOLD / "pk_city_hourly")))

    print(f"Gold tables written to {GOLD} in {time.time() - start:.1f}s")
    spark.read.parquet(str(GOLD / "country_monthly")).show(60, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
