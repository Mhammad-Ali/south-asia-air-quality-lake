# South Asia Air Quality Data Lake

A Spark data lake built from **74.6 million raw air quality readings** from **1,516 ground stations** in Pakistan, India, Bangladesh and Nepal (OpenAQ, January 2025 – December 2026). The raw files are turned into clean, partitioned Parquet tables, and the project answers two questions with numbers:

1. **How much does the storage layout matter?** The same four queries took **110–214 seconds** on the raw CSV files and **0.1–0.4 seconds** on the Parquet lake, which is **260–1,400× faster**. The Parquet lake is also **6× smaller** than the raw files.
2. **How good is the modelled air quality data I used in my warehouse project?** In all eight Pakistani cities, the CAMS model gives **lower values than the ground sensors**, by 10–39 µg/m³ on average.

This is the third project in a series. The first, [pakistan-air-quality-warehouse](https://github.com/Mhammad-Ali/pakistan-air-quality-warehouse), uses modelled (CAMS) values. This project checks them against real ground measurements.

## Architecture

```mermaid
flowchart LR
    A[OpenAQ API<br/>station list] --> B[find_locations.py<br/>1,516 stations]
    S3[(OpenAQ S3 archive<br/>475,690 csv.gz files)] --> C[download_archive.py]
    B --> C
    C --> BR[Bronze<br/>raw csv.gz, 1.64 GB]
    BR --> D[bronze_to_silver.py<br/>PySpark]
    D --> SI[Silver<br/>hourly Parquet, 0.28 GB<br/>by country/year/month]
    SI --> E[silver_to_gold.py]
    E --> G[Gold<br/>station-daily, country-monthly,<br/>coverage, Pakistani cities]
    SI --> PG[(PostgreSQL<br/>benchmark copy)]
    G --> CMP[compare_cams.py]
    WH[(Warehouse project<br/>CAMS values)] --> CMP
```

| Layer | What it holds | Size |
|---|---|---|
| Bronze | OpenAQ files exactly as published: one gzipped CSV per station per day | 1.64 GB, 475,690 files |
| Silver | PM2.5, PM10 and NO2, cleaned, deduplicated and averaged to one row per station-hour; partitioned by country, year and month | 0.28 GB, 23.2 million rows |
| Gold | Tables built for questions: station-daily means, country-monthly means against the WHO guideline, station coverage, and ground averages near eight Pakistani cities | small |

## Data quality: bronze to silver

| Step | Rows |
|---|---|
| Raw readings of PM2.5, PM10 and NO2 | 74,621,571 |
| Dropped: negative values | 71,630 |
| Dropped: implausible values (above physical limits) | 36,741 |
| Exact duplicates removed | 5 |
| Clean readings | 74,513,200 |
| Silver rows after hourly averaging | 23,191,902 |

The full run took **10 minutes** on a laptop (M5 Pro, Spark in local mode). The report is saved in [docs/quality_bronze_to_silver.json](docs/quality_bronze_to_silver.json).

**NO2 needed a unit fix.** Most stations report NO2 in ppb, but some report it in µg/m³. My first version kept only µg/m³ and silently dropped about 412,000 rows. Silver now converts ppb to µg/m³ (×1.88 at 25 °C), so all NO2 readings are kept on one scale.

## Results 1: the same queries on three engines

![Benchmark chart](docs/benchmark.png)

Each query ran three times per engine, and the table shows the median in seconds.

| Query | Spark on raw CSV | Spark on Parquet | PostgreSQL | Parquet vs CSV |
|---|---|---|---|---|
| Q1 monthly PM2.5 by country (full scan) | 110.58 | 0.30 | 1.09 | 369× faster |
| Q2 Pakistan daily PM2.5, Nov–Dec 2025 (filtered) | 153.78 | 0.11 | 0.10 | 1,398× faster |
| Q3 top 10 stations by severe-smog hours | 213.62 | 0.35 | 0.49 | 610× faster |
| Q4 rows per pollutant | 112.30 | 0.43 | 0.57 | 261× faster |

| Storage | Size |
|---|---|
| Bronze: gzipped CSV | 1.64 GB |
| Silver: Parquet | 0.28 GB |
| PostgreSQL table + index | 3.52 GB |

What this shows:

- **The raw files are slow because there are so many of them.** 475,690 small gzipped files mean Spark spends most of its time opening files and reading every column as text. This is the small-files problem, and compacting into Parquet fixes it.
- **Q2 shows partition pruning.** The filtered query read only Pakistan's partition of the Parquet lake, while PostgreSQL used its index on country, parameter and hour. Both took about 0.1 seconds.
- **Parquet beat PostgreSQL on full scans** (Q1: 0.30 vs 1.09 seconds), because it reads only the columns a query needs. PostgreSQL stores whole rows.
- **PostgreSQL needed 13× more disk than Parquet** for the same rows, because Parquet compresses each column.

Benchmark caveats: everything ran on one laptop, and the silver data is small enough to sit in memory, so these timings favour both Parquet and PostgreSQL. The raw CSV queries ran on raw readings, while the others ran on hourly averages, so their answers differ slightly. The point is the gap in order of magnitude, not the exact numbers.

## Results 2: what the gold layer shows

Average PM2.5 by country and month, in µg/m³ (WHO 24-hour guideline: 15):

| Country | Highlight |
|---|---|
| Pakistan | 174.0 in Nov 2025, 187.6 in Dec 2025, 153.1 in Nov 2026; 90–100% of station-days above the WHO guideline in every month |
| India | 85.0 in Nov 2025, about half of Pakistan's winter level |
| Bangladesh | 222.1 in Jan 2026, from very few stations |
| Nepal | 106.1 in Jan 2026, from very few stations |

**Coverage is very uneven, and that is a finding in itself.** OpenAQ lists 585 Pakistani stations, but at most 340 reported in any month, and 317 had at least one complete day. Pakistan went from 7 reporting stations in early 2025 to over 300 by late 2026. India's data effectively starts in February 2025 (January has 9 stations). Bangladesh and Nepal have so few stations that their country averages are weak evidence.

## Results 3: ground sensors vs the CAMS model

![CAMS vs ground chart](docs/cams_vs_ground.png)

For each of the eight cities in my warehouse project, I averaged every ground station within 25 km, hour by hour, and matched it to the CAMS value for the same UTC hour (about 8,780 matched hours per city).

| City | Stations | Ground mean | CAMS mean | CAMS minus ground | Mean abs. error | Correlation |
|---|---|---|---|---|---|---|
| Faisalabad | 30 | 103.2 | 89.9 | −13.3 | 42.0 | 0.74 |
| Lahore | 61 | 98.7 | 74.9 | −23.8 | 40.8 | 0.72 |
| Multan | 14 | 94.8 | 71.5 | −23.4 | 42.7 | 0.68 |
| Peshawar | 18 | 80.8 | 42.3 | −38.5 | 46.8 | 0.54 |
| Islamabad | 29 | 57.1 | 39.8 | −17.3 | 26.9 | 0.58 |
| Karachi | 27 | 45.6 | 28.5 | −17.1 | 19.2 | 0.66 |
| Quetta | 14 | 34.4 | 24.0 | −10.4 | 21.4 | 0.07 |

(PM2.5 in µg/m³. Rawalpindi gives exactly Islamabad's numbers; see limitations.)

- **CAMS is lower than the ground sensors in every city.** The gap is largest in Peshawar, where CAMS shows about half the measured level.
- **In Punjab, CAMS follows the pattern but not the level.** Correlation is 0.68–0.74 in Faisalabad, Lahore and Multan, so CAMS rises and falls at the right times, but it misses 13–24 µg/m³ on average.
- **In Quetta, CAMS does not track the hours at all** (correlation 0.07). Quetta sits in a mountain valley, which a coarse global model struggles with.
- **What this means for my warehouse project:** its findings about seasons and weather still hold, because CAMS gets the timing right in most cities. But its absolute PM2.5 levels are probably too low, so the real situation is worse than those charts show.

## Limitations

- **Low-cost sensors.** Many Pakistani stations on OpenAQ are low-cost sensors, which can read too high in humid air. Part of the gap with CAMS may come from the sensors, not the model. I have not applied a humidity correction.
- **Islamabad and Rawalpindi overlap.** The two cities are 13 km apart, so their 25 km circles contain the same stations, and the comparison gives them identical values. The same happened in the warehouse, where they share one CAMS grid cell. They should be treated as one area.
- **A station average is not a grid-cell value.** CAMS gives one value for a grid cell of about 40 km, while the ground mean averages point sensors that may cluster in the most polluted parts of a city.
- **Coverage changes over time.** Station counts grew sharply in 2025–2026, so changes in monthly averages partly reflect which stations were reporting, not only real changes in air quality.
- **One machine.** Spark ran in local mode. The design would work on a cluster, but I have not tested it on one.

## Lessons learned

- **Check what you drop.** The NO2 unit filter looked harmless but removed 412,000 rows. Logging every dropped row by reason is what exposed it.
- **Small files hurt more than big data.** 1.6 GB is not large, but 475,690 files made every raw query take minutes. Compaction mattered more than the total size.
- **Validate a data source before trusting it.** My warehouse used CAMS because it was complete and easy. This project showed that its levels are biased low for Pakistan, which I would not have known without a second source.
- **Time zones break joins quietly.** The warehouse stores Pakistan local time and OpenAQ stores UTC. Without the conversion, every hour would have matched the wrong hour.

## How to run it

Requirements: Python 3.11+, Java 17 (for Spark), Docker, and a free OpenAQ API key.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # then add your OPENAQ_API_KEY

python -m ingestion.find_locations                 # 1,516 stations -> data/locations.csv
python -m ingestion.download_archive --years 2025 2026 --workers 64   # ~1.4 GB
python -m spark.bronze_to_silver                   # ~10 minutes
python -m spark.silver_to_gold
```

The benchmark and the CAMS comparison need the PostgreSQL container from the warehouse project to be running:

```bash
python -m benchmark.load_postgres                  # 23 million rows, ~1.5 minutes
python -m benchmark.run_benchmark                  # about an hour, mostly the raw CSV queries
python -m analysis.compare_cams
```

## Project structure

```
ingestion/   find_locations.py, download_archive.py   OpenAQ API and S3 archive
spark/       common.py, bronze_to_silver.py, silver_to_gold.py
benchmark/   pg.py, load_postgres.py, run_benchmark.py
analysis/    compare_cams.py
docs/        charts, benchmark and comparison results, data quality report
```

## Data source

Air quality data: [OpenAQ](https://openaq.org), from its public archive on AWS (`s3://openaq-data-archive`). Modelled values: CAMS, through the Open-Meteo Air Quality API, as loaded in the warehouse project.
