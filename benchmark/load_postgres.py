"""Load the silver hourly table into PostgreSQL (schema openaq) for the benchmark.

    python -m benchmark.load_postgres
"""
import io
import time

import pyarrow.dataset as ds

from benchmark.pg import connect
from spark.common import SILVER

COLUMNS = ["location_id", "sensor_id", "parameter", "hour_utc", "value", "n_readings",
           "name", "locality", "country", "latitude", "longitude", "year", "month"]

DDL = """
CREATE SCHEMA IF NOT EXISTS openaq;
DROP TABLE IF EXISTS openaq.hourly;
CREATE TABLE openaq.hourly (
    location_id BIGINT, sensor_id BIGINT, parameter TEXT, hour_utc TIMESTAMPTZ,
    value DOUBLE PRECISION, n_readings INTEGER, name TEXT, locality TEXT, country TEXT,
    latitude DOUBLE PRECISION, longitude DOUBLE PRECISION, year INTEGER, month INTEGER
);
"""
INDEX = "CREATE INDEX ON openaq.hourly (country, parameter, hour_utc);"


def main() -> None:
    start = time.time()
    dataset = ds.dataset(str(SILVER / "hourly"), format="parquet", partitioning="hive")
    conn = connect()
    rows = 0
    with conn, conn.cursor() as cur:
        cur.execute(DDL)
        for batch in dataset.to_batches(columns=COLUMNS, batch_size=200_000):
            df = batch.to_pandas()
            buf = io.StringIO()
            df[COLUMNS].to_csv(buf, index=False, header=False)
            buf.seek(0)
            cur.copy_expert(f"COPY openaq.hourly ({', '.join(COLUMNS)}) FROM STDIN WITH CSV", buf)
            rows += len(df)
            print(f"  loaded {rows:,} rows")
        load_s = time.time() - start
        cur.execute(INDEX)
        cur.execute("ANALYZE openaq.hourly;")
    print(f"Loaded {rows:,} rows in {load_s:.0f}s; index built in {time.time() - start - load_s:.0f}s")
    conn.close()


if __name__ == "__main__":
    main()
