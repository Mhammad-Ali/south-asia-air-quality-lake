"""Shared Spark session and paths."""
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
BRONZE = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver"
GOLD = ROOT / "data" / "gold"
DOCS = ROOT / "docs"
LOCATIONS = ROOT / "data" / "locations.csv"

# The 8 warehouse cities, used to match ground stations to the CAMS model data
CITIES = [
    ("Islamabad", 33.6844, 73.0479), ("Rawalpindi", 33.5651, 73.0169),
    ("Lahore", 31.5204, 74.3587), ("Karachi", 24.8607, 67.0011),
    ("Peshawar", 34.0151, 71.5249), ("Quetta", 30.1798, 66.9750),
    ("Multan", 30.1575, 71.5249), ("Faisalabad", 31.4504, 73.1350),
]


def get_spark(app: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.files.maxPartitionBytes", "128m")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
