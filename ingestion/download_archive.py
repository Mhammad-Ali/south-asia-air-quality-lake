"""Download OpenAQ archive files (bronze layer) from the public S3 bucket. No AWS account needed.

    python -m ingestion.download_archive --dry-run                 # report size only
    python -m ingestion.download_archive --years 2025 2026          # download
    python -m ingestion.download_archive --years 2025 --countries PK

Files keep the bucket's Hive-style layout under data/bronze/, e.g.
data/bronze/locationid=8118/year=2025/month=01/location-8118-20250101.csv.gz
Already-downloaded files are skipped, so the script can be stopped and resumed.
"""
from __future__ import annotations

import argparse
import csv
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import boto3
from botocore import UNSIGNED
from botocore.config import Config

ROOT = Path(__file__).resolve().parent.parent
BUCKET = "openaq-data-archive"
PREFIX = "records/csv.gz"
BRONZE = ROOT / "data" / "bronze"


def s3_client():
    return boto3.client("s3", region_name="us-east-1",
                        config=Config(signature_version=UNSIGNED, max_pool_connections=32))


def list_files(s3, location_id: str, year: str) -> list[tuple[str, int]]:
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=f"{PREFIX}/locationid={location_id}/year={year}/"):
        keys.extend((o["Key"], o["Size"]) for o in page.get("Contents", []))
    return keys


def download(s3, key: str) -> int:
    target = BRONZE / key[len(PREFIX) + 1:]
    if target.exists():
        return 0
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".part")
    s3.download_file(BUCKET, key, str(tmp))
    tmp.rename(target)
    return target.stat().st_size


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--years", nargs="+", default=["2025", "2026"])
    parser.add_argument("--countries", nargs="+", default=None, help="limit to these country codes")
    parser.add_argument("--dry-run", action="store_true", help="only report how much would be downloaded")
    parser.add_argument("--workers", type=int, default=16)
    args = parser.parse_args()

    with open(ROOT / "data" / "locations.csv") as f:
        locations = [r for r in csv.DictReader(f)
                     if not args.countries or r["country"] in {c.upper() for c in args.countries}]
    print(f"{len(locations)} locations, years {args.years}")

    s3 = s3_client()
    all_files, size_by_country = [], {}
    with ThreadPoolExecutor(args.workers) as pool:
        futures = {pool.submit(list_files, s3, loc["location_id"], y): loc
                   for loc in locations for y in args.years}
        for i, fut in enumerate(as_completed(futures), 1):
            files = fut.result()
            all_files.extend(files)
            c = futures[fut]["country"]
            size_by_country[c] = size_by_country.get(c, 0) + sum(s for _, s in files)
            if i % 200 == 0:
                print(f"  listed {i}/{len(futures)} location-years")

    total = sum(s for _, s in all_files)
    print(f"\n{len(all_files):,} files, {total / 1e9:.2f} GB compressed")
    for c, s in sorted(size_by_country.items()):
        print(f"  {c}: {s / 1e9:.2f} GB")
    if args.dry_run:
        return

    done = 0
    with ThreadPoolExecutor(args.workers) as pool:
        futures = [pool.submit(download, s3, key) for key, _ in all_files]
        for i, fut in enumerate(as_completed(futures), 1):
            done += fut.result()
            if i % 1000 == 0 or i == len(futures):
                print(f"  {i:,}/{len(futures):,} files, {done / 1e9:.2f} GB new")
    print("Download complete.")


if __name__ == "__main__":
    main()
