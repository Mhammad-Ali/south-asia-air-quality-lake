"""Find every OpenAQ monitoring location with a PM2.5 sensor in the chosen countries.

    python -m ingestion.find_locations                 # Pakistan, India, Bangladesh, Nepal
    python -m ingestion.find_locations --countries PK  # Pakistan only

Writes data/locations.csv: id, name, locality, country code, coordinates, first/last dates.
Pages through all PM2.5 locations and filters by country locally, so it does not depend
on any country filter in the API.
"""
from __future__ import annotations

import argparse
import csv
import os
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
API = "https://api.openaq.org/v3/locations"
PM25_PARAMETER_ID = 2


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--countries", nargs="+", default=["PK", "IN", "BD", "NP"])
    args = parser.parse_args()
    wanted = {c.upper() for c in args.countries}

    load_dotenv(ROOT / ".env")
    headers = {"X-API-Key": os.environ["OPENAQ_API_KEY"]}

    rows, page = [], 1
    while True:
        resp = requests.get(API, headers=headers, timeout=60,
                            params={"parameters_id": PM25_PARAMETER_ID, "limit": 1000, "page": page})
        if resp.status_code == 429:
            time.sleep(30)
            continue
        resp.raise_for_status()
        results = resp.json().get("results", [])
        if not results:
            break
        for loc in results:
            code = (loc.get("country") or {}).get("code")
            if code not in wanted or loc.get("isMobile"):
                continue
            coords = loc.get("coordinates") or {}
            rows.append({
                "location_id": loc["id"],
                "name": loc.get("name"),
                "locality": loc.get("locality"),
                "country": code,
                "latitude": coords.get("latitude"),
                "longitude": coords.get("longitude"),
                "first_utc": ((loc.get("datetimeFirst") or {}).get("utc")),
                "last_utc": ((loc.get("datetimeLast") or {}).get("utc")),
            })
        print(f"page {page}: {len(results)} locations scanned, {len(rows)} kept so far")
        page += 1
        time.sleep(1)  # stay polite to the free API

    out = ROOT / "data" / "locations.csv"
    out.parent.mkdir(exist_ok=True)
    with open(out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()) if rows else ["location_id"])
        writer.writeheader()
        writer.writerows(rows)
    by_country = {}
    for r in rows:
        by_country[r["country"]] = by_country.get(r["country"], 0) + 1
    print(f"\nSaved {len(rows)} locations to {out}: {by_country}")


if __name__ == "__main__":
    main()
