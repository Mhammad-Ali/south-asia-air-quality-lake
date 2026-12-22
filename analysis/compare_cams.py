"""Compare ground-sensor PM2.5 (OpenAQ, gold layer) with modelled CAMS PM2.5 from the
warehouse project, hour by hour, for the Pakistani cities that have nearby stations.

    python -m analysis.compare_cams
"""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from benchmark.pg import connect
from spark.common import DOCS, GOLD

QUERY = """
select c.city, f.observed_at, f.pm2_5_ugm3 as pm25_cams
from analytics_marts.fact_hourly_observation f
join analytics_marts.dim_city c using (city_key)
"""


def main() -> None:
    ground = pd.read_parquet(GOLD / "pk_city_hourly")
    if ground.empty:
        print("No Pakistani ground stations within 25 km of the warehouse cities.")
        return
    ground["hour_utc"] = pd.to_datetime(ground["hour_utc"], utc=True)

    conn = connect()
    with conn.cursor() as cur:
        cur.execute(QUERY)
        cams = pd.DataFrame(cur.fetchall(), columns=["city", "observed_at", "pm25_cams"])
    conn.close()
    # Warehouse times are local Pakistan time (UTC+5)
    cams["hour_utc"] = pd.to_datetime(cams["observed_at"]).dt.tz_localize("Asia/Karachi").dt.tz_convert("UTC")
    cams["pm25_cams"] = cams["pm25_cams"].astype(float)

    both = ground.merge(cams[["city", "hour_utc", "pm25_cams"]], on=["city", "hour_utc"]).dropna()
    rows = []
    for city, g in both.groupby("city"):
        err = g["pm25_cams"] - g["pm25_ground"]
        rows.append({
            "city": city, "hours_matched": len(g), "stations": int(g["stations"].max()),
            "ground_mean": round(g["pm25_ground"].mean(), 1), "cams_mean": round(g["pm25_cams"].mean(), 1),
            "bias_cams_minus_ground": round(err.mean(), 1), "mae": round(err.abs().mean(), 1),
            "correlation": round(np.corrcoef(g["pm25_ground"], g["pm25_cams"])[0, 1], 2),
        })
    table = pd.DataFrame(rows).sort_values("ground_mean", ascending=False)
    table.to_csv(DOCS / "cams_vs_ground.csv", index=False)
    print(table.to_string(index=False))

    fig, ax = plt.subplots(figsize=(8, 4))
    y = range(len(table))
    ax.barh([i + 0.2 for i in y], table["ground_mean"], height=0.4, color="#111827", label="Ground sensors (OpenAQ)")
    ax.barh([i - 0.2 for i in y], table["cams_mean"], height=0.4, color="#b45309", label="CAMS model (warehouse)")
    ax.set_yticks(list(y), [f"{c} ({h:,} h)" for c, h in zip(table["city"], table["hours_matched"])])
    ax.invert_yaxis()
    ax.set_xlabel("Average PM2.5 over matched hours (µg/m³)")
    ax.set_title("Modelled vs measured PM2.5, Pakistani cities")
    ax.legend(frameon=False, fontsize=8)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(DOCS / "cams_vs_ground.png", dpi=150)


if __name__ == "__main__":
    main()
