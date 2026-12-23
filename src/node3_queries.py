"""Node 3 - analytics: four KPIs computed with MongoDB aggregation pipelines.

    python node3_queries.py                      # KPI 1 per hour
    python node3_queries.py --unit day           # KPI 1 per day
    python node3_queries.py --turbine T101 --since 2027-01-01 --until 2027-01-02

null values (missing data) are ignored by $avg and $sum.
"""
import argparse
from datetime import datetime

import common as c

F = c.FIELDS


def ref(key):
    """MongoDB field reference: 'wind' -> '$wind_speed'."""
    return "$" + F[key]


def match_stage(turbine=None, since=None, until=None):
    """Optional first stage. Filtering on turbine_id (and ts) uses the compound index."""
    query = {}
    if turbine or since or until:
        query[F["turbine"]] = turbine if turbine else {"$in": c.TURBINES}
    period = {}
    if since:
        period["$gte"] = since
    if until:
        period["$lt"] = until
    if period:
        query["ts"] = period
    return [{"$match": query}] if query else []


def pipeline_avg_wind(unit="hour", **filters):
    """KPI 1 - average wind speed per turbine and per hour (or day)."""
    fmt_ = "%Y-%m-%d %H:00" if unit == "hour" else "%Y-%m-%d"
    return match_stage(**filters) + [
        {"$group": {"_id": {"turbine": ref("turbine"),
                            "period": {"$dateToString": {"format": fmt_, "date": "$ts"}}},
                    "avg_wind": {"$avg": ref("wind")},
                    "readings": {"$sum": 1}}},
        {"$sort": {"_id.turbine": 1, "_id.period": 1}},
    ]


def pipeline_efficiency(**filters):
    """KPI 2 - production efficiency = power / wind speed (kW per m/s).
    Only real production counts: wind > 0 (no division by zero) and power > 0
    (negative power is an anomaly or self-consumption)."""
    return match_stage(**filters) + [
        {"$match": {F["wind"]: {"$gt": 0}, F["power"]: {"$gt": 0}}},
        {"$group": {"_id": ref("turbine"),
                    "efficiency": {"$avg": {"$divide": [ref("power"), ref("wind")]}},
                    "readings": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ]


def _energy_per_day():
    """Group by turbine and day. A reading with unknown power has energy null: the estimate
    gives it the day's average, while `energy_kwh` stays strictly what was measured."""
    day = {"$dateToString": {"format": "%Y-%m-%d", "date": "$ts"}}
    return [
        {"$group": {"_id": {"turbine": ref("turbine"), "day": day},
                    "energy_kwh": {"$sum": ref("energy")},
                    "average": {"$avg": ref("energy")},
                    "known": {"$sum": {"$cond": [{"$isNumber": ref("energy")}, 1, 0]}},
                    "readings": {"$sum": 1}}},
        {"$set": {"estimated_kwh": {"$multiply": [{"$ifNull": ["$average", 0]}, "$readings"]}}},
    ]


def pipeline_daily_energy(**filters):
    """KPI 3 - energy produced per day and per turbine: measured, estimated and coverage."""
    return match_stage(**filters) + _energy_per_day() + [
        {"$sort": {"_id.turbine": 1, "_id.day": 1}},
    ]


def pipeline_total_exported(**filters):
    """KPI 4 - total exported energy, per turbine (the farm total is their sum)."""
    return match_stage(**filters) + _energy_per_day() + [
        {"$group": {"_id": "$_id.turbine",
                    "energy_kwh": {"$sum": "$energy_kwh"},
                    "estimated_kwh": {"$sum": "$estimated_kwh"}}},
        {"$sort": {"_id": 1}},
    ]


# ---------------------------------------------------------------------------
# Display
# ---------------------------------------------------------------------------
def fmt(value):
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:,.2f}"
    return str(value)


def format_table(title, headers, rows):
    table = [[fmt(v) for v in row] for row in rows]
    widths = [max([len(h)] + [len(r[i]) for r in table]) for i, h in enumerate(headers)]
    lines = [f"\n=== {title} ===",
             "  ".join(h.ljust(w) for h, w in zip(headers, widths, strict=True)),
             "  ".join("-" * w for w in widths)]
    lines += ["  ".join(v.ljust(w) for v, w in zip(row, widths, strict=True)) for row in table]
    if not table:
        lines.append("(no result: is there data in MongoDB?)")
    return "\n".join(line.rstrip() for line in lines)


def quality_report(col):
    return "\n".join([
        "\n=== 0. Data quality ===",
        f"readings stored          : {col.count_documents({})}",
        f"missing wind speed (null): {col.count_documents({F['wind']: None})}",
        f"missing power (null)     : {col.count_documents({F['power']: None})}",
        f"negative power (anomaly) : {col.count_documents({F['power']: {'$lt': 0}})}  (excluded from KPI 2)",
    ])


def report(col, unit="hour", **filters):
    """The four KPI tables as text."""
    wind = [(d["_id"]["turbine"], d["_id"]["period"], d["avg_wind"], d["readings"])
            for d in col.aggregate(pipeline_avg_wind(unit, **filters))]
    efficiency = [(d["_id"], d["efficiency"], d["readings"])
                  for d in col.aggregate(pipeline_efficiency(**filters))]
    daily = [(d["_id"]["turbine"], d["_id"]["day"], d["energy_kwh"], d["estimated_kwh"],
              f"{d['known'] / c.READINGS_PER_DAY:.0%}", d["readings"],
              f"{d['energy_kwh'] / (d['known'] * c.MAX_KWH_PER_READING):.0%}" if d["known"] else "-")
             for d in col.aggregate(pipeline_daily_energy(**filters))]
    total = [(d["_id"], d["energy_kwh"], d["estimated_kwh"])
             for d in col.aggregate(pipeline_total_exported(**filters))]
    out = [
        format_table(f"1. Average wind speed (m/s) per turbine per {unit}",
                     ["turbine", unit, "avg wind", "readings"], wind),
        format_table("2. Production efficiency = power / wind (kW per m/s)",
                     ["turbine", "efficiency", "readings"], efficiency),
        format_table("3. Energy produced per turbine per day (kWh)",
                     ["turbine", "day", "measured", "estimated", "coverage", "readings", "capacity factor"], daily),
        format_table("4. Total exported energy (kWh)", ["turbine", "measured", "estimated"], total),
    ]
    if total:
        out.append(f"FARM TOTAL: {sum(v for _, v, _ in total):,.2f} kWh measured, "
                   f"{sum(v for _, _, v in total):,.2f} kWh estimated")
    return "\n".join(out)


def date_argument(text):
    """A --since/--until date. A typo is an error here: parse_ts would silently use the current time."""
    try:
        return c.parse_ts(datetime.fromisoformat(text.replace("Z", "+00:00")))
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a date, expected e.g. 2027-01-01") from None


def main():
    parser = argparse.ArgumentParser(description="Wind farm KPIs (MongoDB)")
    parser.add_argument("--unit", choices=["hour", "day"], default="hour", help="time unit of KPI 1")
    parser.add_argument("--turbine", choices=c.TURBINES, help="only this turbine")
    parser.add_argument("--since", type=date_argument, help="from this date (included), e.g. 2027-01-01")
    parser.add_argument("--until", type=date_argument, help="up to this date (excluded)")
    parser.add_argument("--last", type=int, default=0, help="also print the N latest readings per turbine")
    args = parser.parse_args()

    col = c.connect_mongo()
    print(quality_report(col))
    print(report(col, args.unit, turbine=args.turbine, since=args.since, until=args.until))

    if args.last > 0:
        print(f"\n=== Latest readings ({args.last} per turbine) ===")
        for turbine in sorted(col.distinct(F["turbine"])):
            for doc in col.find({F["turbine"]: turbine}, {"_id": 0, "received_at": 0}).sort("ts", -1).limit(args.last):
                print(turbine, doc)


if __name__ == "__main__":
    main()
