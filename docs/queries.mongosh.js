// The four KPIs in mongosh (same pipelines as src/node3_queries.py).
//
//   docker compose exec -T mongo mongosh --quiet < docs/queries.mongosh.js
//
// Documents: turbine_id, row, timestamp (original text), ts (date), wind_speed, power_kw, energy_kwh
// null values (missing data) are ignored by $avg and $sum.

const wf = db.getSiblingDB("wind_farm");

print("\n=== 1. Average wind speed per turbine per hour ===");
printjson(wf.readings.aggregate([
  { $group: {
      _id: { turbine: "$turbine_id",
             period: { $dateToString: { format: "%Y-%m-%d %H:00", date: "$ts" } } },
      avg_wind: { $avg: "$wind_speed" },
      readings: { $sum: 1 } } },
  { $sort: { "_id.turbine": 1, "_id.period": 1 } }
]).toArray());

print("\n=== 2. Efficiency = power / wind (only wind > 0 and power > 0) ===");
printjson(wf.readings.aggregate([
  { $match: { wind_speed: { $gt: 0 }, power_kw: { $gt: 0 } } },
  { $group: {
      _id: "$turbine_id",
      efficiency: { $avg: { $divide: ["$power_kw", "$wind_speed"] } },
      readings: { $sum: 1 } } },
  { $sort: { _id: 1 } }
]).toArray());

// A reading with unknown power has energy_kwh = null. The estimate gives it that day's average.
const perDay = [
  { $group: {
      _id: { turbine: "$turbine_id",
             day: { $dateToString: { format: "%Y-%m-%d", date: "$ts" } } },
      energy_kwh: { $sum: "$energy_kwh" },
      average: { $avg: "$energy_kwh" },
      known: { $sum: { $cond: [{ $isNumber: "$energy_kwh" }, 1, 0] } },
      readings: { $sum: 1 } } },
  { $set: { estimated_kwh: { $multiply: [{ $ifNull: ["$average", 0] }, "$readings"] } } }
];

print("\n=== 3. Energy per turbine per day (kWh) ===");
printjson(wf.readings.aggregate([...perDay, { $sort: { "_id.turbine": 1, "_id.day": 1 } }]).toArray());

print("\n=== 4. Total exported energy (kWh) ===");
printjson(wf.readings.aggregate([...perDay,
  { $group: { _id: "$_id.turbine",
              energy_kwh: { $sum: "$energy_kwh" },
              estimated_kwh: { $sum: "$estimated_kwh" } } },
  { $sort: { _id: 1 } }
]).toArray());
