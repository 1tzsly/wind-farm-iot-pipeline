// Les 4 requêtes du projet en mongosh (mêmes pipelines que src/node3_queries.py).
//
// Lancer :
//   docker compose exec -T mongo mongosh --quiet < docs/queries.mongosh.js
//   (ou : mongosh --quiet docs/queries.mongosh.js   si MongoDB est installé en local)
// ou copier-coller les blocs dans mongosh.
//
// Champs des documents (créés par les nœuds 1 et 2) :
//   turbine_id, row, timestamp (texte d'origine), ts (vraie date), wind_speed, power_kw, energy_kwh
// Les valeurs null (données manquantes) sont ignorées par $avg et $sum.

const wf = db.getSiblingDB("wind_farm");

print("\n=== 0. Contrôle qualité ===");
print("Mesures                          :", wf.readings.estimatedDocumentCount());
print("Vitesse du vent manquante (null) :", wf.readings.countDocuments({ wind_speed: null }));
print("Puissance manquante (null)       :", wf.readings.countDocuments({ power_kw: null }));
print("Puissance négative (anomalie)    :", wf.readings.countDocuments({ power_kw: { $lt: 0 } }), "-> exclue du KPI 2");

print("\n=== 1. Vitesse moyenne du vent par éolienne et par heure ===");
printjson(wf.readings.aggregate([
  { $group: {
      _id: { turbine: "$turbine_id",
             periode: { $dateToString: { format: "%Y-%m-%d %H:00", date: "$ts" } } },
      vent_moyen: { $avg: "$wind_speed" },
      mesures: { $sum: 1 } } },
  { $sort: { "_id.turbine": 1, "_id.periode": 1 } }
]).toArray());

print("\n=== 2. Efficacité = puissance / vent (production réelle : vent > 0 et puissance > 0) ===");
printjson(wf.readings.aggregate([
  { $match: { wind_speed: { $gt: 0 }, power_kw: { $gt: 0 } } },
  { $group: {
      _id: "$turbine_id",
      efficacite_moy: { $avg: { $divide: ["$power_kw", "$wind_speed"] } },
      mesures: { $sum: 1 } } },
  { $sort: { _id: 1 } }
]).toArray());

print("\n=== 3. Énergie produite par jour et par éolienne (somme des kWh de chaque mesure) ===");
printjson(wf.readings.aggregate([
  { $group: {
      _id: { turbine: "$turbine_id",
             jour: { $dateToString: { format: "%Y-%m-%d", date: "$ts" } } },
      energie_kwh: { $sum: "$energy_kwh" },
      mesures: { $sum: 1 } } },
  { $sort: { "_id.turbine": 1, "_id.jour": 1 } }
]).toArray());

print("\n=== 4. Énergie totale exportée depuis le début ===");
printjson(wf.readings.aggregate([
  { $group: { _id: "$turbine_id", energie_kwh: { $sum: "$energy_kwh" } } },
  { $group: { _id: null,
              total_parc_kwh: { $sum: "$energie_kwh" },
              details: { $push: { turbine: "$_id", kwh: "$energie_kwh" } } } }
]).toArray());

print("\n=== Bonus : 5 dernières mesures de T101 (utilise l'index turbine_id + ts) ===");
printjson(wf.readings.find({ turbine_id: "T101" }, { _id: 0, received_at: 0 }).sort({ ts: -1 }).limit(5).toArray());
