"""
NŒUD 3 - REQUÊTES : les 4 KPI demandés, en agrégations MongoDB.

    python node3_queries.py                 # vent moyen par heure
    python node3_queries.py --unit day      # vent moyen par jour
    python node3_queries.py --last 10       # + 10 dernières mesures par éolienne
    python node3_queries.py | tee ../docs/resultats.txt   # garder les résultats pour le rapport

Les noms de champs viennent de common.FIELDS.
Les valeurs null (données manquantes) sont ignorées par $avg et $sum.
"""
import argparse

import common as c

F = c.FIELDS


def ref(key):
    """Référence MongoDB vers un champ : 'wind' -> '$wind_speed'."""
    return "$" + F[key]


def pipeline_avg_wind(unit="hour"):
    """KPI 1 - vitesse moyenne du vent par éolienne et par heure (ou par jour)."""
    fmt = "%Y-%m-%d %H:00" if unit == "hour" else "%Y-%m-%d"
    return [
        {"$group": {"_id": {"turbine": ref("turbine"),
                            "periode": {"$dateToString": {"format": fmt, "date": "$ts"}}},
                    "vent_moyen": {"$avg": ref("wind")},
                    "mesures": {"$sum": 1}}},
        {"$sort": {"_id.turbine": 1, "_id.periode": 1}},
    ]


def pipeline_efficiency():
    """KPI 2 - efficacité de production = puissance / vitesse du vent (kW par m/s).
    On ne garde que la production réelle : vent > 0 (pas de division par zéro) et puissance > 0
    (les puissances négatives sont des anomalies / de la consommation, pas de la production)."""
    return [
        {"$match": {F["wind"]: {"$gt": 0}, F["power"]: {"$gt": 0}}},
        {"$group": {"_id": ref("turbine"),
                    "efficacite_moy": {"$avg": {"$divide": [ref("power"), ref("wind")]}},
                    "mesures": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ]


def pipeline_daily_energy():
    """KPI 3 - énergie produite par jour et par éolienne (somme des kWh de chaque mesure)."""
    day = {"$dateToString": {"format": "%Y-%m-%d", "date": "$ts"}}
    return [
        {"$group": {"_id": {"turbine": ref("turbine"), "jour": day},
                    "energie_kwh": {"$sum": ref("energy")},
                    "mesures": {"$sum": 1}}},
        {"$sort": {"_id.turbine": 1, "_id.jour": 1}},
    ]


def pipeline_total_exported():
    """KPI 4 - énergie totale exportée depuis le début, par éolienne (puis total du parc)."""
    return [
        {"$group": {"_id": ref("turbine"), "energie_kwh": {"$sum": ref("energy")}}},
        {"$sort": {"_id": 1}},
    ]


# ---------------------------------------------------------------------------
# Affichage
# ---------------------------------------------------------------------------
def fmt(value):
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:,.2f}"
    return str(value)


def print_table(title, headers, rows):
    print(f"\n=== {title} ===")
    table = [[fmt(v) for v in row] for row in rows]
    widths = [max([len(h)] + [len(r[i]) for r in table]) for i, h in enumerate(headers)]
    print("  ".join(h.ljust(w) for h, w in zip(headers, widths)))
    print("  ".join("-" * w for w in widths))
    for row in table:
        print("  ".join(v.ljust(w) for v, w in zip(row, widths)))
    if not table:
        print("(aucun résultat : y a-t-il des données dans MongoDB ?)")


def main():
    parser = argparse.ArgumentParser(description="KPI du parc éolien (MongoDB)")
    parser.add_argument("--unit", choices=["hour", "day"], default="hour", help="unité du KPI 1")
    parser.add_argument("--last", type=int, default=5, help="nombre de dernières mesures par éolienne")
    args = parser.parse_args()

    col = c.connect_mongo()

    # 0. Contrôle qualité : ce que le nettoyage et les anomalies représentent
    print(f"\n=== 0. Contrôle qualité ===\nMesures stockées : {col.estimated_document_count()}")
    print(f"  vitesse du vent manquante (null) : {col.count_documents({F['wind']: None})}")
    print(f"  puissance manquante (null)       : {col.count_documents({F['power']: None})}")
    print(f"  puissance négative (anomalie)    : {col.count_documents({F['power']: {'$lt': 0}})}  -> exclue du KPI 2")
    print("  note : la source met l'énergie à 0 quand la puissance est absente ou négative,")
    print("         donc les KPI 3 et 4 sont légèrement sous-estimés.")

    # 1. Vitesse moyenne du vent par éolienne et par heure/jour
    rows = [(d["_id"]["turbine"], d["_id"]["periode"], d["vent_moyen"], d["mesures"])
            for d in col.aggregate(pipeline_avg_wind(args.unit))]
    print_table(f"1. Vitesse moyenne du vent (m/s) par éolienne et par {'heure' if args.unit == 'hour' else 'jour'}",
                ["éolienne", "période", "vent moyen", "mesures"], rows)

    # 2. Efficacité de production
    rows = [(d["_id"], d["efficacite_moy"], d["mesures"]) for d in col.aggregate(pipeline_efficiency())]
    print_table("2. Efficacité de production = puissance / vent (kW par m/s)",
                ["éolienne", "efficacité moy.", "mesures"], rows)

    # 3. Énergie produite par jour
    rows = [(d["_id"]["turbine"], d["_id"]["jour"], d["energie_kwh"], d["mesures"])
            for d in col.aggregate(pipeline_daily_energy())]
    print_table("3. Énergie produite par jour et par éolienne (kWh)",
                ["éolienne", "jour", "énergie kWh", "mesures"], rows)

    # 4. Énergie totale exportée depuis le début
    rows = [(d["_id"], d["energie_kwh"]) for d in col.aggregate(pipeline_total_exported())]
    print_table("4. Énergie totale exportée depuis le début (kWh)", ["éolienne", "énergie kWh"], rows)
    if rows:
        print(f"TOTAL PARC : {sum(v for _, v in rows):,.2f} kWh")

    # Bonus : dernières mesures (utilise l'index turbine_id + ts)
    if args.last > 0:
        print(f"\n=== Dernières mesures ({args.last} par éolienne) ===")
        for turbine in sorted(col.distinct(F["turbine"])):
            for doc in col.find({F["turbine"]: turbine}, {"_id": 0, "received_at": 0}).sort("ts", -1).limit(args.last):
                print(turbine, doc)


if __name__ == "__main__":
    main()
