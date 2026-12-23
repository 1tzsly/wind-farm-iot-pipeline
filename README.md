# Pipeline IoT d'un parc éolien : MQTT → Redis Streams → MongoDB

> **English summary.** A small IoT data pipeline for a 3-turbine wind farm. Turbines publish JSON over MQTT (Mosquitto);
> an ingestion node flattens the nested messages, replaces missing values with null and writes them into **Redis Streams** (one stream per turbine);
> a storage node consumes them with a consumer group and persists them in **MongoDB**; a query node computes
> four KPIs (average wind speed, production efficiency, daily energy, total exported energy) with aggregation pipelines.
> Three logical nodes, runnable with Docker Compose. Academic project (NoSQL module, OFPPT/CMC), synthetic data.

## Objectif

Simuler la chaîne de données d'un parc de 3 éoliennes (T101, T102, T103) avec des bases **NoSQL** uniquement
(pas de Kafka ni de Spark), et en tirer 4 indicateurs :

1. vitesse moyenne du vent par éolienne et par unité de temps ;
2. efficacité de production (puissance ÷ vitesse du vent) ;
3. énergie produite par jour et par éolienne ;
4. énergie totale exportée depuis le début.

## Architecture

```mermaid
flowchart LR
  T1[T101] & T2[T102] & T3[T103] -->|JSON via MQTT| B[(Mosquitto)]
  B --> N1["NŒUD 1 · Ingestion<br/>aplatissement + nettoyage"]
  N1 -->|XADD| R[("Redis Streams<br/>wind:T101 · wind:T102 · wind:T103")]
  R -->|XREADGROUP · XACK| N2["NŒUD 2 · Stockage"]
  N2 -->|insert_one| M[("MongoDB<br/>wind_farm.readings")]
  M --> N3["NŒUD 3 · Requêtes KPI"]
```

| Nœud | Fichier | Rôle unique |
|---|---|---|
| 1 · Ingestion | `src/node1_ingest.py` | reçoit les messages MQTT, aplatit le JSON imbriqué et renomme les champs, remplace les valeurs manquantes par `null`, dépose dans le stream de l'éolienne |
| 2 · Stockage | `src/node2_store.py` | lit les streams (groupe de consommateurs), écrit dans MongoDB, acquitte |
| 3 · Requêtes | `src/node3_queries.py` | calcule les 4 KPI par agrégation MongoDB |

**Répartition des données.** La clé de partition est l'identifiant de l'éolienne : un stream Redis par turbine
(`wind:T101`, `wind:T102`, `wind:T103`). Les rôles sont aussi répartis entre trois nœuds indépendants qui ne
communiquent que par Redis et MongoDB. C'est une répartition **logique** : il n'y a pas de vrai cluster (non exigé).

## Choix techniques

- **Redis Streams plutôt que Pub/Sub.** Pub/Sub est « tire et oublie » : un message envoyé quand personne n'écoute est perdu.
  Un stream conserve les messages, permet les groupes de consommateurs et l'acquittement (`XACK`) : si le nœud de stockage
  s'arrête, il reprend là où il s'était arrêté.
- **MongoDB pour le long terme.** Les mesures sont déjà du JSON : un document = une mesure, sans transformation.
  Schéma souple et pipeline d'agrégation adaptés aux 4 KPI. Cassandra conviendrait aussi aux séries temporelles,
  mais serait plus lourd à installer et à expliquer pour ce volume.
- **Modèle de données.** Un document par mesure, avec une vraie date `ts` (nécessaire pour grouper par heure ou par jour).
  Index composé `{turbine_id: 1, ts: -1}` : il sert les requêtes par éolienne, les périodes et les « dernières mesures ».
- **Idempotence.** `_id = "<stream>:<id Redis>"` : si un message est rejoué après un crash, MongoDB refuse le doublon.
- **Mise au propre (nœud 1).** Le message du formateur est imbriqué et ses champs ont des noms pénibles à requêter
  (`"Wind speed (m/s)"`, `"# Date and time"`...). Le nœud 1 l'aplatit et le renomme (`FIELD_MAP` dans `src/common.py`) :
  le reste du pipeline ne manipule que `turbine_id`, `row`, `timestamp`, `wind_speed`, `power_kw`, `energy_kwh`.
  Les valeurs manquantes (`null`, mais aussi `NaN` ou `"NaN"` au cas où) deviennent `null`. `$avg` et `$sum` ignorent les `null`.
  Le zéro n'est jamais confondu avec une valeur manquante.

## Le format réel des messages (scripts du formateur)

```json
{ "turbine_id": "T101", "# row": 7,
  "data": { "# Date and time": "2026-11-28 14:03:22.123", "Wind speed (m/s)": 5.123,
            "Energy Export (kWh)": 12.3, "Power (kW)": 49.2 } }
```

Ce que l'analyse du code des scripts montre, et ce que le pipeline en fait :

| Constat | Conséquence dans le projet |
|---|---|
| Les valeurs manquantes sont de vrais `null` JSON (pas `NaN`) : vent ≈ 2–8 %, puissance un peu plus (elle est `null` quand le vent l'est) | nettoyage → `null` ; les agrégations les ignorent ; comptées dans le contrôle qualité |
| `Energy Export (kWh)` = puissance × 0,25 : c'est l'énergie **par mesure** (un message ≈ 15 minutes), **pas un compteur cumulatif** | KPI 3 et 4 = **sommes** de `energy_kwh` |
| L'énergie vaut `0` (jamais `null`) quand la puissance est absente ou négative | les KPI 3 et 4 sont légèrement sous-estimés : à mentionner |
| ≈ 8 % de puissances **négatives** (anomalies, jusqu'à environ −17 kW) | stockées telles quelles ; exclues du KPI 2 (ce n'est pas de la production) |
| Horodatage local, sans fuseau, avec millisecondes | converti en vraie date `ts`, traité comme UTC : jours et heures restent ceux écrits par le générateur |
| 1 message par seconde et par éolienne, avec l'heure réelle | en direct, tout tient dans une seule journée ; pour voir plusieurs jours, utiliser `generator.py --sim-step-min 15` |

## Structure

```
src/common.py          configuration, nettoyage, dates, connexions avec réessais
src/generator.py       simulateur d'éoliennes, même format de message que les scripts du formateur
src/node1_ingest.py    nœud 1
src/node2_store.py     nœud 2
src/node3_queries.py   nœud 3
docs/queries.mongosh.js   les 4 requêtes en mongosh
docker-compose.yml · Dockerfile · mosquitto.conf
```

## Démarrage rapide

### A. Tout avec Docker

> ⚠️ La configuration Docker (`docker-compose.yml`, `Dockerfile`) est fournie à titre indicatif : elle n'a pas été testée de bout en bout.
> Les modes B et C ci-dessous sont les plus sûrs.

```bash
docker compose up -d --build                 # Mosquitto, Redis, MongoDB, nœud 1, nœud 2
docker compose up -d generator               # données simulées (1 jour simulé ≈ 20 s)
docker compose logs -f node1-ingest node2-store
docker compose run --rm node3-queries        # les 4 requêtes
docker compose down                          # arrêt (les données restent dans les volumes ; -v pour les effacer)
```

### B. Hybride : services dans Docker, scripts Python sur ta machine (idéal pour apprendre)

```bash
docker compose up -d mosquitto redis mongo
python -m venv .venv && source .venv/bin/activate      # Windows : .venv\Scripts\activate
pip install -r requirements.txt
cd src
python node1_ingest.py                                  # terminal 1
python node2_store.py                                   # terminal 2
python generator.py --interval 0.2 --sim-step-min 15    # terminal 3
python node3_queries.py                                 # terminal 4
```

### C. Sans Docker (comme en classe)

Installer Mosquitto, Redis et MongoDB, puis lancer les scripts comme en B. Redis n'a pas de version Windows officielle :
utiliser WSL2 ou Docker pour Redis.

### Utiliser les scripts du formateur à la place du simulateur

Ils sont déjà supportés (même topics `wind/turbine/data/T101..T103`, même format). Dans le même environnement :

```bash
pip install numpy "paho-mqtt<2"      # leurs scripts ont besoin de numpy, et de paho-mqtt 1.x
python Turibne_101_Data_Generator.py # un terminal par éolienne (101, 102, 103)
```

Pourquoi `paho-mqtt<2` : leurs scripts appellent `mqtt.Client()` sans argument, ce qui plante avec paho-mqtt 2.x
(`ValueError: Unsupported callback API version`). Mes scripts fonctionnent avec les deux versions.
Avec Docker, les scripts du formateur lancés sur ta machine publient sur `localhost:1883`, que le conteneur Mosquitto expose.
Avec un autre format de message : ajoute ou modifie une ligne de `FIELD_MAP` dans `src/common.py` (et `TURBINES`, `MQTT_TOPIC` si besoin).

## Les 4 requêtes

`python src/node3_queries.py | tee docs/resultats.txt` (ou `docs/queries.mongosh.js` dans mongosh).

| KPI | Méthode |
|---|---|
| 1. Vent moyen par éolienne et par heure | `$group` par `{turbine, heure}` avec `$avg`, date formatée par `$dateToString` |
| 2. Efficacité de production | `$match` vent > 0 et puissance > 0 (pas de division par zéro, pas d'anomalie négative), puis `$avg` de `puissance / vent` |
| 3. Énergie quotidienne | `$group` par `{turbine, jour}` avec `$sum` de `energy_kwh` (énergie par mesure) |
| 4. Énergie totale exportée | `$sum` de `energy_kwh` par éolienne, puis total du parc |

Le script affiche aussi un **contrôle qualité** (nombre de `null`, de puissances négatives) : utile à montrer à l'oral.

## Résultats

Sortie de `python src/node3_queries.py` après quelques minutes de données :

```text
(colle ici ta sortie)
```

Captures d'écran : dossier `docs/screenshots/`.

## Démonstrations utiles

```bash
# Répartition : un stream par éolienne
docker compose exec redis redis-cli XLEN wind:T101
# Tolérance aux pannes : on coupe le nœud 2, Redis garde les messages, MongoDB rattrape ensuite
docker compose stop node2-store
docker compose exec redis redis-cli XINFO GROUPS wind:T101       # le retard (lag) augmente
docker compose start node2-store
docker compose exec -T mongo mongosh --quiet --eval 'db.getSiblingDB("wind_farm").readings.countDocuments({})'
# Deuxième consommateur dans le même groupe : Redis se partage les messages
CONSUMER_NAME=node2b python src/node2_store.py
docker compose exec redis redis-cli XINFO CONSUMERS wind:T101 storage
```

## Limites et pistes d'amélioration

- Une seule instance de Redis et de MongoDB : pas de réplication ni de sharding. Piste : sharder MongoDB sur `turbine_id`.
- MQTT en QoS 0 et broker anonyme : si le nœud 1 est arrêté, les messages sont perdus. Piste : QoS 1, sessions persistantes, authentification.
- Les horodatages du formateur n'ont pas de fuseau : ils sont traités comme UTC, donc les « jours » sont les dates écrites par le générateur.
- Source : l'énergie est mise à 0 quand la puissance manque, ce qui sous-estime légèrement les KPI 3 et 4 (non corrigeable côté pipeline sans inventer de données).
- Piste : collection *time series* MongoDB (5.0+), expiration (TTL) des anciennes données, tableau de bord Grafana.
- Les données sont synthétiques.
