"""
generator.py - Simulateur d'éoliennes : publie des mesures JSON sur MQTT.

Il produit le MÊME FORMAT que les scripts du formateur (c'est le contrat d'interface),
avec un code indépendant. On peut donc l'utiliser à leur place pour s'entraîner,
pour le portfolio, ou pour la démo Docker.

Message publié sur  wind/turbine/data/<ID>  (T101, T102, T103) :
    {"turbine_id": "T101", "# row": 7,
     "data": {"# Date and time": "2027-01-01 14:30:00.000", "Wind speed (m/s)": 5.12,
              "Energy Export (kWh)": 12.3, "Power (kW)": 49.2}}

Convention du formateur reproduite ici :
  - chaque message représente un intervalle de 15 minutes : énergie = puissance x 0,25 h ;
  - énergie = 0 si la puissance est absente ou négative ;
  - des valeurs manquantes (null) sur le vent et la puissance ;
  - quelques puissances négatives (anomalies) ;
  - horodatage local, sans fuseau.

Exemples :
    python generator.py                                    # temps réel, 1 message/seconde/éolienne
    python generator.py --interval 0.2 --sim-step-min 15   # démo accélérée : 1 jour simulé ≈ 20 s
    python generator.py --count 500 --seed 42              # 500 envois puis arrêt, reproductible
"""
import argparse
import json
import math
import random
import time
from datetime import datetime, timedelta

import common as c

# Courbe de puissance simplifiée d'une éolienne de 2 MW
RATED_KW = 2000.0      # puissance nominale
CUT_IN = 3.0           # m/s : en dessous, elle ne tourne pas
RATED_SPEED = 12.0     # m/s : à partir d'ici, puissance nominale
CUT_OUT = 25.0         # m/s : au-dessus, arrêt de sécurité
INTERVAL_HOURS = 0.25  # chaque message = 15 minutes (convention du formateur)
ENERGY_MAX = 450.0     # kWh par message (plafond)

# Noms de champs du message (identiques à ceux du formateur)
K_TIME, K_WIND, K_ENERGY, K_POWER = "# Date and time", "Wind speed (m/s)", "Energy Export (kWh)", "Power (kW)"


def power_curve(wind):
    """Puissance (kW) en fonction de la vitesse du vent (m/s)."""
    if wind < CUT_IN or wind >= CUT_OUT:
        return 0.0
    if wind >= RATED_SPEED:
        return RATED_KW
    return RATED_KW * ((wind - CUT_IN) / (RATED_SPEED - CUT_IN)) ** 3


class Turbine:
    """Une éolienne simulée : le vent évolue doucement, la puissance en découle."""

    def __init__(self, turbine_id, rng, mean_wind=6.0, null_rate=0.05, negative_rate=0.08):
        self.id = turbine_id
        self.rng = rng
        self.mean_wind = mean_wind + rng.uniform(-0.5, 0.5)
        self.wind = self.mean_wind
        self.null_rate = null_rate
        self.negative_rate = negative_rate
        self.row = 0

    def maybe_null(self, value):
        return None if self.rng.random() < self.null_rate else value

    def step(self, when):
        """Produit UN message (dict) pour l'instant `when` (datetime)."""
        hour = when.hour + when.minute / 60
        target = self.mean_wind + 1.5 * math.sin(2 * math.pi * (hour - 14) / 24)   # plus de vent l'après-midi
        self.wind = max(0.1, min(25.0, 0.9 * self.wind + 0.1 * target + self.rng.gauss(0, 0.9)))

        wind = self.maybe_null(round(self.wind, 3))
        if wind is None:
            power = None
        else:
            power = power_curve(wind) * (1 + self.rng.gauss(0, 0.02))
            if self.rng.random() < self.negative_rate:          # anomalie : puissance négative (éolienne à l'arrêt)
                power = -self.rng.uniform(0, 15)
            power = self.maybe_null(round(max(-16.0, min(2070.0, power)), 2))

        energy = 0.0 if power is None or power <= 0 else min(power * INTERVAL_HOURS, ENERGY_MAX)

        message = {
            "turbine_id": self.id,
            "# row": self.row,
            "data": {
                K_TIME: when.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                K_WIND: wind,
                K_ENERGY: round(energy, 2),
                K_POWER: power,
            },
        }
        self.row += 1
        return message


def main():
    parser = argparse.ArgumentParser(description="Simulateur d'éoliennes (MQTT)")
    parser.add_argument("--turbines", nargs="+", default=c.TURBINES)
    parser.add_argument("--interval", type=float, default=1.0, help="secondes entre deux envois")
    parser.add_argument("--sim-step-min", type=float, default=0.0,
                        help="minutes SIMULÉES par envoi (0 = heure réelle)")
    parser.add_argument("--start", default="2027-01-01 00:00:00",
                        help="début de l'horloge simulée (si --sim-step-min > 0)")
    parser.add_argument("--null-rate", type=float, default=0.05, help="probabilité de null par mesure")
    parser.add_argument("--count", type=int, default=0, help="nombre d'envois par éolienne (0 = infini)")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    turbines = [Turbine(t, rng, null_rate=args.null_rate) for t in args.turbines]

    client = c.make_mqtt_client("generator")
    c.connect_mqtt(client)
    client.loop_start()

    sim_clock = datetime.fromisoformat(args.start)
    sent = 0
    c.log(f"[generator] publication sur {c.TOPIC_PREFIX}<ID> pour {', '.join(args.turbines)} (Ctrl+C pour arrêter)")
    try:
        while args.count == 0 or sent < args.count:
            if args.sim_step_min > 0:
                when = sim_clock
                sim_clock += timedelta(minutes=args.sim_step_min)
            else:
                when = datetime.now()
            for turbine in turbines:
                client.publish(c.TOPIC_PREFIX + turbine.id, json.dumps(turbine.step(when), indent=4))
            sent += 1
            if sent % 50 == 0:
                c.log(f"[generator] {sent} envois par éolienne (horloge : {when:%Y-%m-%d %H:%M})")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        time.sleep(0.5)                    # laisse partir les derniers messages
        client.loop_stop()
        client.disconnect()
        c.log(f"[generator] arrêté après {sent} envois par éolienne")


if __name__ == "__main__":
    main()
