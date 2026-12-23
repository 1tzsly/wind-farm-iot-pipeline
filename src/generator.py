"""Wind turbine simulator: publishes JSON readings over MQTT.

Message published on  wind/turbine/data/<ID>  (T101, T102, T103):
    {"turbine_id": "T101", "# row": 7,
     "data": {"# Date and time": "2027-01-01 14:30:00.000", "Wind speed (m/s)": 5.12,
              "Energy Export (kWh)": 12.3, "Power (kW)": 49.2}}

Each message stands for a 15-minute interval (energy = power x 0.25 h). Energy is 0 when
power is missing or negative. Wind and power are sometimes null, power is sometimes
negative (anomaly), and timestamps carry no timezone.

    python generator.py                                    # real time, 1 message/s/turbine
    python generator.py --interval 0.2 --sim-step-min 15   # fast demo: 1 simulated day in ~20 s
    python generator.py --count 500 --seed 42              # reproducible, then stop
"""
import argparse
import json
import math
import random
import time
from datetime import datetime, timedelta

import common as c

# Simplified power curve of a 2 MW turbine
RATED_KW = 2000.0      # rated power
CUT_IN = 3.0           # m/s: below this it does not turn
RATED_SPEED = 12.0     # m/s: rated power from here
CUT_OUT = 25.0         # m/s: safety stop above this
INTERVAL_HOURS = 0.25  # one message = 15 minutes
ENERGY_MAX = 450.0     # kWh per message (cap)
CLOCK_TOPIC = "wind/sim/clock"   # retained: next simulated instant

# Field names of the message
K_TIME, K_WIND, K_ENERGY, K_POWER = "# Date and time", "Wind speed (m/s)", "Energy Export (kWh)", "Power (kW)"


def power_curve(wind):
    """Power (kW) for a wind speed (m/s)."""
    if wind < CUT_IN or wind >= CUT_OUT:
        return 0.0
    if wind >= RATED_SPEED:
        return RATED_KW
    return RATED_KW * ((wind - CUT_IN) / (RATED_SPEED - CUT_IN)) ** 3


class Turbine:
    """One simulated turbine: wind drifts slowly and power follows from it."""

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
        """Build ONE message (dict) for the instant `when` (datetime)."""
        hour = when.hour + when.minute / 60
        target = self.mean_wind + 1.5 * math.sin(2 * math.pi * (hour - 14) / 24)   # windier in the afternoon
        self.wind = max(0.1, min(25.0, 0.9 * self.wind + 0.1 * target + self.rng.gauss(0, 0.9)))

        wind = self.maybe_null(round(self.wind, 3))
        if wind is None:
            power = None
        else:
            power = power_curve(wind) * (1 + self.rng.gauss(0, 0.02))
            if self.rng.random() < self.negative_rate:          # anomaly: negative power (turbine idle)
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
    parser = argparse.ArgumentParser(description="Wind turbine simulator (MQTT)")
    parser.add_argument("--turbines", nargs="+", default=c.TURBINES)
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between two sends")
    parser.add_argument("--sim-step-min", type=float, default=0.0,
                        help="SIMULATED minutes per send (0 = real time)")
    parser.add_argument("--start", help="start of the simulated clock (default: resume where the last run "
                                        "stopped, else 2027-01-01 00:00:00)")
    parser.add_argument("--null-rate", type=float, default=0.05, help="probability of a null measurement")
    parser.add_argument("--count", type=int, default=0, help="messages per turbine (0 = endless)")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    turbines = [Turbine(t, rng, null_rate=args.null_rate) for t in args.turbines]

    client = c.make_mqtt_client("generator")
    saved = {}
    client.on_connect = lambda cl, *_: cl.subscribe(CLOCK_TOPIC, qos=1)
    client.on_message = lambda cl, userdata, msg: saved.update(clock=msg.payload.decode())
    c.connect_mqtt(client)
    client.loop_start()

    start = args.start
    if args.sim_step_min > 0 and not start:
        time.sleep(1.0)                    # the broker sends the retained clock right away
        start = saved.get("clock")
    sim_clock = datetime.fromisoformat(start or "2027-01-01 00:00:00")
    client.unsubscribe(CLOCK_TOPIC)
    sent = 0
    c.log(f"[generator] publishing on {c.TOPIC_PREFIX}<ID> for {', '.join(args.turbines)} (Ctrl+C to stop)")
    try:
        while args.count == 0 or sent < args.count:
            if args.sim_step_min > 0:
                when = sim_clock
                sim_clock += timedelta(minutes=args.sim_step_min)
            else:
                when = datetime.now()
            for turbine in turbines:
                client.publish(c.TOPIC_PREFIX + turbine.id, json.dumps(turbine.step(when), indent=4), qos=1)
            if args.sim_step_min > 0:
                client.publish(CLOCK_TOPIC, sim_clock.isoformat(), qos=1, retain=True)
            sent += 1
            if sent % 50 == 0:
                c.log(f"[generator] {sent} messages per turbine (clock: {when:%Y-%m-%d %H:%M})")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        time.sleep(0.5)                    # let the last messages leave
        client.loop_stop()
        client.disconnect()
        c.log(f"[generator] stopped after {sent} messages per turbine")


if __name__ == "__main__":
    main()
