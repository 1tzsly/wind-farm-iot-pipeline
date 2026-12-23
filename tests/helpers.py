import json


def message(turbine="T101", when="2027-01-01 00:00:00.000", wind=8.0, power=400.0, energy=100.0, row=0):
    """A turbine MQTT payload, in the format the generator publishes."""
    return json.dumps({
        "turbine_id": turbine, "# row": row,
        "data": {"# Date and time": when, "Wind speed (m/s)": wind,
                 "Energy Export (kWh)": energy, "Power (kW)": power},
    })
