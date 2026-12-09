"""Fake band simulator: publishes vitals to the MQTT broker.

Like the real band, it only sends vitals: a nurse starts the session from the band's page on the dashboard.
With --admit it first sends a session_start carrying the patient's details, which starts a session itself.

Usage: python band_sim.py [--host localhost] [--band band1] [--mode normal|tachy|hypoxia|noisy]
                          [--admit [--name "Jane Doe"] [--age 70] [--sex Female] [--mrn 123456] [--ctas 3]]
"""
import argparse
import json
import random
import time

import paho.mqtt.client as mqtt

# Demo patients so each band has someone on it; override any field with --name, --age, etc.
DEFAULT_PATIENTS = {
    "band1": {"name": "John Doe", "sex": "Male", "age": 45},
    "band2": {"name": "Mahir Jr", "sex": "Male", "age": 5},
    "band3": {"name": "Peter Griffyn", "sex": "Male", "age": 35},
    "band4": {"name": "Jane Doe", "sex": "Female", "age": 70},
    "band5": {"name": "Miley Cirus", "sex": "Female", "age": 37},
}


def make_payload(mode: str) -> dict:
    p = {"hr": random.gauss(75, 4), "spo2": random.gauss(97, 1), "quality": 0.9, "contact": True, "battery": 85}
    if mode == "tachy":
        p["hr"] = random.gauss(150, 5)
    elif mode == "hypoxia":
        p["spo2"] = random.gauss(86, 1.5)
    elif mode == "noisy":
        p.update(hr=random.uniform(30, 220), quality=0.1)
    return p


def make_session_start(a) -> dict:
    patient = dict(DEFAULT_PATIENTS.get(a.band, {"name": f"Unknown ({a.band})", "sex": "Unknown", "age": 0}))
    for field in ("name", "sex", "age", "mrn", "ctas"):
        if getattr(a, field) is not None:
            patient[field] = getattr(a, field)
    return {"type": "session_start", "patient": patient}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=1883)
    ap.add_argument("--band", default="band1")
    ap.add_argument("--mode", default="tachy", choices=["normal", "tachy", "hypoxia", "noisy"])
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--admit", action="store_true", help="start a session from the simulator (old behaviour)")
    ap.add_argument("--name")
    ap.add_argument("--age", type=int)
    ap.add_argument("--sex")
    ap.add_argument("--mrn", type=int, help="medical record number")
    ap.add_argument("--ctas", type=int, choices=[1, 2, 3, 4, 5], help="triage level, 1 = most urgent")
    a = ap.parse_args()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(a.host, a.port)
    client.loop_start()
    topic = f"zigbee2mqtt/{a.band}"

    if a.admit:
        # qos=1: the broker confirms it got the message, so the session start isn't silently lost.
        start = make_session_start(a)
        client.publish(topic, json.dumps(start), qos=1).wait_for_publish()
        print(f"started session on {topic}: {start['patient']}")

    print(f"publishing {a.mode} to {topic}")
    while True:
        client.publish(topic, json.dumps(make_payload(a.mode)))
        time.sleep(a.interval)


if __name__ == "__main__":
    main()
