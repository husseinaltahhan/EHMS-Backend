"""Fills the dashboard with simulated patients for demos, next to the real boards.

Starts a session for each patient below (on band101-band108, well clear of the real boards), assigns
each one a nurse who is on shift and has room, then sends readings for all of them every second,
just like band_sim.py. Press Ctrl+C to stop: their sessions end and their cards are removed.

Run it while the backend is running:  python demo_patients.py
"""
import json
import random
import threading
import time

import httpx
import paho.mqtt.client as mqtt

from band_sim import make_payload

API = "http://localhost:8000"
MQTT_HOST, MQTT_PORT = "localhost", 1883

# mode is how the readings behave (see band_sim.make_payload): most are fine, a few give the demo some alarms.
PATIENTS = [
    {"band": "band101", "mode": "normal",  "patient_name": "Olivia Chen",      "patient_age": 34, "patient_sex": "Female", "patient_ctas": 4, "chief_complaint": "Sprained ankle"},
    {"band": "band102", "mode": "tachy",   "patient_name": "Robert Fischer",   "patient_age": 58, "patient_sex": "Male",   "patient_ctas": 2, "chief_complaint": "Chest pain and palpitations"},
    {"band": "band103", "mode": "normal",  "patient_name": "Aisha Mohammed",   "patient_age": 7,  "patient_sex": "Female", "patient_ctas": 3, "chief_complaint": "Fever for two days"},
    {"band": "band104", "mode": "hypoxia", "patient_name": "Prithvi Raman Subaraya Prabhu",     "patient_age": 76, "patient_sex": "Male",   "patient_ctas": 2, "chief_complaint": "Shortness of breath"},
    {"band": "band105", "mode": "normal",  "patient_name": "Red Honda",      "patient_age": 26, "patient_sex": "Female", "patient_ctas": 5, "chief_complaint": "Cut on hand"},
    {"band": "band106", "mode": "normal",  "patient_name": "Bob Ross",     "patient_age": 45, "patient_sex": "Male",   "patient_ctas": 3, "chief_complaint": "Abdominal pain"},
    {"band": "band107", "mode": "noisy",   "patient_name": "Jorje Gonzalez",     "patient_age": 19, "patient_sex": "Female", "patient_ctas": 4, "chief_complaint": "Migraine"},
    {"band": "band108", "mode": "normal",  "patient_name": "Kanye West",   "patient_age": 67, "patient_sex": "Male",   "patient_ctas": 3, "chief_complaint": "Dizziness"},
]


def pick_nurses(count):
    """Spreads the patients over the nurses on shift, one at a time, never past a nurse's capacity."""
    nurses = [n for n in httpx.get(f"{API}/nurses").json()["nurses"] if n["on_shift"]]
    demo_bands = {p["band"] for p in PATIENTS}  # left over from a previous run; they get replaced anyway
    room = {n["id"]: n["capacity"] - len([p for p in n["patients"] if p["band_id"] not in demo_bands])
            for n in nurses}
    picks = []
    while len(picks) < count:
        free = [n for n in nurses if room[n["id"]] > 0]
        if not free:
            raise SystemExit("Not enough free nurse slots for every demo patient")
        for nurse in free[:count - len(picks)]:
            room[nurse["id"]] -= 1
            picks.append(nurse)
    return picks


def send_readings(client):
    """Every band sends a reading about once a second, like the real boards."""
    while True:
        for p in PATIENTS:
            client.publish(f"zigbee2mqtt/{p['band']}", json.dumps(make_payload(p["mode"])))
        time.sleep(1 + random.uniform(-0.1, 0.1))


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(MQTT_HOST, MQTT_PORT)
    client.loop_start()
    # Readings start straight away (the cards appear), while the sessions are created one by one below.
    threading.Thread(target=send_readings, args=(client,), daemon=True).start()

    try:
        for p, nurse in zip(PATIENTS, pick_nurses(len(PATIENTS))):
            details = {k: v for k, v in p.items() if k not in ("band", "mode")}
            res = httpx.post(f"{API}/patients/{p['band']}/session", json={**details, "nurse_id": nurse["id"]},
                             timeout=30)
            res.raise_for_status()
            print(f"{p['band']}: {p['patient_name']} ({p['mode']}) -> nurse {nurse['name']}")
        print("All demo patients are in. Ctrl+C to stop and clear them.")
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        for p in PATIENTS:
            httpx.delete(f"{API}/bands/{p['band']}")  # ends the session and removes the card
        print("Demo patients cleared.")
    finally:
        client.loop_stop()


if __name__ == "__main__":
    main()
