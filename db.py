"""Saving to Supabase: sessions, vitals, events and alerts. No MQTT or web code here.

Every function here blocks while it talks to Supabase, so call them with asyncio.to_thread.
"""
import os
import re
from datetime import datetime, timezone

from dotenv import load_dotenv
from supabase import create_client

load_dotenv()
SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")  # the secret key; never put it in the frontend

client = create_client(SUPABASE_URL, SUPABASE_KEY) if SUPABASE_URL and SUPABASE_KEY else None


def to_iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def to_int(value):
    return None if value is None else round(value)


def band_number(band_id):
    """bands.id is a number, so zigbee2mqtt/band1 -> 1. Returns None if the name has no number."""
    match = re.search(r"\d+$", band_id)
    return int(match.group()) if match else None


# --- Sessions ---
class BandInUse(Exception):
    """Raised when admitting a patient onto a band that's already on someone."""


def get_sessions():
    if client is None:
        return []
    return client.table("sessions").select("*").eq("active", True).execute().data


def active_sessions_on(number):
    return client.table("sessions").select("id, patient_name").eq("band_id", number).eq("active", True).execute().data


def insert_session(details):
    # Sessions need a row in bands first (foreign key). ignore_duplicates leaves an existing band untouched.
    client.table("bands").upsert({"id": details["band_id"], "current_charge": 0, "active": True},
                                 ignore_duplicates=True).execute()
    return client.table("sessions").insert({**details, "active": True}).execute().data[0]


def end_session(session_id):
    client.table("sessions").update({"active": False, "ended_at": datetime.now(timezone.utc).isoformat()}) \
        .eq("id", session_id).execute()


def create_session(details):
    """Admits a patient from the API. details has the sessions columns (band_id, patient_name, ...)."""
    if client is None:
        raise RuntimeError("Supabase isn't configured (check .env)")
    active = active_sessions_on(details["band_id"])
    if active:
        raise BandInUse(f"Band {details['band_id']} is already on {active[0]['patient_name']} (session {active[0]['id']})")
    return insert_session(details)


def start_session(details):
    """A band announced a new patient over MQTT. The band is the source of truth, so any
    session still open on it is ended first. Returns the new session row."""
    if client is None:
        raise RuntimeError("Supabase isn't configured (check .env)")
    for old in active_sessions_on(details["band_id"]):
        end_session(old["id"])
        print(f"Ended session {old['id']} ({old['patient_name']}): band {details['band_id']} has a new patient")
    return insert_session(details)


# --- Readings, events and alerts (all tied to a session) ---
def save_vitals(session_id, sample):
    """Writes one reading to the vitals table."""
    if client is None:
        return
    client.table("vitals").insert({
        "session_id": session_id,
        "heart_rate": to_int(sample.get("hr")),
        "oxygen_sat": to_int(sample.get("spo2")),
        "body_temp": to_int(sample.get("temp")),
        "ecg": to_int(sample.get("ecg")),
        "created_at": to_iso(sample["ts"]),
    }).execute()


def save_events(session_id, name, description):
    if client is None:
        return
    client.table("events").insert({
        "name" : name,
        "description" : description,
        "session_id" : session_id,
    }).execute()


def save_alert(session_id, sample, event):
    """Raised -> new row in alerts marked active. Cleared -> that row is marked resolved."""
    if client is None:
        return
    alert = event["alert"]
    if event["type"] == "raised":
        client.table("alerts").insert({
            "session_id": session_id,
            "type": alert["metric"],  # hr_high, hr_low or spo2_low
            "status": "active",
            "created_at": to_iso(alert["raised_at"]),
        }).execute()
    else:
        # Matched by session and type rather than a saved id, so it still works after a backend restart.
        (client.table("alerts").update({"status": "resolved", "resolved_at": to_iso(sample["ts"])})
         .eq("session_id", session_id).eq("type", alert["metric"]).eq("status", "active").execute())
