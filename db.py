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
def get_sessions():
    if client is None:
        return []
    return client.table("sessions").select("*").eq("active", True).execute().data


def end_session(session_id):
    client.table("sessions").update({"active": False, "ended_at": datetime.now(timezone.utc).isoformat()})         .eq("id", session_id).execute()


def start_session(details):
    """Starts a session for a patient on a band. details has the sessions columns (band_id, patient_name, ...).
    A band holds one patient at a time, so any session still open on it is ended first. Returns the new row."""
    if client is None:
        raise RuntimeError("Supabase isn't configured (check .env)")
    old = client.table("sessions").select("id").eq("band_id", details["band_id"]).eq("active", True).execute().data
    for row in old:
        end_session(row["id"])
    # Sessions need a row in bands first (foreign key). ignore_duplicates leaves an existing band untouched.
    client.table("bands").upsert({"id": details["band_id"], "current_charge": 0, "active": True},
                                 ignore_duplicates=True).execute()
    return client.table("sessions").insert({**details, "active": True}).execute().data[0]


def update_session(session_id, fields):
    """Changes some of a session's columns (patient details, notes, nurse). Returns the updated row."""
    return client.table("sessions").update(fields).eq("id", session_id).execute().data[0]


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


# --- Patient detail page ---
def get_session(session_id):
    rows = client.table("sessions").select("*").eq("id", session_id).execute().data
    return rows[0] if rows else None




def recent_vitals(session_id, since_ts):
    """The session's readings since since_ts, oldest first."""
    return (client.table("vitals").select("created_at, heart_rate, oxygen_sat")
            .eq("session_id", session_id).gte("created_at", to_iso(since_ts))
            .order("created_at").execute().data)


# --- Nurses ---
def get_nurses():
    return client.table("nurses").select("*").order("id").execute().data


def add_nurse(details):
    return client.table("nurses").insert(details).execute().data[0]


def unassign_nurse(nurse_id, active_only):
    """Takes a nurse off their patients' sessions: just the current patients (active_only),
    or every session that mentions them (needed before the nurse row can be deleted)."""
    query = client.table("sessions").update({"nurse_id": None}).eq("nurse_id", nurse_id)
    if active_only:
        query = query.eq("active", True)
    query.execute()
    if not active_only:
        client.table("sessions").update({"notes_updated_by": None}).eq("notes_updated_by", nurse_id).execute()


def set_on_shift(nurse_id, on_shift):
    """Needs the on_shift column on nurses (see the README)."""
    row = client.table("nurses").update({"on_shift": on_shift}).eq("id", nurse_id).execute().data[0]
    if not on_shift:
        unassign_nurse(nurse_id, active_only=True)  # their patients go back to the waiting list
    return row


def delete_nurse(nurse_id):
    unassign_nurse(nurse_id, active_only=False)
    client.table("nurses").delete().eq("id", nurse_id).execute()
