"""EHMS backend: band sends vitals over MQTT -> detector checks them -> dashboard gets them over WebSocket -> saved to Supabase."""
import asyncio
import json
import time
from datetime import datetime
from contextlib import asynccontextmanager

import paho.mqtt.client as mqtt
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

import db
from detector import THRESHOLDS, Detector

# --- Settings ---
MQTT_HOST = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "zigbee2mqtt/+"  # + means "any band"
HISTORY_S = 10 * 60           # how much heart-rate history the patient page shows

# --- State (lives in memory) ---
sessions = {}                         # band number -> active session row (patient details + Supabase id)
active_alerts = {}                    # (band_id, metric) -> alert
latest_samples = {}                   # band_id -> most recent sample, so new dashboards start filled in
last_good = {}                        # band_id -> last real (non-zero) hr and spo2, shown when the sensor misses one
dashboards = set()                    # open WebSocket connections
detector = Detector()


def age_group(age):
    """Which detector thresholds to use. Placeholder cut-offs: confirm with clinical stakeholders."""
    if age is None:
        return "adult"
    if age < 1:
        return "infant"
    if age < 13:
        return "child"
    if age < 65:
        return "adult"
    return "elderly"


async def save(what, fn, *args):
    """Runs a Supabase write without blocking the server. A failed write is logged, never fatal."""
    try:
        await asyncio.to_thread(fn, *args)
    except Exception as e:
        print(f"couldn't save {what}: {e}")


# --- Sending to the dashboard ---
async def broadcast(message):
    for ws in list(dashboards):
        try:
            await ws.send_json(message)
        except Exception:
            dashboards.discard(ws)


# --- Sessions: which patient is on which band ---
# Nurses start and stop sessions from the patient page (see the /patients/{band_id}/session endpoints).
def band_name(number):
    return f"band{number}"  # the name bands use over MQTT, e.g. zigbee2mqtt/band1


def patient_info(session):
    """The patient details sent along with every reading, so the cards show who is on the band."""
    if not session:
        return None
    return {"name": session["patient_name"], "sex": session.get("patient_sex"), "age": session.get("patient_age")}


async def announce_patient(number, reset):
    """Tells the dashboards who is on a band now. reset=True also wipes the band's live state
    (alerts, alarm timers, heart-rate chart), so the next patient starts from a clean slate."""
    band_id = band_name(number)
    if reset:
        last_good.pop(band_id, None)
        for state in (active_alerts, detector.active, detector.breach_since):
            for key in [k for k in state if k[0] == band_id]:
                del state[key]
    patient = patient_info(sessions.get(number))
    if band_id in latest_samples:
        latest_samples[band_id]["patient"] = patient
    await broadcast({"type": "patient", "band_id": band_id, "patient": patient, "reset": reset})


async def start_session(number, details):
    """Puts a new patient on a band. Any session still open on the band is ended first.
    Raises if Supabase can't save it; the patient is still tracked locally either way."""
    # Switch the band to the new patient straight away. Supabase takes a moment to create the session,
    # and readings that arrive meanwhile must wait for its id, not get saved under the previous patient.
    session = {**details, "band_id": number, "id": None, "active": True, "ready": asyncio.Event()}
    sessions[number] = session
    await announce_patient(number, reset=True)
    try:
        session.update(await asyncio.to_thread(db.start_session, {**details, "band_id": number}))
    finally:
        session["ready"].set()
    print(f"Session {session['id']} started on {band_name(number)}: {session['patient_name']}")
    return session


async def handle_session_start(message):
    """band_sim.py --admit announces a patient over MQTT instead of a nurse starting the session."""
    number = db.band_number(message["band_id"])
    patient = message.get("patient") or {}
    if number is None or not patient.get("name"):
        print(f"ignoring session_start on {message['band_id']}: needs a numbered band and a patient name")
        return
    details = {"patient_name": patient["name"], "patient_age": patient.get("age"),
               "patient_sex": patient.get("sex"), "patient_mrn": patient.get("mrn"),
               "patient_ctas": patient.get("ctas")}
    try:
        await start_session(number, details)
    except Exception as e:
        # Keep tracking the patient locally so the dashboard still works; readings just won't be saved.
        print(f"couldn't save session for {message['band_id']}: {e}")


# --- The core flow: one reading in, alerts out ---
HELD_FIELDS = ("hr", "spo2")


def hold_last_values(sample):
    """The sensor sometimes misses a reading and sends 0 or nothing. Show the band's last real value
    instead, until a new one arrives. Returns the fields that were filled in this way."""
    good = last_good.setdefault(sample["band_id"], {})
    held = []
    for field in HELD_FIELDS:
        if sample.get(field):          # a real, non-zero reading: remember it
            good[field] = sample[field]
        elif field in good:            # missing or 0: repeat the last real one
            sample[field] = good[field]
            held.append(field)
    return held


async def handle_sample(sample):
    session = sessions.get(db.band_number(sample["band_id"]))
    sample["held"] = hold_last_values(sample)  # the dashboard shows these; nothing else treats them as new
    sample["patient"] = patient_info(session)
    latest_samples[sample["band_id"]] = sample
    await broadcast({"type": "sample", "sample": sample})
    if not session:
        return  # nobody on this band: show the readings, but don't alarm or save anything
    if session.get("ready"):
        await session["ready"].wait()  # the session is still being created in Supabase
    session_id = session["id"]

    # Alarms and the database only get real readings: a repeated value is left out, not counted twice.
    measured = {**sample, **{field: None for field in sample["held"]}}

    for event in detector.process(measured, age_group(session.get("patient_age"))):
        key = (event["alert"]["band_id"], event["alert"]["metric"])
        if event["type"] == "raised":
            active_alerts[key] = event["alert"]
        else:
            active_alerts.pop(key, None)
        print(f"ALERT {event['type']}: {event['alert']}")
        await broadcast(event)
        if session_id:
            await save("event", db.save_events, session_id, event["type"], event["alert"])
            await save("alert", db.save_alert, session_id, sample, event)

    # Save to Supabase last, so a slow or offline database never delays the dashboard.
    if session_id:
        await save("vitals", db.save_vitals, session_id, measured)


# --- Listening to the bands over MQTT ---
# Zigbee2MQTT names the real band's values after the Zigbee endpoint they come from
# (BAND1_ZIGBEE.ino: heart rate on endpoint 10, SpO2 on endpoint 11). Map them to our names.
ZIGBEE_FIELDS = {"analog_in_count_10": "hr", "analog_in_percentage_11": "spo2"}


def parse_payload(topic, payload):
    """Turns an MQTT message into a dict. Accepts both band_sim.py's format and the real band's."""
    data = json.loads(payload)
    for zigbee_name, our_name in ZIGBEE_FIELDS.items():
        if zigbee_name in data:
            data[our_name] = data.pop(zigbee_name)
    # The real band sends 0 when it has no valid reading. That means "missed", not a heart rate of 0:
    # handle_sample shows the last real value instead (see hold_last_values).
    for field in HELD_FIELDS:
        if data.get(field) == 0:
            data[field] = None
    # zigbee2mqtt/Band1 -> band1. Lowercase so "Band1" and "band1" are the same band everywhere.
    data["band_id"] = topic.split("/")[-1].lower()
    data.setdefault("ts", time.time())
    return data


def start_mqtt(loop):
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    def on_connect(c, userdata, flags, reason_code, properties):
        print(f"MQTT connected, listening on {MQTT_TOPIC}")
        c.subscribe(MQTT_TOPIC, qos=1)  # qos=1 so session_start messages aren't dropped

    def on_message(c, userdata, msg):
        try:
            message = parse_payload(msg.topic, msg.payload)
        except Exception as e:
            print(f"bad message on {msg.topic}: {e}")
            return
        handler = handle_session_start if message.get("type") == "session_start" else handle_sample
        # paho runs on its own thread; this hands the message over to FastAPI's thread.
        asyncio.run_coroutine_threadsafe(handler(message), loop)

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(MQTT_HOST, MQTT_PORT)
    client.loop_start()
    return client


# --- Web server ---
@asynccontextmanager
async def lifespan(app):
    # Pick up patients admitted before a restart, so their readings keep being saved.
    try:
        for session in await asyncio.to_thread(db.get_sessions):
            sessions[session["band_id"]] = session
        print(f"Loaded {len(sessions)} active session(s) from Supabase")
    except Exception as e:
        print(f"couldn't load sessions from Supabase: {e}")
    client = start_mqtt(asyncio.get_running_loop())  # runs when the server starts
    yield
    client.loop_stop()                                # runs when the server stops


app = FastAPI(title="EHMS Backend", lifespan=lifespan)
# The dashboard runs on a different port (Vite, 5173), so the browser needs permission to call this API.
app.add_middleware(CORSMiddleware, allow_origin_regex=r"http://(localhost|127\.0\.0\.1)(:\d+)?",
                   allow_methods=["*"], allow_headers=["*"])


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/alerts")
async def list_alerts():
    return list(active_alerts.values())


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    # Catch the new dashboard up on everything it missed before it connected.
    await ws.send_json({"type": "snapshot",
                        "samples": list(latest_samples.values()),
                        "alerts": list(active_alerts.values())})
    dashboards.add(ws)
    try:
        while True:
            await ws.receive_text()  # keeps the connection open
    except WebSocketDisconnect:
        dashboards.discard(ws)

@app.delete("/bands/{band_id}")
async def remove_band(band_id: str):
    """Remove button on a disconnected band's card: forgets its last reading and ends any session on it.
    The card comes back by itself, as a free band, with the band's next reading."""
    band_id = band_id.lower()
    number = db.band_number(band_id)
    session = sessions.pop(number, None) if number is not None else None
    last_good.pop(band_id, None)
    if latest_samples.pop(band_id, None) is None and not session:
        raise HTTPException(status_code=404, detail=f"No card for {band_id}")
    if session:
        # The patient left with the band, so their session ends too (and they drop off the Nurses tab).
        await announce_patient(number, reset=True)
        if session.get("id"):
            await save("session end", db.end_session, session["id"])
    await broadcast({"type": "removed", "band_id": band_id})
    return {"removed": band_id}


@app.get("/patients")
async def get_patients():
    try:
        sessions = await asyncio.to_thread(db.get_sessions)
        patients = []
        for session in sessions:
            patients.append({
                "name": session["patient_name"],
                "age": session["patient_age"],
                "sex": session["patient_sex"],
                "admitted_at": session["created_at"],
            })
        return patients
    except Exception as e:
        print(f"Error retrieving patients: {e}")
        return {"error": f"Could not retrieve patients. {e}"}


# --- Patient page: view, start, edit and stop a band's session ---
class PatientUpdate(BaseModel):
    """Fields a nurse can change on the patient page. Only the fields sent are changed."""
    patient_name: str | None = Field(None, min_length=1)
    patient_age: int | None = Field(None, ge=0)
    patient_sex: str | None = None
    patient_mrn: int | None = None                        # medical record number
    patient_ctas: int | None = Field(None, ge=1, le=5)    # triage level, 1 = most urgent
    nurse_id: int | None = None
    chief_complaint: str | None = None
    triage_notes: str | None = None


class NewPatient(PatientUpdate):
    patient_name: str = Field(min_length=1)  # the one field a new session needs


def band_number_of(band_id):
    number = db.band_number(band_id)
    if number is None:
        raise HTTPException(status_code=400, detail=f"{band_id} isn't a band name like band1")
    return number


@app.get("/patients/{band_id}")
async def get_patient(band_id: str):
    """Everything the patient page needs apart from live readings, which come over /ws.
    session is null when nobody is on the band, so the page offers to start one."""
    number = band_number_of(band_id)
    session = sessions.get(number)

    def load():
        nurses = db.get_nurses()
        if not session or not session.get("id"):
            return None, nurses, []
        return db.get_session(session["id"]), nurses, db.recent_vitals(session["id"], time.time() - HISTORY_S)
    try:
        row, nurse_rows, vitals = await asyncio.to_thread(load)
    except Exception as e:
        print(f"couldn't load patient {band_id}: {e}")
        raise HTTPException(status_code=502, detail="Could not load patient from Supabase")
    if session and not row:  # Supabase was down when the session started: show what we have locally
        row = {k: v for k, v in session.items() if k != "ready"}
    nurses = {n["id"]: n["name"] for n in nurse_rows}
    assigned = row.get("nurse_id") if row else None

    return {
        "session": row,
        "nurse": nurses.get(row.get("nurse_id")) if row else None,
        "notes_updated_by": nurses.get(row.get("notes_updated_by")) if row else None,
        # For the "assigned nurse" picker: nurses on shift, plus whoever is assigned now.
        "nurses": [{"id": n["id"], "name": n["name"]} for n in nurse_rows
                   if n.get("on_shift", True) or n["id"] == assigned],
        "limits": THRESHOLDS[age_group(session["patient_age"] if session else None)],
        "history": [{"ts": datetime.fromisoformat(v["created_at"]).timestamp(),
                     "hr": v["heart_rate"], "spo2": v["oxygen_sat"]} for v in vitals],
    }


@app.post("/patients/{band_id}/session", status_code=201)
async def start_patient_session(band_id: str, patient: NewPatient):
    """Start Session button: puts a new patient on the band, starting from a clean slate."""
    number = band_number_of(band_id)
    try:
        await start_session(number, patient.model_dump())  # fields left out are saved as empty
    except Exception as e:
        print(f"couldn't start session on {band_id}: {e}")
        sessions.pop(number, None)
        await announce_patient(number, reset=True)
        raise HTTPException(status_code=502, detail="Could not save the session to Supabase")
    return await get_patient(band_id)


@app.put("/patients/{band_id}")
async def update_patient(band_id: str, update: PatientUpdate):
    """Edit button: changes the patient's details and/or notes."""
    session = sessions.get(band_number_of(band_id))
    if not session or not session.get("id"):
        raise HTTPException(status_code=404, detail=f"No saved session on {band_id}")
    fields = update.model_dump(exclude_unset=True)
    if "chief_complaint" in fields or "triage_notes" in fields:
        # No logins yet, so note edits are credited to the patient's assigned nurse.
        fields["notes_updated_at"] = datetime.now().astimezone().isoformat()
        fields["notes_updated_by"] = fields.get("nurse_id", session.get("nurse_id"))
    try:
        row = await asyncio.to_thread(db.update_session, session["id"], fields)
    except Exception as e:
        print(f"couldn't update patient on {band_id}: {e}")
        raise HTTPException(status_code=502, detail="Could not save the changes to Supabase")
    session.update(row)
    await announce_patient(session["band_id"], reset=False)  # cards pick up a new name or age straight away
    return await get_patient(band_id)


@app.delete("/patients/{band_id}/session")
async def stop_patient_session(band_id: str):
    """Stop Session button: ends the session and clears the band, ready for the next patient.
    The ended session's readings stay in Supabase as its record, but nothing on screen shows them again."""
    number = band_number_of(band_id)
    session = sessions.pop(number, None)
    if not session:
        raise HTTPException(status_code=404, detail=f"No active session on {band_id}")
    await announce_patient(number, reset=True)
    if session.get("id"):
        await save("session end", db.end_session, session["id"])
    print(f"Session {session.get('id')} on {band_name(number)} stopped")
    return await get_patient(band_id)


# --- Nurses tab ---
def patient_summary(session):
    """The few patient details a nurse card shows."""
    return {
        "band_id": band_name(session["band_id"]),  # same name as the live readings use, so they match up
        "name": session["patient_name"],
        "age": session["patient_age"],
        "sex": session["patient_sex"],
        "ctas": session["patient_ctas"],
        "checked_in": session["created_at"],
    }


@app.get("/nurses")
async def get_nurses():
    """Every nurse with the active patients assigned to them, plus the patients nobody is assigned to yet."""
    try:
        nurses, active = await asyncio.gather(asyncio.to_thread(db.get_nurses), asyncio.to_thread(db.get_sessions))
    except Exception as e:
        print(f"couldn't load nurses: {e}")
        raise HTTPException(status_code=502, detail="Could not load nurses from Supabase")

    return {
        "nurses": [{
            "id": nurse["id"],
            "name": nurse["name"],
            "badge_number": nurse["badge_number"],
            "capacity": nurse["capacity"] or 0,
            # Optional columns: until they're added to the nurses table, everyone counts as on shift.
            "on_shift": nurse.get("on_shift", True),
            "shift_start": nurse.get("shift_start"),
            "role": nurse.get("role"),
            "patients": [patient_summary(s) for s in active if s["nurse_id"] == nurse["id"]],
        } for nurse in nurses],
        "unassigned": [patient_summary(s) for s in active if s["nurse_id"] is None],
    }


class NewNurse(BaseModel):
    name: str = Field(min_length=1)
    badge_number: str | None = None
    capacity: int = Field(4, ge=1, le=20)  # how many patients they can take


class Shift(BaseModel):
    on_shift: bool


def local_unassign(nurse_id):
    """Keeps the in-memory sessions in step after a nurse is taken off their patients."""
    for session in sessions.values():
        if session.get("nurse_id") == nurse_id:
            session["nurse_id"] = None


async def nurse_change(what, fn, *args):
    """Runs a nurses-table change, turning a Supabase failure into an error the page can show."""
    try:
        return await asyncio.to_thread(fn, *args)
    except Exception as e:
        print(f"couldn't {what}: {e}")
        if "on_shift" in str(e):
            raise HTTPException(status_code=400, detail="The nurses table needs an on_shift column first")
        raise HTTPException(status_code=502, detail=f"Could not {what}")


@app.post("/nurses", status_code=201)
async def add_nurse(nurse: NewNurse):
    return await nurse_change("add the nurse", db.add_nurse, nurse.model_dump())


@app.put("/nurses/{nurse_id}/shift")
async def set_shift(nurse_id: int, shift: Shift):
    """Puts a nurse on or off shift. Going off shift hands their patients back to the waiting list."""
    row = await nurse_change("change the shift", db.set_on_shift, nurse_id, shift.on_shift)
    if not shift.on_shift:
        local_unassign(nurse_id)
    return row


@app.delete("/nurses/{nurse_id}")
async def remove_nurse(nurse_id: int):
    """Deletes a nurse. Their patients become unassigned, and past notes lose the "edited by" name."""
    await nurse_change("remove the nurse", db.delete_nurse, nurse_id)
    local_unassign(nurse_id)
    return {"removed": nurse_id}
