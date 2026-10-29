"""EHMS backend: band sends vitals over MQTT -> detector checks them -> dashboard gets them over WebSocket -> saved to Supabase."""
import asyncio
import json
import time
from contextlib import asynccontextmanager

import paho.mqtt.client as mqtt
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field

import db
from detector import Detector

# --- Settings ---
MQTT_HOST = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "zigbee2mqtt/+"  # + means "any band"

# --- State (lives in memory) ---
sessions = {}                         # band number -> active session row (patient details + Supabase id)
active_alerts = {}                    # (band_id, metric) -> alert
latest_samples = {}                   # band_id -> most recent sample, so new dashboards start filled in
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


# --- A band announces a new patient: start their session ---
async def handle_session_start(message):
    band_id = message["band_id"]
    number = db.band_number(band_id)
    patient = message.get("patient") or {}
    if number is None or not patient.get("name"):
        print(f"ignoring session_start on {band_id}: needs a numbered band and a patient name")
        return

    # Anything still tracked for this band belonged to the previous patient.
    for key in [k for k in active_alerts if k[0] == band_id]:
        await broadcast({"type": "cleared", "alert": active_alerts.pop(key)})
        detector.active.pop(key, None)
        detector.breach_since.pop(key, None)

    details = {"band_id": number, "patient_name": patient["name"], "patient_age": patient.get("age"),
               "patient_sex": patient.get("sex"), "patient_mrn": patient.get("mrn"),
               "patient_ctas": patient.get("ctas")}
    # Switch the band to the new patient straight away. Supabase takes a moment to create the session,
    # and readings that arrive meanwhile must wait for its id, not get saved under the previous patient.
    session = {**details, "id": None, "active": True, "ready": asyncio.Event()}
    sessions[number] = session
    try:
        session.update(await asyncio.to_thread(db.start_session, details))
    except Exception as e:
        # Keep tracking the patient locally so the dashboard still works; readings just won't be saved.
        print(f"couldn't save session for {band_id}: {e}")
    session["ready"].set()
    print(f"Session {session['id']} started on {band_id}: {patient['name']}")


# --- The core flow: one reading in, alerts out ---
async def handle_sample(sample):
    session = sessions.get(db.band_number(sample["band_id"]))
    sample["patient"] = ({"name": session["patient_name"], "sex": session["patient_sex"],
                          "age": session["patient_age"]} if session else None)
    latest_samples[sample["band_id"]] = sample
    await broadcast({"type": "sample", "sample": sample})
    if session and session.get("ready"):
        await session["ready"].wait()  # the session is still being created in Supabase
    session_id = session["id"] if session else None  # None = nobody admitted, so nothing is saved

    for event in detector.process(sample, age_group(session["patient_age"] if session else None)):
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
        await save("vitals", db.save_vitals, session_id, sample)


# --- Listening to the bands over MQTT ---
def parse_payload(topic, payload):
    """Turns an MQTT message into a dict. Change this when the real band payload is known."""
    data = json.loads(payload)
    data["band_id"] = topic.split("/")[-1]  # zigbee2mqtt/band1 -> band1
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
        # A band's first message carries the patient's details; everything after is a reading.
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

@app.get("/patients")
async def get_patients():
    try:
        sessions = db.get_sessions()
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
        return {f"error": "Could not retrieve patients. {e}"}

class NewSession(BaseModel):
    """What the dashboard sends to admit a patient onto a band."""
    band_id: int                                          # bands.id, e.g. 1 for zigbee2mqtt/band1
    patient_name: str
    patient_age: int = Field(ge=0)
    patient_sex: str
    patient_mrn: int | None = None                        # medical record number
    patient_ctas: int | None = Field(None, ge=1, le=5)    # triage level, 1 = most urgent
    nurse_id: int | None = None


@app.post("/session", status_code=201)
async def create_session(new: NewSession):
    try:
        session = await asyncio.to_thread(db.create_session, new.model_dump())
    except db.BandInUse as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        print(f"couldn't create session: {e}")
        raise HTTPException(status_code=500, detail="Could not create session")
    sessions[new.band_id] = session
    return session
