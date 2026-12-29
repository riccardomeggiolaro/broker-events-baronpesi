"""Pannello web del broker: dispositivi, certificati, canali, monitor live e storico."""
import asyncio
import hashlib
import ipaddress
import json
import os
import shutil
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo

from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware

from . import (
    broker, ca_admin, config, db, ingest, local, pki, recovery, settings, ssh, ssh_sessions, store, traffic,
    traffic_history, traffic_pdf,
)

BASE = Path(__file__).parent
DEVICE_ID_RE = config.DEVICE_ID_RE
PAGE_SIZE = 50
LOCAL_TZ = ZoneInfo(os.environ.get("TZ") or "Europe/Rome")


# ----------------------------------------------------------------------
# Monitor live: dal thread MQTT / log ai websocket
# ----------------------------------------------------------------------
class Hub:
    def __init__(self):
        self.loop: asyncio.AbstractEventLoop | None = None
        self.clients: set[asyncio.Queue] = set()

    def publish(self, event: dict) -> None:
        """Chiamabile da qualsiasi thread."""
        if self.loop is None:
            return
        self.loop.call_soon_threadsafe(self._fanout, event)

    def _fanout(self, event: dict) -> None:
        for q in list(self.clients):
            if q.qsize() < 500:
                q.put_nowait(event)


hub = Hub()


# Impronta dei dati mostrati nel pannello: cambia a ogni modifica, anche se fatta da un altro
# processo (registrazione automatica sulla 8884) o da un altro amministratore.
FINGERPRINT_SQL = """
SELECT (SELECT COALESCE(MAX(id), 0) FROM events) AS ev,
       (SELECT COALESCE(MAX(id), 0) FROM messages) AS msg,
       (SELECT COUNT(*) FROM messages) AS msg_n,
       (SELECT COUNT(*) FROM devices) AS dev,
       (SELECT COALESCE(BIT_XOR(CRC32(CONCAT_WS('|', id, channel_open, name, notes,
                                                COALESCE(renew_requested_at, '')))), 0)
          FROM devices) AS dev_crc
"""


def watch_changes(stop: threading.Event, interval: float = 1.0) -> None:
    """Avvisa le pagine aperte quando i dati cambiano, così si aggiornano senza ricaricare."""
    last = None
    while not stop.wait(interval):
        if not hub.clients:
            continue  # nessuna pagina aperta: niente query al database
        try:
            row = (*db.q1(FINGERPRINT_SQL).values(), *store.certs_count(), len(recovery.ready()))
        except Exception as e:  # database non raggiungibile: si riprova al giro dopo
            print(f"[watch] {e}", flush=True)
            continue
        if last is not None and row != last:
            hub.publish({"type": "refresh"})
        last = row


presence = broker.Presence(on_event=hub.publish)
broker.presence_ref = presence
ingestor = ingest.Ingest(on_message=hub.publish)
history = traffic_history.History()
stop_event = threading.Event()


@asynccontextmanager
async def lifespan(app: FastAPI):
    local.init()
    hub.loop = asyncio.get_running_loop()
    threading.Thread(target=presence.run, name="presence", daemon=True).start()
    threading.Thread(target=ingest.purge_loop, args=(stop_event,), name="purge", daemon=True).start()
    threading.Thread(target=watch_changes, args=(stop_event,), name="watch", daemon=True).start()
    ingestor.start()
    history.start()
    yield
    stop_event.set()
    ingest.purge_now.set()
    presence.stop()
    ingestor.stop()
    history.stop()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.mount("/static", StaticFiles(directory=BASE / "static"), name="static")
templates = Jinja2Templates(directory=BASE / "templates")


@app.exception_handler(db.Unavailable)
def database_unavailable(request: Request, exc: db.Unavailable):
    print(f"[web] {exc}", flush=True)
    text = "Database non raggiungibile: riprova tra poco. Gli in-out restano collegati e le pesate in coda nel broker."
    if request.url.path.startswith("/api/"):
        return JSONResponse({"detail": text}, status_code=503)
    return HTMLResponse(f"<!doctype html><meta charset=utf-8><title>Database non raggiungibile</title><p>{text}</p>",
                        status_code=503)


# ----------------------------------------------------------------------
# Filtri per i template
# ----------------------------------------------------------------------
def _to_dt(value) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(LOCAL_TZ)


def fmt_dt(value, with_seconds: bool = True) -> str:
    dt = _to_dt(value)
    if dt is None:
        return "—"
    return dt.strftime("%d/%m/%Y %H:%M:%S" if with_seconds else "%d/%m/%Y %H:%M")


def fmt_ago(value) -> str:
    dt = _to_dt(value)
    if dt is None:
        return "mai"
    s = int((datetime.now(LOCAL_TZ) - dt).total_seconds())
    if s < 60:
        return "pochi secondi fa"
    if s < 3600:
        return f"{s // 60} min fa"
    if s < 86400:
        return f"{s // 3600} h fa"
    return f"{s // 86400} gg fa"


def fmt_size(n) -> str:
    n = float(n or 0)
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GB"


templates.env.filters["dt"] = fmt_dt
templates.env.filters["ago"] = fmt_ago
templates.env.filters["size"] = fmt_size
templates.env.filters["rate"] = traffic_history.fmt_rate
templates.env.globals["broker_host"] = config.BROKER_HOST
# Versione dei file statici negli URL (?v=...): dopo un aggiornamento il browser scarica
# subito i file nuovi invece di continuare a usare la copia in cache.
templates.env.globals["static_v"] = hashlib.sha256(
    b"".join(f.read_bytes() for f in sorted((BASE / "static").glob("*")) if f.is_file())
).hexdigest()[:10]
templates.env.globals["broker_port"] = config.BROKER_PUBLIC_PORT
# Porta unica (app/mux.py): 0 se disattivata
templates.env.globals["mux_port"] = config.MUX_PUBLIC_PORT if config.MUX_ENABLED else 0
templates.env.globals["alpn_mqtt"] = config.ALPN_MQTT
templates.env.globals["alpn_enroll"] = config.ALPN_ENROLL
templates.env.globals["retention_text"] = settings.retention_text
templates.env.globals["session_user"] = settings.session_user
templates.env.globals["max_message_mb"] = config.MAX_MESSAGE_MB


def render(request: Request, name: str, **ctx) -> HTMLResponse:
    # Gli aggiornamenti in tempo reale (X-Live) non consumano il messaggio da mostrare all'utente
    flash = None if request.headers.get("x-live") else request.session.pop("flash", None)
    return templates.TemplateResponse(request, name, {"flash": flash, "nav": name.split(".")[0], **ctx})


def flash(request: Request, text: str, kind: str = "ok") -> None:
    request.session["flash"] = {"text": text, "kind": kind}


def redirect(url: str) -> RedirectResponse:
    return RedirectResponse(url, status_code=303)


# ----------------------------------------------------------------------
# Autenticazione (un solo amministratore, credenziali da variabili d'ambiente)
# ----------------------------------------------------------------------
# /ca.crt è pubblica: gli in-out la verificano tramite il certificato HTTPS del dominio
PUBLIC_PATHS = ("/login", "/static/", "/healthz", "/ca.crt")
_failed: dict[str, list[float]] = {}


@app.middleware("http")
async def require_login(request: Request, call_next):
    path = request.url.path
    if not path.startswith(PUBLIC_PATHS) and not settings.session_user(request.session):
        if path.startswith("/api/"):
            return JSONResponse({"detail": "non autenticato"}, status_code=401)
        return redirect("/login")
    return await call_next(request)


# Aggiunto dopo il controllo di login così da esserne lo strato esterno (la sessione è già decodificata)
app.add_middleware(
    SessionMiddleware,
    secret_key=store.session_key(),
    session_cookie="broker_session",
    max_age=12 * 3600,
    same_site="strict",
    https_only=os.environ.get("SESSION_HTTPS_ONLY", "0") == "1",
)


def _client_ip(request: Request) -> str:
    fwd = request.headers.get("x-forwarded-for")
    return fwd.split(",")[0].strip() if fwd else (request.client.host if request.client else "?")


@app.get("/login", response_class=HTMLResponse)
def login_page(request: Request):
    return render(request, "login.html", configured=bool(config.ADMIN_PASSWORD))


def _check_credentials(request: Request, username: str, password: str) -> str | None:
    """Controlla utente e password, al massimo 5 errori ogni 15 minuti. Ritorna l'errore da mostrare."""
    ip = _client_ip(request)
    now = time.time()
    attempts = [t for t in _failed.get(ip, []) if now - t < 900]
    if len(attempts) >= 5:
        return "Troppi tentativi falliti: riprova tra qualche minuto."
    if not settings.check_login(username, password):
        attempts.append(now)
        _failed[ip] = attempts
        time.sleep(1)
        return "Credenziali non valide."
    _failed.pop(ip, None)
    return None


@app.post("/login")
def login(request: Request, username: str = Form(...), password: str = Form(...)):
    if error := _check_credentials(request, username, password):
        flash(request, error, "error")
        return redirect("/login")
    request.session.clear()
    request.session["user"] = username
    request.session["tag"] = settings.session_tag()
    return redirect("/")


@app.post("/logout")
def logout(request: Request):
    request.session.clear()
    return redirect("/login")


@app.get("/healthz")
def healthz():
    return {"broker": broker.is_running(), "ingest": ingestor.connected}


# ----------------------------------------------------------------------
# Dashboard
# ----------------------------------------------------------------------
def _devices_with_state() -> list[dict]:
    online = presence.snapshot()
    rows = db.q(
        f"""SELECT d.*,
                  (SELECT COUNT(*) FROM messages m WHERE m.device_id=d.id) AS msg_count,
                  (SELECT MAX(received_at) FROM messages m WHERE m.device_id=d.id) AS last_msg_at
           FROM devices d ORDER BY d.name {db.NOCASE}, d.id"""
    )
    cert_until = {}
    for c in store.certs("revoked_at IS NULL"):
        cert_until.setdefault(c["device_id"], c["not_after"])  # il più recente
    ready = recovery.ready()
    out = []
    for r in rows:
        d = dict(r)
        d["recovery_at"] = ready.get(d["id"])
        d["cert_until"] = cert_until.get(d["id"])
        d["online"] = d["id"] in online
        d["online_since"] = online.get(d["id"], {}).get("since")
        d["online_ip"] = online.get(d["id"], {}).get("ip")
        out.append(d)
    return out


def _status() -> dict:
    since = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat(timespec="seconds")
    devices = _devices_with_state()
    online = presence.snapshot()
    known = {d["id"] for d in devices}
    unknown = [
        {"id": k, **v} for k, v in online.items() if k not in known and k != config.MONITOR_ID
    ]
    att = db.q1("SELECT COALESCE(SUM(size),0) AS s FROM attachments")["s"]
    return {
        "broker_running": broker.is_running(),
        "ingest_connected": ingestor.connected,
        "ingest_error": ingestor.db_error or ingestor.last_error,
        "devices": len(devices),
        "devices_online": sum(1 for d in devices if d["online"]),
        "messages_24h": db.q1("SELECT COUNT(*) AS n FROM messages WHERE received_at >= ?", since)["n"],
        "messages_total": db.q1("SELECT COUNT(*) AS n FROM messages")["n"],
        "storage": int(att) + db.size_bytes(),
        "unknown_online": unknown,
    }


@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    recent = db.q(
        """SELECT m.*, d.name AS device_name,
                  (SELECT COUNT(*) FROM attachments a WHERE a.message_id=m.id) AS n_files
           FROM messages m LEFT JOIN devices d ON d.id=m.device_id
           ORDER BY m.id DESC LIMIT 10"""
    )
    events = db.q(
        "SELECT e.*, d.name AS device_name FROM events e LEFT JOIN devices d ON d.id=e.device_id ORDER BY e.id DESC LIMIT 15"
    )
    return render(
        request, "dashboard.html", status=_status(), devices=_devices_with_state(), recent=recent, events=events,
        traffic=traffic_history.reports(),
    )


@app.get("/api/status")
def api_status():
    st = _status()
    st["online"] = {k: v for k, v in presence.snapshot().items() if k != config.MONITOR_ID}
    return st


# ----------------------------------------------------------------------
# Dispositivi e certificati
# ----------------------------------------------------------------------
def _remote_url(request: Request, device_id: str, page: str = "open") -> str | None:
    """Indirizzo dell'accesso remoto all'in-out: stessa porta del pannello (vedi gateway.py)."""
    if not config.REMOTE_ENABLED:
        return None
    return f"/__remote/{page}/{quote(device_id, safe='')}"


def _terminal_url(request: Request, device_id: str) -> str | None:
    """Terminale SSH verso l'in-out (stesso proxy dell'accesso remoto)."""
    return _remote_url(request, device_id, "terminal") if config.SSH_ENABLED else None


def _get_device(device_id: str) -> dict:
    row = db.q1("SELECT * FROM devices WHERE id=?", device_id)
    if not row:
        raise HTTPException(404, "Dispositivo non trovato")
    return dict(row)


@app.get("/devices", response_class=HTMLResponse)
def devices_page(request: Request):
    return render(
        request, "devices.html", devices=_devices_with_state(),
        recovery_enabled=recovery.enabled(), enroll_enabled=config.ENROLL_ENABLED, enroll_port=config.ENROLL_PUBLIC_PORT,
    )


@app.get("/devices/{device_id}", response_class=HTMLResponse)
def device_page(request: Request, device_id: str):
    device = _get_device(device_id)
    online = presence.snapshot().get(device_id)
    certs = store.certs("device_id=?", device_id)
    for c in certs:
        c["old_ca"] = not pki.issued_by_current_ca(c["pem"])
    events = db.q("SELECT * FROM events WHERE device_id=? ORDER BY id DESC LIMIT 30", device_id)
    messages = db.q(
        """SELECT m.*, (SELECT COUNT(*) FROM attachments a WHERE a.message_id=m.id) AS n_files
           FROM messages m WHERE device_id=? ORDER BY id DESC LIMIT 15""",
        device_id,
    )
    count = db.q1("SELECT COUNT(*) AS n FROM messages WHERE device_id=?", device_id)["n"]
    return render(
        request, "device.html", device=device,
        recovery_enabled=recovery.enabled(), recovery_at=recovery.ready().get(device_id), online=online, certs=certs, events=events,
        messages=messages, msg_count=count, remote_url=_remote_url(request, device_id),
        terminal_url=_terminal_url(request, device_id),
        info_url=_remote_url(request, device_id, "info"),
        ssh_sessions=ssh_sessions.list_sessions(device_id) if config.SSH_ENABLED else [],
        traffic=traffic_history.reports(device_id),
    )


@app.get("/api/devices/{device_id}/traffic")
def device_traffic(device_id: str):
    """Traffico in tempo reale, letto ogni secondo dalla pagina del dispositivo: solo memoria, niente database."""
    data = {"online": presence.is_online(device_id), **traffic.meter.snapshot(device_id)}
    return JSONResponse(data, headers={"Cache-Control": "no-store"})


def _traffic_pdf(minutes: int, device: dict | None) -> Response:
    if minutes not in traffic_history.PERIODS:
        raise HTTPException(400, "Periodo non valido: 15, 30 o 60 minuti")
    history.flush()
    if device:
        title = f"Traffico di {device['name'] or device['id']}"
        subtitle, names = f"ID {device['id']} · broker {config.BROKER_HOST}", None
    else:
        title, subtitle = "Traffico di tutti gli in-out", f"Broker {config.BROKER_HOST}"
        names = {d["id"]: d["name"] for d in db.q("SELECT id, name FROM devices")}
    rep = traffic_history.report(minutes, device["id"] if device else None)
    pdf = traffic_pdf.build(rep, title, subtitle, names, LOCAL_TZ, fmt_size)
    stamp = datetime.fromtimestamp((rep.start + rep.period) * 60, LOCAL_TZ).strftime("%Y%m%d-%H%M")
    filename = f"traffico-{device['id'] if device else 'tutti'}-{minutes}min-{stamp}.pdf"
    return Response(pdf, media_type="application/pdf", headers={
        "Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename, safe='')}", "Cache-Control": "no-store"})


@app.get("/devices/{device_id}/traffic.pdf")
def device_traffic_pdf(device_id: str, minutes: int = 60):
    return _traffic_pdf(minutes, _get_device(device_id))


@app.get("/broker/traffic.pdf")
def all_traffic_pdf(minutes: int = 60):
    return _traffic_pdf(minutes, None)


@app.get("/devices/{device_id}/ssh-sessions/{name}")
def download_ssh_session(device_id: str, name: str):
    path = ssh_sessions.session_path(device_id, name)
    if path is None:
        raise HTTPException(404, "Registrazione non trovata")
    return FileResponse(path, media_type="text/plain; charset=utf-8", filename=f"{device_id}-{name}")


@app.post("/devices/{device_id}/edit")
def edit_device(request: Request, device_id: str, name: str = Form(""), notes: str = Form("")):
    _get_device(device_id)
    db.conn().execute("UPDATE devices SET name=?, notes=? WHERE id=?", (name.strip()[:255], notes.strip()[:10000], device_id))
    flash(request, "Dati salvati.")
    return redirect(f"/devices/{device_id}")


@app.post("/devices/{device_id}/channel")
def set_channel(request: Request, device_id: str, open: int = Form(...)):
    _get_device(device_id)
    with db.tx() as c:
        c.execute("UPDATE devices SET channel_open=? WHERE id=?", (1 if open else 0, device_id))
        db.add_event("admin", device_id, "canale aperto" if open else "canale chiuso")
    broker.apply(kick_devices=[] if open else [device_id])
    flash(request, "Canale aperto: il dispositivo si ricollegherà al prossimo tentativo e invierà le pesate in coda."
          if open else "Canale chiuso: il dispositivo è stato scollegato e non può ricollegarsi. "
                       "L'in-out tiene le pesate in coda e le invierà alla riapertura.")
    return redirect(f"/devices/{device_id}")


@app.post("/devices/{device_id}/certificate-request")
def request_certificate(request: Request, device_id: str):
    """Chiede all'in-out (registrato in automatico) di ritirare un nuovo certificato con una nuova chiave."""
    _get_device(device_id)
    request_id = uuid.uuid4().hex
    with db.tx() as c:
        c.execute("UPDATE devices SET renew_requested_at=? WHERE id=?", (db.now(), device_id))
        db.add_event("admin", device_id, "richiesto un nuovo certificato all'in-out")
    sent = broker.publish_control(
        device_id, {"command": "renew_certificate", "request_id": request_id, "requested_at": db.now()}
    )
    if sent:
        flash(request, "Richiesta inviata: l'in-out genera una nuova chiave e ritira il certificato appena è collegato. "
                       "I certificati precedenti vengono revocati in quel momento.")
    else:
        flash(request, "Richiesta registrata, ma il messaggio all'in-out non è partito (broker non raggiungibile?). "
                       "Riprova tra poco.", "error")
    return redirect(f"/devices/{device_id}")


@app.post("/devices/{device_id}/certificate-request/cancel")
def cancel_certificate_request(request: Request, device_id: str):
    _get_device(device_id)
    with db.tx() as c:
        c.execute("UPDATE devices SET renew_requested_at=NULL WHERE id=?", (device_id,))
        db.add_event("admin", device_id, "annullata la richiesta di nuovo certificato")
    broker.publish_control(device_id, None)
    flash(request, "Richiesta annullata.")
    return redirect(f"/devices/{device_id}")


@app.post("/devices/{device_id}/certificates/{serial}/revoke")
def revoke_certificate(request: Request, device_id: str, serial: str):
    if not store.certs("serial=? AND device_id=?", serial, device_id):
        raise HTTPException(404)
    with db.tx():
        pki.revoke(serial, "revocato dall'amministratore")
        db.add_event("admin", device_id, f"certificato {serial[:12]}… revocato")
    broker.apply(kick_devices=[device_id])
    flash(request, "Certificato revocato: il dispositivo non potrà più collegarsi con questo certificato.")
    return redirect(f"/devices/{device_id}")


@app.post("/devices/{device_id}/delete")
def delete_device(request: Request, device_id: str, delete_messages: int = Form(0)):
    _get_device(device_id)
    with db.tx() as c:
        for r in store.certs("device_id=? AND revoked_at IS NULL", device_id):
            pki.revoke(r["serial"], "dispositivo eliminato")
        c.execute("DELETE FROM devices WHERE id=?", (device_id,))
        if delete_messages:
            c.execute("DELETE FROM messages WHERE device_id=?", (device_id,))
        db.add_event("admin", device_id, "dispositivo eliminato, certificati revocati")
    if delete_messages:
        shutil.rmtree(config.ATTACH_DIR / ingest.message_dir(device_id, "0000000", 0).parts[0], ignore_errors=True)
    broker.apply(kick_devices=[device_id])
    flash(request, f"Dispositivo {device_id} eliminato.")
    return redirect("/devices")


# ----------------------------------------------------------------------
# Storico messaggi
# ----------------------------------------------------------------------
def _local_day_to_utc(day: str, end: bool) -> str | None:
    try:
        d = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=LOCAL_TZ)
    except ValueError:
        return None
    if end:
        d += timedelta(days=1)
    return d.astimezone(timezone.utc).isoformat(timespec="seconds")


@app.get("/messages", response_class=HTMLResponse)
def messages_page(request: Request, device: str = "", event_type: str = "", date_from: str = "",
                  date_to: str = "", q: str = "", page: int = 1):
    where, args = [], []
    if device:
        where.append("m.device_id = ?")
        args.append(device)
    if event_type:
        where.append("m.event_type = ?")
        args.append(event_type)
    if date_from and (v := _local_day_to_utc(date_from, False)):
        where.append("m.received_at >= ?")
        args.append(v)
    if date_to and (v := _local_day_to_utc(date_to, True)):
        where.append("m.received_at < ?")
        args.append(v)
    if q:
        where.append(f"(m.body {db.NOCASE} LIKE ? OR m.message_id = ? OR m.weigher_name {db.NOCASE} LIKE ? "
                     f"OR m.instance_name {db.NOCASE} LIKE ?)")
        like = "%" + q.replace("\\", "\\\\") + "%"  # in MySQL la barra rovesciata è il carattere di escape
        args += [like, q, like, like]
    sql_where = ("WHERE " + " AND ".join(where)) if where else ""
    total = db.q1(f"SELECT COUNT(*) AS n FROM messages m {sql_where}", *args)["n"]
    page = max(1, page)
    rows = db.q(
        f"""SELECT m.id, m.device_id, m.topic, m.received_at, m.message_id, m.event_type, m.instance_name,
                   m.weigher_name, m.size, d.name AS device_name,
                   (SELECT COUNT(*) FROM attachments a WHERE a.message_id=m.id) AS n_files
            FROM messages m LEFT JOIN devices d ON d.id=m.device_id {sql_where}
            ORDER BY m.id DESC LIMIT ? OFFSET ?""",
        *args, PAGE_SIZE, (page - 1) * PAGE_SIZE,
    )
    devices = db.q("SELECT DISTINCT device_id FROM messages ORDER BY device_id")
    types = db.q("SELECT DISTINCT event_type FROM messages WHERE event_type IS NOT NULL ORDER BY event_type")
    filters = {"device": device, "event_type": event_type, "date_from": date_from, "date_to": date_to, "q": q}
    return render(
        request, "messages.html", rows=rows, total=total, page=page,
        pages=max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE), filters=filters,
        devices=[r["device_id"] for r in devices], types=[r["event_type"] for r in types],
    )


@app.get("/messages/{msg_id}", response_class=HTMLResponse)
def message_page(request: Request, msg_id: int):
    m = db.q1("SELECT m.*, d.name AS device_name FROM messages m LEFT JOIN devices d ON d.id=m.device_id WHERE m.id=?", msg_id)
    if not m:
        raise HTTPException(404, "Messaggio non trovato")
    atts = db.q("SELECT * FROM attachments WHERE message_id=? ORDER BY id", msg_id)
    body = None
    if m["is_json"] and m["body"]:
        try:
            body = json.loads(m["body"])
        except ValueError:
            body = None
    weighing = body.get("weighing") if isinstance(body, dict) else None
    header = {k: v for k, v in body.items() if k not in ("weighing", "files")} if isinstance(body, dict) else {}
    csv_preview = {}
    for a in atts:
        if a["kind"] == "csv" and a["size"] < 512 * 1024:
            try:
                text = (config.ATTACH_DIR / a["path"]).read_text(encoding="utf-8-sig", errors="replace")
                sep = ";" if text.count(";") > text.count(",") else ","
                csv_preview[a["id"]] = [line.split(sep) for line in text.splitlines()[:50]]
            except OSError:
                pass
    return render(
        request, "message.html", m=m, atts=atts, body=body, weighing=weighing, header=header,
        pretty=json.dumps(body, indent=2, ensure_ascii=False) if body is not None else (m["body"] or ""),
        csv_preview=csv_preview,
    )


@app.post("/messages/{msg_id}/delete")
def delete_message(request: Request, msg_id: int):
    m = db.q1("SELECT * FROM messages WHERE id=?", msg_id)
    if m:
        ingest.remove_attachments(msg_id)
        db.conn().execute("DELETE FROM messages WHERE id=?", (msg_id,))
        flash(request, "Messaggio eliminato.")
    return redirect("/messages")


@app.get("/attachments/{att_id}")
def attachment(att_id: int, download: int = 0):
    a = db.q1("SELECT * FROM attachments WHERE id=?", att_id)
    if not a:
        raise HTTPException(404)
    path = (config.ATTACH_DIR / a["path"]).resolve()
    if not path.is_relative_to(config.ATTACH_DIR.resolve()) or not path.exists():
        raise HTTPException(404, "File non trovato")
    inline_ok = a["content_type"] in ("image/png", "image/jpeg", "application/pdf")
    return FileResponse(
        path, media_type=a["content_type"] if inline_ok else "application/octet-stream",
        filename=a["name"], content_disposition_type="attachment" if download or not inline_ok else "inline",
    )


# ----------------------------------------------------------------------
# Monitor live
# ----------------------------------------------------------------------
@app.get("/live", response_class=HTMLResponse)
def live_page(request: Request):
    devices = _devices_with_state()
    return render(request, "live.html", devices=devices, names={d["id"]: d["name"] or d["id"] for d in devices})


@app.websocket("/ws/live")
async def ws_live(ws: WebSocket):
    if not settings.session_user(ws.session):
        await ws.close(code=4401)
        return
    await ws.accept()
    q: asyncio.Queue = asyncio.Queue()
    hub.clients.add(q)
    try:
        await ws.send_json({"type": "hello", "online": {k: v for k, v in presence.snapshot().items()
                                                        if k != config.MONITOR_ID}})
        while True:
            event = await q.get()
            await ws.send_json(event)
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        hub.clients.discard(q)


# ----------------------------------------------------------------------
# Broker: CA, certificato server, log
# ----------------------------------------------------------------------
CONFIRM_WORD = "RICREA"


def _not_ready() -> list[dict]:
    """In-out registrati senza codice di recupero: con una CA nuova potrebbero non ricollegarsi da soli."""
    ready = recovery.ready()
    return [d for d in db.q(f"SELECT id, name FROM devices ORDER BY name {db.NOCASE}, id") if d["id"] not in ready]


def _is_ip(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        return False


@app.get("/broker", response_class=HTMLResponse)
def broker_page(request: Request):
    revoked = sorted(store.certs("revoked_at IS NOT NULL"), key=lambda c: c["revoked_at"], reverse=True)[:50]
    return render(
        request, "broker.html",
        ca=pki.cert_info(pki.CA_CRT), server=pki.cert_info(pki.SERVER_CRT), server_names=pki.server_names(),
        status=_status(), log=broker.tail_log(300), revoked=revoked,
        backup=ca_admin.backup_status(), min_password=ca_admin.MIN_PASSWORD, confirm_word=CONFIRM_WORD,
        host_is_ip=_is_ip(config.BROKER_HOST), recovery_enabled=recovery.enabled(),
        recovery_key_min=config.RECOVERY_KEY_MIN, not_ready=_not_ready(),
        ssh_enabled=config.SSH_ENABLED,
        ssh_fingerprint=ssh.fingerprint() if config.SSH_ENABLED else None,
        ssh_key_created=ssh.key_created_at() if config.SSH_ENABLED else None,
    )


@app.post("/broker/ssh-key/regenerate")
def regenerate_ssh_key(request: Request):
    ssh.regenerate()
    with db.tx():
        db.add_event("admin", None, f"rigenerata la chiave SSH del broker ({ssh.fingerprint()})")
    flash(request, "Nuova chiave SSH creata: ogni in-out sostituisce la vecchia alla prossima apertura del terminale.")
    return redirect("/broker")


@app.get("/broker/ssh-key.pub")
def download_ssh_public_key():
    return Response(ssh.public_key() + " in-out-remote-broker\n", media_type="text/plain",
                    headers={"Content-Disposition": 'attachment; filename="broker-ssh.pub"'})


@app.get("/ca.crt")
def download_ca():
    return FileResponse(pki.CA_CRT, media_type="application/x-x509-ca-cert", filename="ca.crt")


def _ca_error(request: Request, text: str) -> RedirectResponse:
    flash(request, text, "error")
    return redirect("/broker")


def _ca_replaced(request: Request, event: str, message: str) -> HTMLResponse:
    try:
        db.add_event("admin", None, event)
    except db.Unavailable:
        pass  # la sostituzione è già fatta: il riavvio serve comunque
    print(f"[pki] {event}", flush=True)
    response = render(request, "restarting.html", message=message)
    flash(request, message)
    ca_admin.restart()
    return response


@app.post("/broker/ca/backup")
def backup_ca(request: Request, admin_password: str = Form(""), password: str = Form(""), password2: str = Form("")):
    if error := _check_credentials(request, config.ADMIN_USERNAME, admin_password):
        return _ca_error(request, f"Password del pannello: {error}")
    if len(password) < ca_admin.MIN_PASSWORD or password != password2:
        return _ca_error(request, f"La password del backup deve avere almeno {ca_admin.MIN_PASSWORD} caratteri "
                                  "ed essere uguale nei due campi.")
    data = ca_admin.create_backup(password)
    db.add_event("admin", None, f"backup della CA scaricato da {_client_ip(request)}")
    name = f"broker-ca-{datetime.now(LOCAL_TZ):%Y%m%d-%H%M}.json"
    return Response(data, media_type="application/octet-stream",
                    headers={"Content-Disposition": f'attachment; filename="{name}"', "Cache-Control": "no-store"})


@app.post("/broker/ca/restore")
def restore_ca(request: Request, file: UploadFile = File(...), admin_password: str = Form(""), password: str = Form("")):
    if error := _check_credentials(request, config.ADMIN_USERNAME, admin_password):
        return _ca_error(request, f"Password del pannello: {error}")
    raw = file.file.read(ca_admin.MAX_BYTES + 1)
    if len(raw) > ca_admin.MAX_BYTES:
        return _ca_error(request, "File troppo grande.")
    try:
        data = ca_admin.open_backup(raw, password)
    except ca_admin.BackupError as e:
        return _ca_error(request, f"{e} Non è cambiato nulla.")
    ca_admin.restore(data)
    return _ca_replaced(request, f"CA ripristinata da un backup ({_client_ip(request)})",
                        "Backup ripristinato: gli in-out registrati con questa CA si ricollegano da soli.")


@app.post("/broker/ca/regenerate")
def regenerate_ca(request: Request, admin_password: str = Form(""), confirm: str = Form(""),
                  accept: int = Form(0)):
    if error := _check_credentials(request, config.ADMIN_USERNAME, admin_password):
        return _ca_error(request, f"Password del pannello: {error}")
    if confirm.strip().upper() != CONFIRM_WORD:
        return _ca_error(request, f"Per confermare scrivi {CONFIRM_WORD}: non è cambiato nulla.")
    if not accept and (missing := _not_ready()):
        return _ca_error(request, f"{len(missing)} in-out non hanno il codice di recupero: per procedere lo stesso "
                                  "spunta la casella di conferma. Non è cambiato nulla.")
    ca_admin.regenerate()
    return _ca_replaced(request, f"CA ricreata dall'amministratore ({_client_ip(request)}): tutti gli in-out scollegati",
                        "CA nuova creata: tutti gli in-out devono registrarsi di nuovo.")


@app.post("/broker/reload")
def reload_broker(request: Request):
    broker.apply()
    flash(request, "ACL e lista dei certificati revocati riscritte, broker ricaricato.")
    return redirect("/broker")


# ----------------------------------------------------------------------
# Impostazioni
# ----------------------------------------------------------------------
def _settings_page(request: Request, retention: int, cert_days: int, pending: int = 0) -> HTMLResponse:
    return render(request, "settings.html", s=settings, retention=retention, cert_days=cert_days, pending=pending)


@app.get("/settings", response_class=HTMLResponse)
def settings_page(request: Request):
    return _settings_page(request, settings.retention_days(fresh=True), settings.client_cert_days())


@app.post("/settings/data")
def save_data_settings(request: Request, retention: int = Form(...), cert_days: int = Form(...), confirm: int = Form(0)):
    if not 0 <= retention <= settings.RETENTION_MAX or not settings.CERT_DAYS_MIN <= cert_days <= settings.CERT_DAYS_MAX:
        flash(request, "Valori non validi: non è cambiato nulla.", "error")
        return redirect("/settings")
    old_retention, old_cert = settings.retention_days(fresh=True), settings.client_cert_days()
    if retention and not confirm and (not old_retention or retention < old_retention):
        # Conservazione più breve: prima di cancellare si mostra quanti messaggi si perdono
        n = db.q1("SELECT COUNT(*) AS n FROM messages WHERE received_at < ?", ingest.cutoff_for(retention))["n"]
        if n:
            return _settings_page(request, retention, cert_days, pending=n)
    settings.save({"retention_days": retention, "client_cert_days": cert_days})
    if (retention, cert_days) != (old_retention, old_cert):
        db.add_event("admin", None, f"impostazioni: conservazione {old_retention} → {retention} giorni, "
                                    f"certificati {old_cert} → {cert_days} giorni")
    ingest.purge_now.set()
    flash(request, "Impostazioni salvate.")
    return redirect("/settings")
