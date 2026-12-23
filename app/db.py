"""Database esterno MySQL/MariaDB: dispositivi, certificati, chiavi, messaggi, allegati, eventi.

Qui sta tutto quello che serve per spostare il container su un altro server; i file
degli allegati restano in ATTACH_DIR. I dati validi solo per il container in esecuzione
(connessioni della porta unica, posizione nel log) stanno invece in `local.py`.

Le query usano `?` come segnaposto. Fuori da `tx()` ogni istruzione è confermata subito;
dentro `tx()` tutte quelle dello stesso thread fanno parte della transazione.
"""
import queue
import secrets as _secrets
import ssl
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from urllib.parse import unquote, urlsplit

import pymysql
from pymysql.cursors import DictCursor

from . import config

# utf8mb4_bin: gli ID dei dispositivi distinguono maiuscole e minuscole, come i topic MQTT.
_TABLE = "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
# Per ordinamenti e ricerche senza distinzione tra maiuscole e minuscole
NOCASE = "COLLATE utf8mb4_unicode_ci"

SCHEMA = [
    # id = CN del certificato = client ID = topic
    # channel_open: 0 = canale chiuso (ACL rimossa, certificato sospeso)
    # renew_requested_at: nuovo certificato richiesto all'in-out dal pannello
    f"""CREATE TABLE IF NOT EXISTS devices (
        id           VARCHAR(64) NOT NULL PRIMARY KEY,
        name         VARCHAR(255) NOT NULL DEFAULT '',
        notes        TEXT NOT NULL,
        channel_open TINYINT NOT NULL DEFAULT 1,
        renew_requested_at VARCHAR(32),
        created_at   VARCHAR(32) NOT NULL,
        last_seen_at VARCHAR(32),
        last_ip      VARCHAR(64)
    ) {_TABLE}""",
    # serial in esadecimale; pem = certificato emesso (la chiave privata resta sull'in-out)
    f"""CREATE TABLE IF NOT EXISTS certificates (
        serial      VARCHAR(64) NOT NULL PRIMARY KEY,
        device_id   VARCHAR(64) NOT NULL,
        pem         TEXT NOT NULL,
        not_before  VARCHAR(32) NOT NULL,
        not_after   VARCHAR(32) NOT NULL,
        issued_at   VARCHAR(32) NOT NULL,
        revoked_at  VARCHAR(32),
        revoke_reason VARCHAR(255),
        KEY ix_cert_device (device_id)
    ) {_TABLE}""",
    # message_id dell'in-out: deduplica dei messaggi QoS 1
    # body: JSON senza i contenuti base64 degli allegati
    f"""CREATE TABLE IF NOT EXISTS messages (
        id          BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
        device_id   VARCHAR(255) NOT NULL,
        topic       TEXT NOT NULL,
        received_at VARCHAR(32) NOT NULL,
        message_id  VARCHAR(255),
        event_type  TEXT,
        instance_name TEXT,
        weigher_name TEXT,
        size        BIGINT NOT NULL,
        is_json     TINYINT NOT NULL DEFAULT 1,
        body        LONGTEXT,
        UNIQUE KEY ux_msg_message_id (message_id),
        KEY ix_msg_device (device_id, received_at),
        KEY ix_msg_received (received_at)
    ) {_TABLE}""",
    # kind: image | pdf | csv | file; path relativo a ATTACH_DIR
    f"""CREATE TABLE IF NOT EXISTS attachments (
        id          BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
        message_id  BIGINT NOT NULL,
        kind        VARCHAR(16) NOT NULL,
        name        VARCHAR(255) NOT NULL,
        content_type VARCHAR(255) NOT NULL,
        path        VARCHAR(512) NOT NULL,
        size        BIGINT NOT NULL,
        KEY ix_att_msg (message_id),
        CONSTRAINT fk_att_msg FOREIGN KEY (message_id) REFERENCES messages(id) ON DELETE CASCADE
    ) {_TABLE}""",
    # kind: connect | disconnect | denied | admin
    f"""CREATE TABLE IF NOT EXISTS events (
        id          BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
        ts          VARCHAR(32) NOT NULL,
        device_id   VARCHAR(255),
        kind        VARCHAR(16) NOT NULL,
        detail      TEXT NOT NULL,
        KEY ix_evt_device (device_id, ts),
        KEY ix_evt_ts (ts)
    ) {_TABLE}""",
    # Impostazioni modificabili dal pannello (app/settings.py)
    f"""CREATE TABLE IF NOT EXISTS settings (
        name        VARCHAR(64) NOT NULL PRIMARY KEY,
        value       TEXT NOT NULL
    ) {_TABLE}""",
    # Chiavi e certificati del broker (CA, server, pannello, SSH, firma dei cookie)
    f"""CREATE TABLE IF NOT EXISTS secrets (
        name        VARCHAR(64) NOT NULL PRIMARY KEY,
        value       TEXT NOT NULL,
        updated_at  VARCHAR(32) NOT NULL
    ) {_TABLE}""",
]

DuplicateError = pymysql.err.IntegrityError
DUPLICATE_KEY = 1062

# Connessione persa durante una query
_LOST = {0, 2006, 2013, 2014, 2055, 1053, 1927}
# Il server risponde ma per ora non può scrivere: disco pieno, sola lettura, troppe
# connessioni, attesa di un lock, deadlock
_BUSY = {1021, 1040, 1114, 1203, 1205, 1213, 1226, 1290, 1792, 1836}


class Unavailable(Exception):
    """Database non raggiungibile o temporaneamente non utilizzabile: si può riprovare.

    `lost`: connessione caduta durante la query. Può dipendere anche dalla query stessa
    (es. più grande di max_allowed_packet), quindi non va ritentata all'infinito."""

    def __init__(self, message: str, lost: bool = False):
        super().__init__(message)
        self.lost = lost


class Result:
    """Esito di una query, già letto per intero."""

    def __init__(self, rows, rowcount: int, lastrowid):
        self._rows = list(rows)
        self.rowcount = rowcount
        self.lastrowid = lastrowid

    def fetchall(self) -> list[dict]:
        return self._rows

    def fetchone(self) -> dict | None:
        return self._rows[0] if self._rows else None


# ----------------------------------------------------------------------
# Connessioni
# ----------------------------------------------------------------------
CONNECT_TIMEOUT = 5
QUERY_TIMEOUT = 60
PING_AFTER = 20  # secondi di inattività dopo i quali si verifica la connessione
RETRY_AFTER = 3  # dopo una connessione fallita, le richieste falliscono subito per questi secondi

_local = threading.local()
_idle: queue.LifoQueue = queue.LifoQueue()
_slots = threading.BoundedSemaphore(config.DB_POOL_SIZE)
_down_until = 0.0
_down_error = ""


def _params() -> dict:
    url = urlsplit(config.DATABASE_URL)
    name = unquote(url.path.lstrip("/"))
    if url.scheme not in ("mysql", "mariadb") or not url.hostname or not name:
        raise RuntimeError(
            "DATABASE_URL mancante o non valido: serve mysql://utente:password@host:3306/nome_database "
            "(caratteri speciali della password codificati, es. @ = %40)"
        )
    params = {
        "host": url.hostname,
        "port": url.port or 3306,
        "user": unquote(url.username or ""),
        "password": unquote(url.password or "").encode(),
        "database": name,
    }
    if config.DB_SSL == "off":
        params["ssl_disabled"] = True
    elif config.DB_SSL == "required":
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        params["ssl"] = ctx
    elif config.DB_SSL == "verify":
        ctx = ssl.create_default_context(cafile=config.DB_SSL_CA or None)
        # Firma, scadenza e nome host restano controllati: si tollera solo la mancanza di
        # estensioni formali, comune nelle CA generate da MySQL o dai servizi gestiti
        ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
        params["ssl"] = ctx
    elif config.DB_SSL != "auto":  # auto: TLS se il server lo offre
        raise RuntimeError("DB_SSL non valido: usa auto, required, verify oppure off")
    return params


def _connect():
    global _down_until, _down_error
    if time.monotonic() < _down_until:
        raise Unavailable(_down_error)
    try:
        return pymysql.connect(
            **_params(), charset="utf8mb4", cursorclass=DictCursor, autocommit=True,
            connect_timeout=CONNECT_TIMEOUT, read_timeout=QUERY_TIMEOUT, write_timeout=QUERY_TIMEOUT,
            sql_mode="STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION",
            init_command="SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        )
    except (pymysql.err.Error, OSError) as e:
        _down_error = f"database non raggiungibile: {e}"
        _down_until = time.monotonic() + RETRY_AFTER
        raise Unavailable(_down_error) from e


def _acquire():
    if not _slots.acquire(timeout=10):
        raise Unavailable("tutte le connessioni al database sono occupate")
    try:
        while True:
            try:
                raw, last_used = _idle.get_nowait()
            except queue.Empty:
                return _connect()
            if time.monotonic() - last_used < PING_AFTER:
                return raw
            try:
                raw.ping(reconnect=False)
                return raw
            except Exception:
                _discard(raw)
    except BaseException:
        _slots.release()
        raise


def _discard(raw) -> None:
    try:
        raw.close()
    except Exception:
        pass


def _release(raw) -> None:
    if raw.open:
        _idle.put((raw, time.monotonic()))
    _slots.release()


@contextmanager
def _translate(raw):
    """Errori di connessione -> Unavailable; gli altri (SQL, vincoli) passano invariati."""
    try:
        yield
    except (pymysql.err.OperationalError, pymysql.err.InterfaceError, pymysql.err.InternalError, OSError) as e:
        code = e.args[0] if e.args else 0
        if isinstance(e, OSError) or code in _LOST or not raw.open:
            _discard(raw)
            raise Unavailable(f"connessione al database persa: {e}", lost=True) from e
        if code in _BUSY:
            raise Unavailable(f"database temporaneamente non utilizzabile: {e}") from e
        raise


def _run(raw, sql: str, args) -> Result:
    with _translate(raw), raw.cursor() as cur:
        cur.execute(sql.replace("%", "%%").replace("?", "%s"), tuple(args))
        return Result(cur.fetchall() if cur.description else (), cur.rowcount, cur.lastrowid)


def execute(sql: str, args=()) -> Result:
    raw = getattr(_local, "tx", None)
    if raw is not None:
        return _run(raw, sql, args)
    # Una connessione rimasta aperta può essere caduta nel frattempo: le letture si ripetono
    # una volta, le scritture no (potrebbero essere già state eseguite).
    attempts = 2 if sql.lstrip()[:6].upper() == "SELECT" else 1
    while True:
        attempts -= 1
        raw = _acquire()
        try:
            return _run(raw, sql, args)
        except Unavailable as e:
            if not e.lost or not attempts:
                raise
        finally:
            _release(raw)


class _Conn:
    execute = staticmethod(execute)


_conn = _Conn()


def conn() -> _Conn:
    return _conn


def _begin():
    """Connessione con una transazione aperta; se quella presa era caduta ne prova un'altra."""
    for last in (False, True):
        raw = _acquire()
        try:
            with _translate(raw):
                raw.begin()
            return raw
        except BaseException as e:
            _release(raw)
            if last or not isinstance(e, Unavailable):
                raise


@contextmanager
def tx():
    if getattr(_local, "tx", None) is not None:
        raise RuntimeError("transazione già aperta")
    raw = _begin()
    try:
        _local.tx = raw
        try:
            yield _conn
        except BaseException:
            try:
                raw.rollback()
            except Exception:
                _discard(raw)
            raise
        else:
            with _translate(raw):
                raw.commit()
        finally:
            _local.tx = None
    finally:
        _release(raw)


def ping() -> bool:
    try:
        execute("SELECT 1")
        return True
    except Exception:
        return False


def wait_ready(attempts: int = 12, delay: float = 5) -> None:
    """All'avvio aspetta che il database risponda (può partire dopo il container)."""
    _params()  # errori di configurazione: inutile riprovare
    for n in range(1, attempts + 1):
        try:
            execute("SELECT 1")
            return
        except Unavailable as e:
            print(f"[db] {e} (tentativo {n} di {attempts})", flush=True)
            if n == attempts:
                raise
        time.sleep(delay)


def init() -> None:
    for stmt in SCHEMA:
        execute(stmt)


# ----------------------------------------------------------------------
# Funzioni comuni
# ----------------------------------------------------------------------
def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def q(sql: str, *args) -> list[dict]:
    return execute(sql, args).fetchall()


def q1(sql: str, *args) -> dict | None:
    return execute(sql, args).fetchone()


def add_event(kind: str, device_id: str | None, detail: str = "", ts: str | None = None) -> None:
    execute(
        "INSERT INTO events(ts, device_id, kind, detail) VALUES(?, ?, ?, ?)",
        (ts or now(), device_id[:255] if device_id else device_id, kind, detail[:10000]),
    )


def size_bytes() -> int:
    row = q1("SELECT COALESCE(SUM(data_length + index_length), 0) AS s FROM information_schema.tables "
             "WHERE table_schema = DATABASE()")
    return int(row["s"])


# ----------------------------------------------------------------------
# Chiavi e certificati del broker
# ----------------------------------------------------------------------
def secret_row(name: str) -> dict | None:
    return q1("SELECT value, updated_at FROM secrets WHERE name=?", name)


def secret_get(name: str) -> str | None:
    row = secret_row(name)
    return row["value"] if row else None


def secret_add(name: str, value: str) -> None:
    """Salva un valore nuovo; errore se esiste già (non si sovrascrive mai la CA)."""
    execute("INSERT INTO secrets(name, value, updated_at) VALUES(?, ?, ?)", (name, value, now()))


def secret_set(name: str, value: str) -> None:
    ts = now()
    execute(
        "INSERT INTO secrets(name, value, updated_at) VALUES(?, ?, ?) "
        "ON DUPLICATE KEY UPDATE value=?, updated_at=?",
        (name, value, ts, value, ts),
    )


def session_key() -> str:
    """Chiave per firmare i cookie di sessione: da SECRET_KEY o generata e salvata nel database."""
    if config.SECRET_KEY:
        return config.SECRET_KEY
    execute("INSERT IGNORE INTO secrets(name, value, updated_at) VALUES('session.key', ?, ?)",
            (_secrets.token_urlsafe(48), now()))
    return secret_get("session.key")
