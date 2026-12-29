"""Stato valido solo per il container in esecuzione, in un piccolo file SQLite.

Non sta nel database esterno perché non serve dopo uno spostamento e perché gli in-out
devono potersi collegare anche se il database è fermo:
- connessioni inoltrate dalla porta unica (app/mux.py): porta locale -> IP reale del client
- posizione di lettura nel log di Mosquitto
- traffico degli in-out minuto per minuto, ultime 24 ore (app/traffic_history.py)
"""
import sqlite3
import threading
import time

from . import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS mux_conns (
    local_port  INTEGER NOT NULL,
    ts          REAL NOT NULL,              -- epoch
    ip          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_mux_port ON mux_conns(local_port, ts);
CREATE TABLE IF NOT EXISTS kv (
    key   TEXT PRIMARY KEY,
    value TEXT
);
CREATE TABLE IF NOT EXISTS traffic (
    minute      INTEGER NOT NULL,           -- epoch / 60
    device_id   TEXT NOT NULL,              -- '' = la misura era attiva in quel minuto
    kind        TEXT NOT NULL,
    up          INTEGER NOT NULL,           -- byte inviati dall'in-out
    down        INTEGER NOT NULL,           -- byte ricevuti dall'in-out
    PRIMARY KEY (minute, device_id, kind)
) WITHOUT ROWID;
"""

LOOPBACK = {"127.0.0.1", "::1", "::ffff:127.0.0.1"}

_local = threading.local()


def _conn() -> sqlite3.Connection:
    """Una connessione per thread (sqlite3 non condivide le connessioni tra thread)."""
    c = getattr(_local, "conn", None)
    if c is None:
        c = sqlite3.connect(config.LOCAL_DB_PATH, timeout=30, isolation_level=None)
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA synchronous=NORMAL")
        _local.conn = c
    return c


def init() -> None:
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    _conn().executescript(SCHEMA)


def kv_get(key: str, default=None):
    row = _conn().execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def kv_set(key: str, value) -> None:
    _conn().execute(
        "INSERT INTO kv(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, None if value is None else str(value)),
    )


def mux_record(local_port: int, ip: str) -> None:
    _conn().execute("INSERT INTO mux_conns(local_port, ts, ip) VALUES(?, ?, ?)", (local_port, time.time(), ip))


def mux_prune(max_age: float = 2 * 86400) -> None:
    _conn().execute("DELETE FROM mux_conns WHERE ts < ?", (time.time() - max_age,))


def traffic_add(rows: list[tuple], oldest: int) -> None:
    """Somma le righe (minuto, dispositivo, tipo, inviati, ricevuti) ed elimina i minuti prima di `oldest`."""
    c = _conn()
    c.execute("BEGIN IMMEDIATE")
    try:
        c.executemany(
            """INSERT INTO traffic(minute, device_id, kind, up, down) VALUES(?, ?, ?, ?, ?)
               ON CONFLICT(minute, device_id, kind) DO UPDATE SET up=up+excluded.up, down=down+excluded.down""", rows)
        c.execute("DELETE FROM traffic WHERE minute < ?", (oldest,))
        c.execute("COMMIT")
    except BaseException:
        c.execute("ROLLBACK")
        raise


def traffic_rows(start: int, end: int) -> list[tuple]:
    return _conn().execute(
        "SELECT minute, device_id, kind, up, down FROM traffic WHERE minute >= ? AND minute < ?", (start, end)).fetchall()


def real_ip(ip: str, port: int | None, at: float | None = None, window: float = 5.0) -> str:
    """IP reale di una connessione arrivata dalla porta unica (sorgente locale `ip:port`).

    `at`: istante della connessione (per righe di log lette in ritardo); senza,
    vale l'ultima connessione registrata su quella porta (connessione ancora aperta).
    Le connessioni che non passano dalla porta unica restano invariate."""
    if ip not in LOOPBACK or not port:
        return ip
    if at is None:
        row = _conn().execute(
            "SELECT ip FROM mux_conns WHERE local_port=? ORDER BY ts DESC LIMIT 1", (port,)).fetchone()
    else:
        row = _conn().execute(
            "SELECT ip FROM mux_conns WHERE local_port=? AND ts BETWEEN ? AND ? ORDER BY ts DESC LIMIT 1",
            (port, at - window, at + window)).fetchone()
    return row[0] if row else ip
