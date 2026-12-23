"""Chiavi e certificati del broker, in file dentro PKI_DIR (volume /data).

- `ca.*`, `server.*`, `monitor.*`: CA e certificati interni (vedi pki.py)
- `ssh.key`: chiave del terminale SSH; `session.key`: firma dei cookie
- `certs.sqlite3`: certificati rilasciati agli in-out, revoche e codici di recupero consegnati

Nel database esterno non c'è niente di tutto questo: per spostare il container va copiata
anche questa cartella. Le versioni precedenti usavano le tabelle `secrets` e `certificates`:
`bootstrap()` ne riporta il contenuto nei file e poi le elimina.
"""
import os
import re
import secrets as _secrets
import shutil
import signal
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import pymysql

from . import config, db

CERTS_DB = config.PKI_DIR / "certs.sqlite3"
SESSION_KEY = config.PKI_DIR / "session.key"
SSH_KEY = config.PKI_DIR / "ssh.key"
# Copia di PKI_DIR durante la sostituzione della CA: se c'è all'avvio, la sostituzione è rimasta a metà
ROLLBACK = config.DATA_DIR / "pki.rollback"

# serial in esadecimale; pem = certificato emesso (la chiave privata resta sull'in-out)
SCHEMA = """
CREATE TABLE IF NOT EXISTS certificates (
    serial        TEXT PRIMARY KEY,
    device_id     TEXT NOT NULL,
    pem           TEXT NOT NULL,
    not_before    TEXT NOT NULL,
    not_after     TEXT NOT NULL,
    issued_at     TEXT NOT NULL,
    revoked_at    TEXT,
    revoke_reason TEXT
);
CREATE INDEX IF NOT EXISTS ix_cert_device ON certificates(device_id);
-- in-out che hanno ricevuto il codice di recupero; key_id = quale RECOVERY_KEY (vedi recovery.py)
CREATE TABLE IF NOT EXISTS recovery (
    device_id TEXT PRIMARY KEY,
    key_id    TEXT NOT NULL,
    at        TEXT NOT NULL
);
"""
COLUMNS = ("serial", "device_id", "pem", "not_before", "not_after", "issued_at", "revoked_at", "revoke_reason")

_local = threading.local()


# ----------------------------------------------------------------------
# File
# ----------------------------------------------------------------------
def write_file(path: Path, text: str, mode: int = 0o600) -> None:
    """Scrittura atomica: il file ha sempre il contenuto vecchio o quello nuovo, anche se salta la corrente."""
    # Nome temporaneo univoco: pannello e servizio di registrazione possono scrivere insieme
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.touch(mode=0o600)
    with open(tmp, "w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    tmp.chmod(mode)
    tmp.replace(path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def session_key() -> str:
    """Chiave per firmare i cookie di sessione: da SECRET_KEY o generata e salvata su file."""
    if config.SECRET_KEY:
        return config.SECRET_KEY
    if not SESSION_KEY.exists():
        write_file(SESSION_KEY, _secrets.token_urlsafe(48))
    return SESSION_KEY.read_text()


# ----------------------------------------------------------------------
# Certificati degli in-out
# ----------------------------------------------------------------------
def _conn() -> sqlite3.Connection:
    """Una connessione per thread (sqlite3 non condivide le connessioni tra thread)."""
    c = getattr(_local, "conn", None)
    if c is None:
        c = sqlite3.connect(CERTS_DB, timeout=30, isolation_level=None)
        c.row_factory = sqlite3.Row
        _local.conn = c
    return c


@contextmanager
def tx():
    """Transazione sui certificati. Dentro un `db.tx()` va aperta per ultima: viene confermata
    per prima, così una revoca resta valida anche se poi il database esterno non risponde."""
    c = _conn()
    c.execute("BEGIN IMMEDIATE")
    try:
        yield
    except BaseException:
        c.execute("ROLLBACK")
        raise
    c.execute("COMMIT")


def certs(where: str = "1", *args) -> list[dict]:
    """Certificati rilasciati, dal più recente."""
    sql = f"SELECT * FROM certificates WHERE {where} ORDER BY issued_at DESC"
    return [dict(r) for r in _conn().execute(sql, args)]


def certs_count() -> tuple[int, int]:
    """(rilasciati, revocati)"""
    return tuple(_conn().execute("SELECT COUNT(*), COUNT(revoked_at) FROM certificates").fetchone())


def recovery_delivered(device_id: str, key_id: str) -> None:
    _conn().execute("INSERT OR REPLACE INTO recovery(device_id, key_id, at) VALUES(?, ?, ?)", (device_id, key_id, db.now()))


def recovery_devices(key_id: str) -> dict[str, str]:
    """{dispositivo: ultima consegna} per chi ha il codice derivato dalla chiave `key_id`."""
    return dict(tuple(r) for r in _conn().execute("SELECT device_id, at FROM recovery WHERE key_id=?", (key_id,)))


def add_cert(**values) -> None:
    _conn().execute(
        f"INSERT OR IGNORE INTO certificates({', '.join(COLUMNS)}) VALUES({', '.join('?' * len(COLUMNS))})",
        [values.get(k) for k in COLUMNS],
    )


def revoke_cert(serial: str, reason: str) -> None:
    _conn().execute(
        "UPDATE certificates SET revoked_at=?, revoke_reason=? WHERE serial=? AND revoked_at IS NULL",
        (db.now(), reason, serial),
    )


# ----------------------------------------------------------------------
# Sostituzione della CA (backup ripristinato o CA nuova)
# ----------------------------------------------------------------------
def _old_dir() -> Path:
    return config.PKI_DIR.with_name(f"pki.old-{datetime.now(timezone.utc):%Y%m%d%H%M%S%f}")


def _snapshot() -> None:
    part = ROLLBACK.with_name(ROLLBACK.name + ".part")
    shutil.rmtree(part, ignore_errors=True)
    part.mkdir(mode=0o700)
    for f in config.PKI_DIR.iterdir():
        if f.is_file() and f != CERTS_DB and not f.name.endswith((".tmp", "-journal")):
            shutil.copy2(f, part / f.name)
    # Non si copia come file: aprirlo e chiuderlo toglierebbe il blocco della transazione in corso
    src, dst = sqlite3.connect(CERTS_DB), sqlite3.connect(part / CERTS_DB.name)
    src.backup(dst)
    src.close()
    dst.close()
    (part / CERTS_DB.name).chmod(0o600)
    os.sync()
    part.rename(ROLLBACK)


def _undo(certs_too: bool = False) -> None:
    """Rimette i file com'erano. `certs_too` solo all'avvio: altrimenti ci pensa la transazione."""
    if not ROLLBACK.exists():
        return
    if certs_too:
        CERTS_DB.with_name(CERTS_DB.name + "-journal").unlink(missing_ok=True)
    for f in ROLLBACK.iterdir():
        if f.name != CERTS_DB.name or certs_too:
            tmp = config.PKI_DIR / f"{f.name}.undo.tmp"
            shutil.copy2(f, tmp)
            tmp.replace(config.PKI_DIR / f.name)
    os.sync()
    shutil.rmtree(ROLLBACK)


@contextmanager
def replacing():
    """Cambia i file di PKI_DIR tutti insieme o per niente, anche se salta la corrente. La
    transazione blocca intanto le registrazioni. La cartella precedente resta in pki.old-<data>."""
    try:
        with tx():
            _snapshot()
            try:
                yield
            except BaseException:
                _undo()
                raise
    except BaseException:
        _undo()  # conferma della transazione non riuscita
        raise
    ROLLBACK.rename(_old_dir())


def exit_process(delay: float = 0) -> None:
    """Chiude questo processo: supervisord lo riavvia."""
    time.sleep(delay)
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(8)
    os._exit(0)  # una connessione rimasta aperta (es. accesso remoto) blocca la chiusura


def exit_when_replaced(path: Path, interval: float = 1) -> None:
    """Riavvia questo processo quando `path` cambia: legge i certificati solo all'avvio."""
    current = path.read_bytes()

    def watch():
        while True:
            time.sleep(interval)
            try:
                if path.read_bytes() != current:
                    break
            except OSError:
                pass
        exit_process()

    threading.Thread(target=watch, daemon=True).start()


# ----------------------------------------------------------------------
# Avvio
# ----------------------------------------------------------------------
def _set_aside_old_pki() -> None:
    """CA di un'installazione precedente al database esterno (ha ca.key ma non certs.sqlite3):
    non se ne conoscono le revoche, quindi si conserva con un altro nome e non si usa."""
    if (config.PKI_DIR / "ca.key").exists() and not CERTS_DB.exists():
        old = _old_dir()
        config.PKI_DIR.rename(old)
        print(f"[pki] CA precedente conservata in {old}: non è più usata", flush=True)


def _anonymous_volume() -> bool:
    """True se DATA_DIR è un volume Docker senza nome: ricreando il container andrebbe perso."""
    try:
        lines = Path("/proc/self/mountinfo").read_text().splitlines()
    except OSError:
        return False
    return any(f[4] == str(config.DATA_DIR) and re.search(r"/volumes/[0-9a-f]{64}/_data$", f[3])
               for f in (line.split() for line in lines))


def _import_from_db() -> None:
    """Porta nei file chiavi e certificati salvati nel database dalle versioni precedenti."""
    tables = {r["t"] for r in db.q("SELECT table_name AS t FROM information_schema.tables "
                                   "WHERE table_schema = DATABASE() AND table_name IN ('secrets', 'certificates')")}
    rows = db.q("SELECT name, value, updated_at FROM secrets") if "secrets" in tables else []
    values = {r["name"]: r["value"] for r in rows}
    if "ca.key" not in values:
        return
    if (config.PKI_DIR / "ca.key").exists() and (config.PKI_DIR / "ca.key").read_text() != values["ca.key"]:
        print("[pki] ATTENZIONE: nel database c'è una CA diversa da quella in /data. Si usa quella in /data; "
              "le tabelle `secrets` e `certificates` non sono state toccate", flush=True)
        return
    if _anonymous_volume():
        raise RuntimeError(
            f"{config.DATA_DIR} è un volume senza nome e andrebbe perso ricreando il container. Chiavi e certificati "
            f"ora stanno lì: avvia con un volume con nome (es. -v broker_data:{config.DATA_DIR}). "
            "Il database non è stato modificato")
    issued = db.q("SELECT * FROM certificates") if "certificates" in tables else []
    with tx():
        for r in issued:
            add_cert(**r)
    for r in rows:
        path = config.PKI_DIR / Path(r["name"]).name
        write_file(path, r["value"], 0o644 if path.suffix == ".crt" else 0o600)
        ts = datetime.fromisoformat(r["updated_at"]).timestamp()
        os.utime(path, (ts, ts))
    # Si elimina dal database solo dopo aver riletto tutto dai file
    saved = {c["serial"]: c for c in certs()}
    if any((config.PKI_DIR / Path(n).name).read_text() != v for n, v in values.items()) or \
            any({k: r[k] for k in COLUMNS} != saved.get(r["serial"]) for r in issued):
        raise RuntimeError("copia di chiavi e certificati dal database non riuscita: il database non è stato modificato")
    for table in ("certificates", "secrets"):
        if table in tables:
            try:
                db.execute(f"DROP TABLE {table}")
            except pymysql.err.OperationalError:  # utente senza permesso DROP
                db.execute(f"DELETE FROM {table}")
    print(f"[pki] chiavi e {len(issued)} certificati spostati dal database a {config.PKI_DIR}", flush=True)


def bootstrap() -> None:
    if ROLLBACK.exists():
        print("[pki] sostituzione della CA interrotta a metà: si torna a quella precedente", flush=True)
        _undo(certs_too=True)
    _set_aside_old_pki()
    config.PKI_DIR.mkdir(parents=True, exist_ok=True)
    config.PKI_DIR.chmod(0o700)
    CERTS_DB.touch(mode=0o600)
    _conn().executescript(SCHEMA)
    _import_from_db()
    session_key()
