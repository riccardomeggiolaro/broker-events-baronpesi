"""Impostazioni salvate nel database e modificabili dal pannello (pagina Impostazioni).

Al primo avvio i valori vengono presi dalle variabili d'ambiente (`.env`); da quel momento
vale solo il database e le variabili si possono togliere.

Utente e password del pannello invece restano nel `.env` (ADMIN_USERNAME, ADMIN_PASSWORD).
"""
import hashlib
import hmac
import threading
import time
from functools import lru_cache

from . import config, db, store

CACHE_SECONDS = 5  # pannello e registrazione sono processi diversi: ognuno rilegge ogni tanto

RETENTION_MAX = 36500
# Gli in-out rinnovano quando mancano meno di 60 giorni: una durata più breve li farebbe
# rinnovare di continuo
CERT_DAYS_MIN, CERT_DAYS_MAX = 90, 3650

_lock = threading.Lock()
_cache: dict[str, str] | None = None
_cache_until = 0.0


def _all(fresh: bool = False) -> dict[str, str]:
    global _cache, _cache_until
    with _lock:
        if fresh or _cache is None or time.monotonic() >= _cache_until:
            try:
                _cache = {r["name"]: r["value"] for r in db.q("SELECT name, value FROM settings")}
            except db.Unavailable:
                if fresh or _cache is None:
                    raise  # altrimenti valgono gli ultimi valori letti
            _cache_until = time.monotonic() + CACHE_SECONDS
        return _cache


def save(values: dict) -> None:
    global _cache_until
    with db.tx() as c:
        for name, value in values.items():
            c.execute("INSERT INTO settings(name, value) VALUES(?, ?) ON DUPLICATE KEY UPDATE value=?",
                      (name, str(value), str(value)))
    with _lock:
        _cache_until = 0.0


def init_from_env() -> None:
    """Copia nel database i valori del `.env` che non ci sono ancora."""
    # Una versione precedente salvava qui anche le credenziali del pannello
    db.execute("DELETE FROM settings WHERE name IN ('admin_username', 'admin_password')")
    present = _all(fresh=True)
    values = {
        "retention_days": min(max(config.RETENTION_DAYS, 0), RETENTION_MAX),
        "client_cert_days": min(max(config.CLIENT_CERT_DAYS, CERT_DAYS_MIN), CERT_DAYS_MAX),
    }
    missing = {k: v for k, v in values.items() if k not in present}
    if missing:
        save(missing)
        print(f"[settings] copiate nel database: {', '.join(missing)}", flush=True)


def retention_days(fresh: bool = False) -> int:
    return int(_all(fresh)["retention_days"])


def client_cert_days() -> int:
    return int(_all()["client_cert_days"])


def retention_text() -> str:
    days = retention_days()
    return f"{days} giorni" if days else "per sempre"


# ----------------------------------------------------------------------
# Accesso al pannello
# ----------------------------------------------------------------------
def check_login(username: str, password: str) -> bool:
    return bool(config.ADMIN_PASSWORD) and hmac.compare_digest(
        username.encode(), config.ADMIN_USERNAME.encode()
    ) & hmac.compare_digest(password.encode(), config.ADMIN_PASSWORD.encode())


@lru_cache(maxsize=1)
def session_tag() -> str:
    """Cambia con utente o password: le sessioni aperte con le credenziali precedenti decadono."""
    raw = f"{config.ADMIN_USERNAME}|{config.ADMIN_PASSWORD}"
    return hmac.new(store.session_key().encode(), raw.encode(), hashlib.sha256).hexdigest()[:16]


def session_user(session) -> str | None:
    """Utente di una sessione del pannello ancora valida, altrimenti None."""
    if not isinstance(session, dict) or not session.get("user"):
        return None
    return str(session["user"]) if session.get("tag") == session_tag() else None
