"""Backup, ripristino e sostituzione di emergenza della CA dal pannello (pagina Broker).

Il backup contiene CA, chiave SSH e certificati rilasciati con le revoche, cifrati con una
password (scrypt + AES-256-GCM). Il certificato del server e quello del pannello non servono:
vengono rifatti con la CA ripristinata.
"""
import base64
import json
import os
import threading
from datetime import datetime, timezone

from cryptography import x509
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.scrypt import Scrypt

from . import broker, db, local, pki, store

FORMAT = "broker-events-ca-backup-1"
MIN_PASSWORD = 10
MAX_BYTES = 50 * 1024 * 1024
LAST_BACKUP = "ca_backup_at"
NOT_IN_DB = "dispositivo non presente nel database"


class BackupError(Exception):
    pass


def _cipher(password: str, salt: bytes) -> AESGCM:
    return AESGCM(Scrypt(salt=salt, length=32, n=2**15, r=8, p=1).derive(password.encode()))


# ----------------------------------------------------------------------
# Backup
# ----------------------------------------------------------------------
def create_backup(password: str) -> bytes:
    with store.tx():  # CA e certificati dello stesso momento
        data = {
            "ca.key": pki.CA_KEY.read_text(),
            "ca.crt": pki.CA_CRT.read_text(),
            "ssh.key": store.SSH_KEY.read_text() if store.SSH_KEY.exists() else None,
            "certificates": store.certs(),
        }
        at = db.now()
    salt, nonce = os.urandom(16), os.urandom(12)
    body = _cipher(password, salt).encrypt(nonce, json.dumps(data).encode(), FORMAT.encode())
    b64 = lambda b: base64.b64encode(b).decode()  # noqa: E731
    out = {"format": FORMAT, "created_at": at, "salt": b64(salt), "nonce": b64(nonce), "data": b64(body)}
    local.kv_set(LAST_BACKUP, at)
    return json.dumps(out).encode()


def backup_status() -> dict:
    """Ultimo backup scaricato e quanti certificati sono stati rilasciati o revocati dopo."""
    at = local.kv_get(LAST_BACKUP)
    changed = len(store.certs("issued_at > ? OR revoked_at > ?", at, at)) if at else 0
    return {"at": at, "changed": changed}


def open_backup(raw: bytes, password: str) -> dict:
    """Decifra e controlla un backup, senza modificare nulla."""
    try:
        outer = json.loads(raw)
        if outer["format"] != FORMAT:
            raise ValueError
        salt, nonce, body = (base64.b64decode(outer[k], validate=True) for k in ("salt", "nonce", "data"))
    except (ValueError, KeyError, TypeError):
        raise BackupError("Il file non è un backup della CA.")
    try:
        data = json.loads(_cipher(password, salt).decrypt(nonce, body, FORMAT.encode()))
    except (InvalidTag, ValueError):
        raise BackupError("Password del backup errata, oppure file danneggiato.")
    try:
        key = serialization.load_pem_private_key(data["ca.key"].encode(), password=None)
        ca = x509.load_pem_x509_certificate(data["ca.crt"].encode())
        rows = [{k: r[k] for k in store.COLUMNS} for r in data["certificates"]]
        if pki.public_key_der(key.public_key()) != pki.public_key_der(ca.public_key()):
            raise ValueError
        for r in rows:
            int(r["serial"], 16)
            if r["revoked_at"]:
                datetime.fromisoformat(r["revoked_at"])
    except (ValueError, KeyError, TypeError, AttributeError):
        raise BackupError("Il contenuto del backup non è valido.")
    if ca.not_valid_after_utc <= datetime.now(timezone.utc):
        raise BackupError("La CA contenuta nel backup è scaduta.")
    return {**data, "certificates": rows}


# ----------------------------------------------------------------------
# Sostituzione della CA. Dopo va chiamato restart().
# ----------------------------------------------------------------------
def restore(data: dict) -> None:
    known = {r["id"] for r in db.q("SELECT id FROM devices")}
    with store.replacing():
        store.write_file(pki.CA_KEY, data["ca.key"])
        store.write_file(pki.CA_CRT, data["ca.crt"], 0o644)
        if data.get("ssh.key"):
            store.write_file(store.SSH_KEY, data["ssh.key"])
        # Si uniscono ai certificati attuali: una revoca fatta dopo il backup resta valida
        for r in data["certificates"]:
            store.add_cert(**r)
            if r["revoked_at"]:
                store.revoke_cert(r["serial"], r["revoke_reason"])
        # Senza il dispositivo nel database l'ACL scarterebbe le pesate: con il certificato
        # revocato l'in-out si registra di nuovo da solo e le tiene in coda
        for r in store.certs("revoked_at IS NULL"):
            if r["device_id"] not in known:
                store.revoke_cert(r["serial"], NOT_IN_DB)
        pki.issue_internal()


def regenerate() -> None:
    """CA nuova, da usare se la chiave è stata rubata: si rifanno anche le altre chiavi di /data/pki.

    I certificati della vecchia CA restano nell'elenco: un in-out può registrarsi di nuovo solo
    con la chiave che il broker conosce già, nessun altro può prendere il suo ID."""
    with store.replacing():
        pki.create_ca()
        store.SSH_KEY.unlink(missing_ok=True)
        store.SESSION_KEY.unlink(missing_ok=True)
        store.session_key()
        pki.issue_internal()


def restart() -> None:
    """Riavvia Mosquitto e il pannello, che ripartono da soli (supervisord). Il servizio di
    registrazione si riavvia per conto suo quando vede il nuovo certificato."""
    broker.terminate()
    threading.Thread(target=store.exit_process, args=(1.5,), daemon=True).start()
