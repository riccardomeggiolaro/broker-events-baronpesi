"""Recupero automatico degli in-out quando cambia la CA, senza bisogno di un dominio.

Ogni in-out riceve un suo segreto, derivato da RECOVERY_KEY, mentre la CA è ancora quella che
conosce (richiesta firmata con la sua chiave). Se poi trova una CA diversa manda un numero casuale:
solo chi ha RECOVERY_KEY può rispondere con una prova valida per quella CA e quell'in-out.
"""
import hashlib
import hmac

from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding

from . import config, pki, store


def enabled() -> bool:
    return len(config.RECOVERY_KEY) >= config.RECOVERY_KEY_MIN


def device_secret(device_id: str) -> str:
    return hmac.new(config.RECOVERY_KEY.encode(), f"baronpesi-device|{device_id}".encode(), hashlib.sha256).hexdigest()


def _key_id() -> str:
    """Identifica RECOVERY_KEY senza rivelarla: se cambia, i codici già consegnati non valgono più."""
    return hmac.new(config.RECOVERY_KEY.encode(), b"baronpesi-key-id", hashlib.sha256).hexdigest()[:16]


def delivered(device_id: str) -> None:
    store.recovery_delivered(device_id, _key_id())


def ready() -> dict[str, str]:
    """In-out che riconosceranno questo broker anche con una CA nuova: {id: ultima consegna del codice}."""
    return store.recovery_devices(_key_id()) if enabled() else {}


def ca_fingerprint(ca: x509.Certificate) -> str:
    return ca.fingerprint(hashes.SHA256()).hex()


def request_is_valid(device_id: str, signature: bytes) -> bool:
    """La richiesta del segreto è firmata con la chiave di un certificato valido del dispositivo?"""
    # Con l'impronta della CA la firma vale solo per questo broker
    message = f"baronpesi-secret|{device_id}|{ca_fingerprint(pki.load_cert(pki.CA_CRT))}".encode()
    for row in store.certs("device_id=? AND revoked_at IS NULL", device_id):
        key = x509.load_pem_x509_certificate(row["pem"].encode()).public_key()
        try:
            if isinstance(key, ec.EllipticCurvePublicKey):
                key.verify(signature, message, ec.ECDSA(hashes.SHA256()))
            else:
                key.verify(signature, message, padding.PKCS1v15(), hashes.SHA256())
            return True
        except InvalidSignature:
            continue
    return False


def ca_proof(device_id: str, nonce: str) -> dict:
    """CA attuale e prova che viene da questo broker."""
    ca = pki.load_cert(pki.CA_CRT)
    message = f"baronpesi-ca|{device_id}|{nonce}|{ca_fingerprint(ca)}".encode()
    return {
        "ca": ca.public_bytes(serialization.Encoding.PEM).decode(),
        "proof": hmac.new(device_secret(device_id).encode(), message, hashlib.sha256).hexdigest(),
    }
