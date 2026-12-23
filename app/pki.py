"""CA interna: certificati del server, del pannello e dei dispositivi, revoche (CRL).

Tutte le chiavi sono ECDSA P-256. La CA firma:
- il certificato del server Mosquitto (SAN = BROKER_HOST + localhost)
- il certificato interno del pannello (CN = __monitor__)
- un certificato client per ogni dispositivo (CN = ID del dispositivo)

Chiavi e certificati stanno in file dentro PKI_DIR (vedi store.py): chi legge `ca.key` può
creare certificati validi.
"""
import ipaddress
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from . import config, db, store

CA_KEY = config.PKI_DIR / "ca.key"
CA_CRT = config.PKI_DIR / "ca.crt"
SERVER_KEY = config.PKI_DIR / "server.key"
SERVER_CRT = config.PKI_DIR / "server.crt"
MONITOR_KEY = config.PKI_DIR / "monitor.key"
MONITOR_CRT = config.PKI_DIR / "monitor.crt"
CRL = config.PKI_DIR / "crl.pem"

CA_DAYS = 365 * 30
SERVER_DAYS = 365 * 10
CRL_DAYS = 365 * 10  # la CRL viene comunque rigenerata a ogni avvio e a ogni revoca


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _key_pem(key) -> str:
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()


def _cert_pem(cert: x509.Certificate) -> str:
    return cert.public_bytes(serialization.Encoding.PEM).decode()


def load_cert(path: Path) -> x509.Certificate:
    return x509.load_pem_x509_certificate(path.read_bytes())


def _pair_exists(key_path: Path, crt_path: Path) -> bool:
    return key_path.exists() and crt_path.exists()


def _save_pair(key_path: Path, crt_path: Path, key, cert: x509.Certificate) -> None:
    store.write_file(key_path, _key_pem(key))
    store.write_file(crt_path, _cert_pem(cert), 0o644)


def _load_ca():
    key = serialization.load_pem_private_key(CA_KEY.read_bytes(), password=None)
    return key, load_cert(CA_CRT)


def create_ca() -> None:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([
        x509.NameAttribute(NameOID.COMMON_NAME, "Baron Pesi MQTT CA"),
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, "Baron Pesi"),
    ])
    now = _now()
    ski = x509.SubjectKeyIdentifier.from_public_key(key.public_key())
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=CA_DAYS))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True, content_commitment=False, key_encipherment=False,
                data_encipherment=False, key_agreement=False, key_cert_sign=True,
                crl_sign=True, encipher_only=False, decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(ski, critical=False)
        .sign(key, hashes.SHA256())
    )
    _save_pair(CA_KEY, CA_CRT, key, cert)


def ensure_ca() -> bool:
    """Crea la CA se manca. Ritorna True se è stata creata."""
    if _pair_exists(CA_KEY, CA_CRT):
        return False
    if store.certs_count()[0]:
        # Una CA nuova scollegherebbe tutti gli in-out: meglio fermarsi
        raise RuntimeError(f"in {config.PKI_DIR} mancano ca.key o ca.crt: ripristina un backup")
    create_ca()
    return True


def _issue(cn: str, days: int, server_names: list[str] | None = None, public_key=None):
    """Firma un nuovo certificato. Ritorna (chiave, certificato).

    Con `public_key` (richiesta CSR del dispositivo) la chiave privata resta sul
    dispositivo e il valore di ritorno per la chiave è None.
    """
    ca_key, ca_cert = _load_ca()
    key = None
    if public_key is None:
        key = ec.generate_private_key(ec.SECP256R1())
        public_key = key.public_key()
    now = _now()
    builder = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)]))
        .issuer_name(ca_cert.subject)
        .public_key(public_key)
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=days))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True, content_commitment=False, key_encipherment=False,
                data_encipherment=False, key_agreement=True, key_cert_sign=False,
                crl_sign=False, encipher_only=False, decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(public_key), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), critical=False
        )
    )
    if server_names is not None:
        sans = []
        for n in server_names:
            try:
                sans.append(x509.IPAddress(ipaddress.ip_address(n)))
            except ValueError:
                sans.append(x509.DNSName(n))
        builder = builder.add_extension(x509.SubjectAlternativeName(sans), critical=False)
        builder = builder.add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False
        )
    else:
        builder = builder.add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False
        )
    return key, builder.sign(ca_key, hashes.SHA256())


def server_names() -> list[str]:
    names = [config.BROKER_HOST, "localhost", "127.0.0.1"]
    return list(dict.fromkeys(n for n in names if n))


def _issued_by_ca(cert: x509.Certificate) -> bool:
    try:
        cert.verify_directly_issued_by(load_cert(CA_CRT))
        return True
    except Exception:
        return False


def ensure_server_cert(force: bool = False) -> bool:
    """Crea (o ricrea se l'host è cambiato) il certificato del broker."""
    if _pair_exists(SERVER_KEY, SERVER_CRT) and not force:
        cert = load_cert(SERVER_CRT)
        try:
            san = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
            current = {str(v) for v in san.get_values_for_type(x509.DNSName)}
            current |= {str(v) for v in san.get_values_for_type(x509.IPAddress)}
        except x509.ExtensionNotFound:
            current = set()
        expiring = cert.not_valid_after_utc < _now() + timedelta(days=30)
        if set(server_names()) <= current and not expiring and _issued_by_ca(cert):
            return False
    key, cert = _issue(config.BROKER_HOST, SERVER_DAYS, server_names())
    _save_pair(SERVER_KEY, SERVER_CRT, key, cert)
    return True


def ensure_monitor_cert() -> None:
    if _pair_exists(MONITOR_KEY, MONITOR_CRT):
        cert = load_cert(MONITOR_CRT)
        if cert.not_valid_after_utc > _now() + timedelta(days=30) and _issued_by_ca(cert):
            return
    key, cert = _issue(config.MONITOR_ID, SERVER_DAYS)
    _save_pair(MONITOR_KEY, MONITOR_CRT, key, cert)


# ----------------------------------------------------------------------
# Certificati dei dispositivi
# ----------------------------------------------------------------------
def sign_device_csr(device_id: str, public_key, days: int) -> tuple[str, x509.Certificate]:
    """Firma la chiave pubblica di una richiesta (CSR) del dispositivo: la chiave privata resta sull'in-out."""
    _, cert = _issue(device_id, days, public_key=public_key)
    serial = format(cert.serial_number, "x")
    _register(device_id, serial, cert)
    return serial, cert


def public_key_der(public_key) -> bytes:
    return public_key.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)


def issued_public_key(pem: str) -> bytes:
    """Chiave pubblica (DER) di un certificato emesso."""
    return public_key_der(x509.load_pem_x509_certificate(pem.encode()).public_key())


def _register(device_id: str, serial: str, cert: x509.Certificate) -> None:
    store.add_cert(
        serial=serial,
        device_id=device_id,
        pem=_cert_pem(cert),
        not_before=cert.not_valid_before_utc.isoformat(timespec="seconds"),
        not_after=cert.not_valid_after_utc.isoformat(timespec="seconds"),
        issued_at=db.now(),
    )


def revoke(serial: str, reason: str = "") -> None:
    store.revoke_cert(serial, reason)


def write_crl() -> None:
    ca_key, ca_cert = _load_ca()
    now = _now()
    builder = (
        x509.CertificateRevocationListBuilder()
        .issuer_name(ca_cert.subject)
        .last_update(now - timedelta(minutes=5))
        .next_update(now + timedelta(days=CRL_DAYS))
    )
    for row in store.certs("revoked_at IS NOT NULL"):
        revoked = (
            x509.RevokedCertificateBuilder()
            .serial_number(int(row["serial"], 16))
            .revocation_date(datetime.fromisoformat(row["revoked_at"]))
            .build()
        )
        builder = builder.add_revoked_certificate(revoked)
    # Canale chiuso: i certificati validi del dispositivo sono "sospesi" (certificateHold),
    # una revoca temporanea che sparisce dalla CRL quando il canale viene riaperto.
    closed = {r["id"] for r in db.q("SELECT id FROM devices WHERE channel_open = 0")}
    for row in store.certs("revoked_at IS NULL"):
        if row["device_id"] not in closed:
            continue
        revoked = (
            x509.RevokedCertificateBuilder()
            .serial_number(int(row["serial"], 16))
            .revocation_date(now)
            .add_extension(x509.CRLReason(x509.ReasonFlags.certificate_hold), critical=False)
            .build()
        )
        builder = builder.add_revoked_certificate(revoked)
    crl = builder.sign(ca_key, hashes.SHA256())
    store.write_file(CRL, crl.public_bytes(serialization.Encoding.PEM).decode(), 0o644)


def cert_info(path: Path) -> dict:
    cert = load_cert(path)
    return {
        "subject": cert.subject.rfc4514_string(),
        "serial": format(cert.serial_number, "x"),
        "not_before": cert.not_valid_before_utc,
        "not_after": cert.not_valid_after_utc,
        "fingerprint": cert.fingerprint(hashes.SHA256()).hex(":").upper(),
    }


def issued_by_current_ca(pem: str) -> bool:
    return _issued_by_ca(x509.load_pem_x509_certificate(pem.encode()))


def issue_internal() -> None:
    """Certificati del server e del pannello, e CRL, con la CA attuale."""
    if ensure_server_cert():
        print(f"[pki] certificato server creato per {', '.join(server_names())}", flush=True)
    ensure_monitor_cert()
    write_crl()


def bootstrap() -> None:
    if ensure_ca():
        print(f"[pki] CA creata in {config.PKI_DIR}", flush=True)
        if db.q1("SELECT COUNT(*) AS n FROM devices")["n"]:
            text = ("creata una CA nuova: gli in-out già registrati devono registrarsi di nuovo. Se hai spostato "
                    "il container, copia anche /data/pki dal vecchio e riavvia")
            db.add_event("admin", None, text)
            print(f"[pki] ATTENZIONE: {text}", flush=True)
    issue_internal()
