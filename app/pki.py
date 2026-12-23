"""CA interna: certificati del server, del pannello e dei dispositivi, revoche (CRL).

Tutte le chiavi sono ECDSA P-256. La CA firma:
- il certificato del server Mosquitto (SAN = BROKER_HOST + localhost)
- il certificato interno del pannello (CN = __monitor__)
- un certificato client per ogni dispositivo (CN = ID del dispositivo)

Chiavi e certificati stanno nel database (`secrets` e `certificates.pem`). In PKI_DIR ci
sono solo le copie che Mosquitto e i client MQTT devono leggere da file, riscritte a ogni
avvio. La chiave della CA non viene mai scritta su disco.
"""
import ipaddress
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from . import config, db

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


def _write_file(path: Path, text: str, mode: int) -> None:
    # Nome temporaneo univoco: pannello e servizio di registrazione possono scrivere insieme
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    tmp.touch(mode=0o600)
    tmp.write_text(text)
    tmp.chmod(mode)
    tmp.replace(path)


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


def _load_pair(name: str) -> tuple[str, str] | None:
    """(chiave, certificato) in PEM dal database, None se non sono ancora stati creati."""
    key, crt = db.secret_get(f"{name}.key"), db.secret_get(f"{name}.crt")
    if key is None and crt is None:
        return None
    if key is None or crt is None:
        raise RuntimeError(f"nel database manca la chiave o il certificato '{name}': ripristina un backup")
    return key, crt


def _load_ca():
    pair = _load_pair("ca")
    if pair is None:
        raise RuntimeError("CA non presente nel database")
    key = serialization.load_pem_private_key(pair[0].encode(), password=None)
    return key, x509.load_pem_x509_certificate(pair[1].encode())


def ensure_ca() -> bool:
    """Crea la CA se manca. Ritorna True se è stata creata."""
    if _load_pair("ca"):
        return False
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
    with db.tx():
        db.secret_add("ca.key", _key_pem(key))
        db.secret_add("ca.crt", _cert_pem(cert))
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


def _save_pair(name: str, key, cert: x509.Certificate) -> None:
    with db.tx():
        db.secret_set(f"{name}.key", _key_pem(key))
        db.secret_set(f"{name}.crt", _cert_pem(cert))


def server_names() -> list[str]:
    names = [config.BROKER_HOST, "localhost", "127.0.0.1"]
    return list(dict.fromkeys(n for n in names if n))


def ensure_server_cert(force: bool = False) -> bool:
    """Crea (o ricrea se l'host è cambiato) il certificato del broker."""
    pair = _load_pair("server")
    if pair and not force:
        cert = x509.load_pem_x509_certificate(pair[1].encode())
        try:
            san = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
            current = {str(v) for v in san.get_values_for_type(x509.DNSName)}
            current |= {str(v) for v in san.get_values_for_type(x509.IPAddress)}
        except x509.ExtensionNotFound:
            current = set()
        expiring = cert.not_valid_after_utc < _now() + timedelta(days=30)
        if set(server_names()) <= current and not expiring:
            return False
    key, cert = _issue(config.BROKER_HOST, SERVER_DAYS, server_names())
    _save_pair("server", key, cert)
    return True


def ensure_monitor_cert() -> None:
    pair = _load_pair("monitor")
    if pair:
        if x509.load_pem_x509_certificate(pair[1].encode()).not_valid_after_utc > _now() + timedelta(days=30):
            return
    key, cert = _issue(config.MONITOR_ID, SERVER_DAYS)
    _save_pair("monitor", key, cert)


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
    db.conn().execute(
        "INSERT INTO certificates(serial, device_id, pem, not_before, not_after, issued_at) VALUES(?,?,?,?,?,?)",
        (
            serial,
            device_id,
            _cert_pem(cert),
            cert.not_valid_before_utc.isoformat(timespec="seconds"),
            cert.not_valid_after_utc.isoformat(timespec="seconds"),
            db.now(),
        ),
    )


def revoke(serial: str, reason: str = "") -> None:
    db.conn().execute(
        "UPDATE certificates SET revoked_at=?, revoke_reason=? WHERE serial=? AND revoked_at IS NULL",
        (db.now(), reason, serial),
    )


def write_crl() -> None:
    ca_key, ca_cert = _load_ca()
    now = _now()
    builder = (
        x509.CertificateRevocationListBuilder()
        .issuer_name(ca_cert.subject)
        .last_update(now - timedelta(minutes=5))
        .next_update(now + timedelta(days=CRL_DAYS))
    )
    for row in db.q("SELECT serial, revoked_at FROM certificates WHERE revoked_at IS NOT NULL"):
        revoked = (
            x509.RevokedCertificateBuilder()
            .serial_number(int(row["serial"], 16))
            .revocation_date(datetime.fromisoformat(row["revoked_at"]))
            .build()
        )
        builder = builder.add_revoked_certificate(revoked)
    # Canale chiuso: i certificati validi del dispositivo sono "sospesi" (certificateHold),
    # una revoca temporanea che sparisce dalla CRL quando il canale viene riaperto.
    held = db.q(
        """SELECT c.serial FROM certificates c JOIN devices d ON d.id = c.device_id
           WHERE c.revoked_at IS NULL AND d.channel_open = 0"""
    )
    for row in held:
        revoked = (
            x509.RevokedCertificateBuilder()
            .serial_number(int(row["serial"], 16))
            .revocation_date(now)
            .add_extension(x509.CRLReason(x509.ReasonFlags.certificate_hold), critical=False)
            .build()
        )
        builder = builder.add_revoked_certificate(revoked)
    crl = builder.sign(ca_key, hashes.SHA256())
    _write_file(CRL, crl.public_bytes(serialization.Encoding.PEM).decode(), 0o644)


def cert_info(path: Path) -> dict:
    cert = load_cert(path)
    return {
        "subject": cert.subject.rfc4514_string(),
        "serial": format(cert.serial_number, "x"),
        "not_before": cert.not_valid_before_utc,
        "not_after": cert.not_valid_after_utc,
        "fingerprint": cert.fingerprint(hashes.SHA256()).hex(":").upper(),
    }


def _set_aside_old_pki() -> None:
    """Se in PKI_DIR c'è la CA di un'installazione precedente al database esterno (l'unica
    con ca.key su disco), la conserva con un altro nome invece di sovrascriverla."""
    if (config.PKI_DIR / "ca.key").exists():
        old = config.PKI_DIR.with_name(f"pki.old-{_now():%Y%m%d%H%M%S}")
        config.PKI_DIR.rename(old)
        print(f"[pki] CA precedente conservata in {old}: non è più usata", flush=True)


def bootstrap() -> None:
    _set_aside_old_pki()
    config.PKI_DIR.mkdir(parents=True, exist_ok=True)
    config.PKI_DIR.chmod(0o700)
    if ensure_ca():
        print("[pki] CA creata e salvata nel database", flush=True)
    if ensure_server_cert():
        print(f"[pki] certificato server creato per {', '.join(server_names())}", flush=True)
    ensure_monitor_cert()
    _write_file(CA_CRT, db.secret_get("ca.crt"), 0o644)
    for name, key_path, crt_path in (("server", SERVER_KEY, SERVER_CRT), ("monitor", MONITOR_KEY, MONITOR_CRT)):
        key, crt = _load_pair(name)
        _write_file(key_path, key, 0o600)
        _write_file(crt_path, crt, 0o644)
    write_crl()
