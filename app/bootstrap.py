"""Preparazione all'avvio del container: database, CA, certificati, configurazione di Mosquitto."""
import sys

from . import broker, db, local, settings


def main() -> None:
    try:
        db.wait_ready()
    except (RuntimeError, db.Unavailable) as e:
        sys.exit(f"[bootstrap] avvio interrotto: {e}")
    db.init()
    db.session_key()
    settings.init_from_env()
    local.init()
    broker.bootstrap()
    print("[bootstrap] configurazione pronta", flush=True)


if __name__ == "__main__":
    main()
