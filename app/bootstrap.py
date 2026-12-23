"""Preparazione all'avvio del container: database, chiavi, CA, certificati, configurazione di Mosquitto."""
import sys

from . import broker, db, local, settings, store


def main() -> None:
    try:
        db.wait_ready()
    except (RuntimeError, db.Unavailable) as e:
        sys.exit(f"[bootstrap] avvio interrotto: {e}")
    db.init()
    settings.init_from_env()
    local.init()
    try:
        store.bootstrap()
        broker.bootstrap()
    except RuntimeError as e:
        sys.exit(f"[bootstrap] avvio interrotto: {e}")
    print("[bootstrap] configurazione pronta", flush=True)


if __name__ == "__main__":
    main()
