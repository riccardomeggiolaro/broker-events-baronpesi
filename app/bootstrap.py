"""Preparazione all'avvio del container: database, chiavi, CA, certificati, configurazione di Mosquitto."""
import sys

from . import broker, config, db, local, recovery, settings, store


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
    if not recovery.enabled():
        print(f"[bootstrap] ATTENZIONE: RECOVERY_KEY mancante o più corta di {config.RECOVERY_KEY_MIN} caratteri: "
              "se cambia la CA gli in-out con un indirizzo IP non si ricollegano da soli", flush=True)
    print("[bootstrap] configurazione pronta", flush=True)


if __name__ == "__main__":
    main()
