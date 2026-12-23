"""Reimposta utente e password del pannello: docker exec -it mqtt-broker python -m app.reset_password"""
import getpass
import sys

from . import db, settings


def main() -> None:
    username = input("Utente [admin]: ").strip() or "admin"
    password = getpass.getpass(f"Nuova password (almeno {settings.PASSWORD_MIN} caratteri): ")
    if len(password) < settings.PASSWORD_MIN:
        sys.exit("Password troppo corta: non è cambiato nulla.")
    if getpass.getpass("Ripeti la password: ") != password:
        sys.exit("Le password non coincidono: non è cambiato nulla.")
    try:
        settings.set_admin(username, password)
    except db.Unavailable as e:
        sys.exit(f"Non è cambiato nulla: {e}")
    db.add_event("admin", None, "credenziali del pannello reimpostate da riga di comando")
    print("Fatto: accedi al pannello con le nuove credenziali.")


if __name__ == "__main__":
    main()
