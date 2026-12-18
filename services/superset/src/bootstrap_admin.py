"""Create the initial local account once; never silently reset it."""
import os
import sys

from superset.app import create_app


def main():
    username = os.environ["SUPERSET_ADMIN_USERNAME"]
    password = os.environ["SUPERSET_ADMIN_PASSWORD"]
    if not username.strip() or len(password) < 12:
        raise ValueError("Set a nonempty username and strong admin password")
    app = create_app()
    with app.app_context():
        manager = app.appbuilder.sm
        role = manager.find_role("Admin")
        if role is None:
            raise RuntimeError("Missing Admin role; run superset init first")
        user = manager.find_user(username=username)
        if user is None:
            user = manager.add_user(
                username=username, first_name="Fleet", last_name="Admin",
                email="fleet-admin@example.invalid", role=role, password=password,
            )
            if not user:
                raise RuntimeError("Admin creation failed")
        elif role not in user.roles or not user.active:
            raise RuntimeError("Existing account is not an active admin")
    print("PASS: local Superset admin exists (existing password preserved)", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Admin bootstrap failed: {type(exc).__name__}", file=sys.stderr)
        raise SystemExit(1)
