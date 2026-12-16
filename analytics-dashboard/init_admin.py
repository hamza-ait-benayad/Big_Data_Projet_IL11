"""Initialize the local Superset account on an empty metadata volume."""

import os

from superset.app import create_app


def main() -> None:
    password = os.environ["SUPERSET_ADMIN_PASSWORD"]
    if not password:
        raise RuntimeError("Set SUPERSET_ADMIN_PASSWORD in .env before starting Superset.")
    app = create_app()
    with app.app_context():
        security = app.appbuilder.sm
        if security.find_user(username="admin") is None:
            user = security.add_user(
                "admin",
                "IL-11",
                "Admin",
                "admin@example.invalid",
                security.find_role("Admin"),
                password=password,
            )
            if not user:
                raise RuntimeError("Could not initialize the Superset administrator.")


if __name__ == "__main__":
    main()
