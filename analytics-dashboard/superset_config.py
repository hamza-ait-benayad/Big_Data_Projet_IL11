"""Configuration for the loopback-only coursework dashboard."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
if not SECRET_KEY.strip():
    raise RuntimeError("Set SUPERSET_SECRET_KEY in .env before starting Superset.")

SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"
