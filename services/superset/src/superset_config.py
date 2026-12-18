"""Local BI only: PostgreSQL metadata and synchronous analytical requests."""
import os
from sqlalchemy.engine import URL

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
if len(SECRET_KEY) < 32:
    raise ValueError("Set a unique SUPERSET_SECRET_KEY of at least 32 characters")
SQLALCHEMY_DATABASE_URI = URL.create(
    "postgresql+psycopg2", username="fleet_superset",
    password=os.environ["SUPERSET_META_PASSWORD"],
    host="postgres", port=5432, database="superset_meta",
).render_as_string(hide_password=False)

FEATURE_FLAGS = {
    "GLOBAL_ASYNC_QUERIES": False,
    "ALERT_REPORTS": False,
    "THUMBNAILS": False,
}
# Single web worker, loopback-only development deployment.
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
FILTER_STATE_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
EXPLORE_FORM_DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
