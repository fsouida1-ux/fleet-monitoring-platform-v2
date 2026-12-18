#!/bin/bash
set -euo pipefail
python /opt/fleet-bi/provision_metadata.py
# The elevated PostgreSQL credentials are not required after provisioning.
unset POSTGRES_USER POSTGRES_PASSWORD POSTGRES_DB
superset db upgrade
superset init
python /opt/fleet-bi/bootstrap_admin.py
