#!/bin/bash
set -euo pipefail
export PATH="/app/.venv/bin:$PATH"
echo "=== Superset metadata migrations ==="
superset db upgrade
superset init
echo "=== Superset and database capabilities ==="
python /qualification/qualification.py
echo "CANDIDATE_DEPENDENCIES_BEGIN"
uv --no-cache pip freeze --python /app/.venv/bin/python
echo "CANDIDATE_DEPENDENCIES_END"
