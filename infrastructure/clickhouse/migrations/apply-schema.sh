#!/bin/bash
# Run as the existing admin; never remove or reinitialize volumes.
set -euo pipefail
for file in /opt/fleet/migrations/*.sql; do
    echo "Applying $(basename "$file")"
    clickhouse-client --host "${CLICKHOUSE_HOST:-localhost}" \
        --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
        --multiquery < "$file"
done
