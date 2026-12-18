#!/bin/bash
set -euo pipefail
# The disabled analytics profile must not require secrets during Compose interpolation.
names=(CLICKHOUSE_PASSWORD CLICKHOUSE_ANALYTICS_PASSWORD CLICKHOUSE_SYNC_PASSWORD CLICKHOUSE_BI_PASSWORD)
for name in "${names[@]}"; do
    value=${!name:-}
    if [[ ${#value} -lt 12 ]]; then
        echo "Missing or too short ClickHouse credential: $name (minimum 12 characters)" >&2
        exit 1
    fi
done
for ((i=0;i<${#names[@]};i++)); do
    a=${names[i]}
    for ((j=i+1;j<${#names[@]};j++)); do
        b=${names[j]}
        if [[ "${!a}" == "${!b}" ]]; then
            echo "ClickHouse credentials must be distinct" >&2
            exit 1
        fi
    done
done
exec /entrypoint.sh "$@"
