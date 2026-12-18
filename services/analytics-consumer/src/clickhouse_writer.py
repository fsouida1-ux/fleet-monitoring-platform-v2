"""Synchronous inserts through the qualified clickhouse-connect client.

The client factory is supplied by the runtime. Only the worker thread uses
this writer; no ClickHouse connection is required for unit tests.
"""
import logging
import re

from analytics_mapping import GPS_COLUMNS, ORDER_COLUMNS
from delivery_shared.retry_policy import InfrastructureUnavailable, is_infrastructure_error
from ingest_version import IngestVersionClock

LOG = logging.getLogger(__name__)
TABLE_COLUMNS = {"raw.order_events": ORDER_COLUMNS, "raw.gps_events": GPS_COLUMNS}

# Server-side configuration, authorization, network, capacity and read-only
# failures cannot be attributed to a single record. Unknown exceptions retain
# the shared S3 event retry + health-check policy.
INFRA_CODES = {16, 47, 60, 81, 164, 202, 209, 210, 241, 243, 252, 279, 497, 516}
TRANSPORT_NAMES = {
    "ConnectTimeoutError", "ReadTimeoutError", "MaxRetryError", "ProtocolError",
    "NewConnectionError", "ConnectionClosed", "SSLError", "HTTPError",
    "ClickHouseConnectionError",
}


def is_clickhouse_infrastructure_error(exc):
    if is_infrastructure_error(exc) or isinstance(exc, (OSError, TimeoutError)):
        return True
    # Check specific server codes before generic HTTP statuses; ClickHouse
    # can return HTTP 500 for data errors too.
    code = getattr(exc, "code", None)
    if type(code) is int and code in INFRA_CODES:
        return True
    message = str(exc)
    match = re.search(r"\bCode:\s*(\d+)\b", message)
    if match:
        return int(match.group(1)) in INFRA_CODES
    names = {cls.__name__ for cls in type(exc).__mro__}
    if names & TRANSPORT_NAMES or "ProgrammingError" in names:
        return True
    return bool(re.search(r"\b(?:HTTP (?:status )?code|HTTP status)\s*[:=]?\s*(?:401|403|429|5\d\d)\b",
                          message, flags=re.I))


class ClickHouseWriter:
    def __init__(self, client_factory):
        self._factory = client_factory
        self._client = None

    def _get_client(self):
        if self._client is None:
            try:
                self._client = self._factory()
            except Exception as exc:
                raise InfrastructureUnavailable("ClickHouse connection failed") from exc
        return self._client

    def close(self):
        client, self._client = self._client, None
        if client is not None:
            try:
                client.close()
            except Exception as exc:
                LOG.warning("ClickHouse client close failed: %s", type(exc).__name__)

    def insert(self, rows):
        if not rows:
            raise ValueError("Empty insert")
        table, columns = rows[0].table, rows[0].columns
        if table not in TABLE_COLUMNS or columns != TABLE_COLUMNS[table]:
            raise InfrastructureUnavailable("Unexpected raw table/column mapping")
        if any(row.table != table or row.columns != columns or len(row.values) != len(columns)
               for row in rows):
            raise InfrastructureUnavailable("Incompatible insert rows")
        try:
            # Explicitly disable async inserts: successful return must mean
            # the synchronous insert has completed on the single-node target.
            self._get_client().insert(table, [row.values for row in rows],
                                      column_names=list(columns), settings={"async_insert": 0})
        except Exception as exc:
            if is_clickhouse_infrastructure_error(exc):
                self.close()
                raise InfrastructureUnavailable("ClickHouse insert unavailable") from exc
            raise

    def healthy(self):
        try:
            client = self._get_client()
            if client.query("SELECT 1").result_rows != [(1,)]:
                return False
            # Verify actual destination schema/read access, not only the ping.
            for table, columns in TABLE_COLUMNS.items():
                client.query(f"SELECT {', '.join(columns)} FROM {table} LIMIT 0")
            return True
        except Exception:
            self.close()
            return False

    def new_version_clock(self):
        """Start above the durable maximum across both raw event tables."""
        try:
            client = self._get_client()
            maxima = [client.query(f"SELECT max(ingest_version) FROM {table}").result_rows[0][0]
                      for table in TABLE_COLUMNS]
            return IngestVersionClock(max(0, *(v if v is not None else 0 for v in maxima)))
        except Exception as exc:
            self.close()
            raise InfrastructureUnavailable("Unable to initialize ingest version") from exc
