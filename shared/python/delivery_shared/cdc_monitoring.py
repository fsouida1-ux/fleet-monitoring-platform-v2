"""Read-only CDC monitoring: distinguish disabled, down, and unknown."""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import urlopen

from .pipeline_metrics import emit_metric
from .monitoring_jobs import collect_cdc_unavailable


@dataclass(frozen=True)
class CdcSettings:
    enabled: bool = False
    url: str = "http://kafka-connect:8083"
    connector: str = "fleet-orders-cdc-test"
    slot: str = "fleet_outbox_test"

    def __post_init__(self):
        parsed = urlsplit(self.url)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname
                or parsed.username or parsed.password or parsed.query or parsed.fragment
                or parsed.path not in ("", "/")):
            raise ValueError("CDC_CONNECT_URL must be a credential-free HTTP(S) base URL")
        if not self.connector.strip() or not self.slot.strip():
            raise ValueError("CDC connector and slot names are required")

    @classmethod
    def from_env(cls):
        enabled = os.getenv("CDC_MONITORING_ENABLED", "false").strip().lower()
        if enabled not in ("true", "false"):
            raise ValueError("CDC_MONITORING_ENABLED must be true or false")
        return cls(enabled == "true", os.getenv("CDC_CONNECT_URL", cls.url),
                   os.getenv("CDC_CONNECTOR_NAME", cls.connector),
                   os.getenv("CDC_SLOT_NAME", cls.slot))


def sample_connector(settings, opener=urlopen):
    """Return value and diagnostic tags; never persist traces or credentials."""
    url = settings.url.rstrip("/") + "/connectors/" + quote(settings.connector, safe="") + "/status"
    try:
        with opener(url, timeout=5) as response:
            data = json.loads(response.read(65536))
    except HTTPError as exc:
        if exc.code == 404:
            return 0, {"status": "DOWN", "reason": "CONNECTOR_NOT_FOUND"}
        if exc.code in (500, 502, 503, 504):
            return 0, {"status": "DOWN", "reason": "CONNECT_API_ERROR", "http_status": exc.code}
        return None, {"status": "UNAVAILABLE", "reason": "CONNECT_HTTP_ERROR", "http_status": exc.code}
    except (URLError, TimeoutError, OSError):
        return 0, {"status": "DOWN", "reason": "CONNECT_API_UNREACHABLE"}
    except (ValueError, UnicodeError):
        return None, {"status": "UNAVAILABLE", "reason": "INVALID_CONNECT_RESPONSE"}

    try:
        state = data["connector"]["state"]
        tasks = data["tasks"]
        if not isinstance(tasks, list):
            raise ValueError
        states = [task["state"] for task in tasks]
        known = {"RUNNING", "FAILED", "PAUSED", "UNASSIGNED", "RESTARTING", "STOPPED", "DESTROYED"}
        if not isinstance(state, str) or state not in known or any(
            not isinstance(s, str) or s not in known for s in states
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        return None, {"status": "UNAVAILABLE", "reason": "INVALID_CONNECT_RESPONSE"}
    running = state == "RUNNING" and states == ["RUNNING"]
    return int(running), {"status": "OK" if running else "DOWN",
                          "connector_state": state, "task_states": states}


def sample_slot(cur, slot):
    # A slot is database-specific. A missing slot or absent LSN is not zero lag.
    cur.execute("""SELECT active, confirmed_flush_lsn::text, restart_lsn::text,
        pg_current_wal_lsn()::text,
        pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint,
        pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint
        FROM pg_replication_slots
        WHERE slot_name=%s AND database=current_database()
          AND slot_type='logical' AND plugin='pgoutput'""", (slot,))
    row = cur.fetchone()
    if row is None:
        return (None, None, None), {"status": "UNAVAILABLE", "reason": "SLOT_NOT_FOUND"}
    active, confirmed, restart, current, lag, retained = row
    return (int(active), lag if lag is not None and lag >= 0 else None,
            retained if retained is not None and retained >= 0 else None), {
                "status": "OK", "confirmed_flush_lsn": confirmed,
                "restart_lsn": restart, "current_wal_lsn": current}


def collect_cdc(cur, settings, opener=urlopen):
    if not settings.enabled:
        collect_cdc_unavailable(cur)
        emit_metric(cur, "cdc_slot_active", None,
                    {"status": "UNAVAILABLE", "reason": "CDC_PROFILE_NOT_DEPLOYED"})
        return
    at = datetime.now(timezone.utc)
    identity = {"connector": settings.connector, "slot": settings.slot}
    running, tags = sample_connector(settings, opener)
    emit_metric(cur, "cdc_connector_running", running, {**identity, **tags},
                "INFO" if running == 1 else "WARNING", at)
    values, tags = sample_slot(cur, settings.slot)
    for name, value in zip(("cdc_slot_active", "cdc_lag_bytes", "cdc_wal_retained_bytes"), values):
        metric_tags = {**identity, **tags}
        if value is None and tags["status"] == "OK":
            metric_tags.update(status="UNAVAILABLE", reason="LSN_NOT_AVAILABLE")
        emit_metric(cur, name, value, metric_tags,
                    "WARNING" if value is None or (name == "cdc_slot_active" and value == 0)
                    else "INFO", at)
