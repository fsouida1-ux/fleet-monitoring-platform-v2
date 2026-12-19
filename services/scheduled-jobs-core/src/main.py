"""Operational scheduler, independent of Kafka consumers and legacy aggregation."""
import logging
import psycopg2

from delivery_shared.config import (
    get_postgres_dsn, get_kafka_bootstrap_servers, get_driver_inactive_minutes,
    get_alert_scan_interval_seconds, get_speed_expiry_minutes, get_lag_interval_seconds,
    get_cdc_interval_seconds, get_threshold_interval_seconds, get_technical_thresholds,
)
from delivery_shared.monitoring_jobs import scan_alerts, collect_lag
from delivery_shared.cdc_monitoring import CdcSettings, collect_cdc
from delivery_shared.technical_thresholds import evaluate
from delivery_shared.scheduler import Job, JobRunner, run_jobs
from delivery_shared.shutdown import ShutdownController


def main():
    logging.basicConfig(level=logging.INFO,format="%(asctime)s [%(levelname)s] %(name)s %(message)s")
    dsn = get_postgres_dsn()
    bootstrap = get_kafka_bootstrap_servers()
    inactive = get_driver_inactive_minutes()
    expiry = get_speed_expiry_minutes()
    thresholds = get_technical_thresholds()
    cdc = CdcSettings.from_env()
    shutdown = ShutdownController()
    shutdown.install()

    def connect():
        return psycopg2.connect(dsn,connect_timeout=5,
                                options="-c lock_timeout=5000 -c statement_timeout=15000")

    jobs = [
        Job("alert_scan",get_alert_scan_interval_seconds(),lambda cur: scan_alerts(cur,inactive,expiry)),
        Job("consumer_lag",get_lag_interval_seconds(),lambda cur: collect_lag(cur,bootstrap)),
        Job("cdc_collection",get_cdc_interval_seconds(),lambda cur: collect_cdc(cur,cdc)),
        Job("technical_thresholds",get_threshold_interval_seconds(),lambda cur: evaluate(cur,thresholds)),
    ]
    run_jobs(jobs,JobRunner(connect),shutdown)
    logging.info("scheduled-jobs-core stopped")


if __name__=="__main__":
    main()
