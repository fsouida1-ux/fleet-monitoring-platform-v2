"""Analytics scheduler entrypoint. Only the fleet_sync ClickHouse account."""
import argparse
import logging
import os

import clickhouse_connect
import psycopg2

from delivery_shared.analytics_jobs import AnalyticsIntervals, build_jobs, full_gps_job
from delivery_shared.config import (
    get_postgres_dsn, get_kafka_bootstrap_servers,
    get_technical_thresholds, get_threshold_interval_seconds,
)
from delivery_shared.scheduler import JobRunner, run_jobs
from delivery_shared.shutdown import ShutdownController
from delivery_shared.sync_raw import SyncSettings


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rebuild-gps-all", action="store_true", help="Rebuild retained GPS facts once")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s %(message)s")
    dsn = get_postgres_dsn()
    password = os.environ["CLICKHOUSE_SYNC_PASSWORD"]
    if not password:
        raise ValueError("CLICKHOUSE_SYNC_PASSWORD is required")
    host = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
    port = int(os.environ.get("CLICKHOUSE_HTTP_PORT", "8123"))
    shutdown = ShutdownController()
    shutdown.install()

    def connect():
        return psycopg2.connect(dsn, connect_timeout=5,
                                options="-c lock_timeout=5000 -c statement_timeout=15000")

    def client_factory():
        return clickhouse_connect.get_client(
            host=host, port=port, username="fleet_sync", password=password,
            connect_timeout=5, send_receive_timeout=30, query_retries=0)

    if args.rebuild_gps_all:
        from datetime import datetime, timezone
        status = JobRunner(connect).execute(full_gps_job(client_factory), datetime.now(timezone.utc))
        return 0 if status == "SUCCESS" else 1

    jobs = build_jobs(client_factory, get_kafka_bootstrap_servers(),
                      AnalyticsIntervals.from_env(), SyncSettings.from_env(),
                      get_technical_thresholds(), get_threshold_interval_seconds())
    run_jobs(jobs, JobRunner(connect), shutdown)
    logging.info("scheduled-jobs-analytics stopped")


if __name__ == "__main__":
    raise SystemExit(main())
