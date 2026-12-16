"""
Metrics Aggregator — service indépendant tournant en boucle.

Contrairement au Processing Consumer, ce service ne lit PAS Kafka.
Il scanne périodiquement l'état stocké en PostgreSQL pour calculer
des métriques agrégées et détecter des situations anormales qui ne
peuvent PAS être détectées au fil de l'eau (absence, délai).

Section 7 du cahier des charges.
"""
import logging
from datetime import datetime, timedelta, timezone

from db import get_connection
from delivery_shared.config import (
    get_driver_inactive_minutes,
    get_metrics_interval_seconds,
)
from delivery_shared.alerts import scan_driver_alerts, scan_delivery_alerts
from delivery_shared.shutdown import ShutdownController

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("metrics-aggregator")



def compute_driver_metrics(cur, window_start, window_end):
    """Agrège driver_positions par livreur sur la fenêtre [window_start, window_end)."""
    cur.execute(
        """
        INSERT INTO driver_metrics (driver_id, window_start, window_end, gps_events_count, avg_speed)
        SELECT driver_id, %s, %s, COUNT(*), AVG(speed)
        FROM driver_positions
        WHERE recorded_at >= %s AND recorded_at < %s
        GROUP BY driver_id
        """,
        (window_start, window_end, window_start, window_end),
    )
    logger.info("driver_metrics : %s ligne(s) insérée(s)", cur.rowcount)


def compute_delivery_metrics(cur, window_start, window_end):
    """Agrège orders sur la fenêtre [window_start, window_end).

    total_orders : commandes créées pendant la fenêtre (created_at).
    delivered_orders : commandes passées à DELIVERED pendant la fenêtre (updated_at).
    avg_delivery_min : durée moyenne créé->livré, calculée uniquement sur les
    commandes livrées pendant cette fenêtre (sinon la moyenne mélangerait des
    commandes en cours, sans durée de livraison encore connue).
    """
    cur.execute(
        """
        SELECT COUNT(*) FROM orders
        WHERE created_at >= %s AND created_at < %s
        """,
        (window_start, window_end),
    )
    total_orders = cur.fetchone()[0]

    cur.execute(
        """
        SELECT
            COUNT(*),
            AVG(EXTRACT(EPOCH FROM (updated_at - created_at)) / 60.0)
        FROM orders
        WHERE status = 'DELIVERED'
          AND updated_at >= %s AND updated_at < %s
        """,
        (window_start, window_end),
    )
    delivered_orders, avg_delivery_min = cur.fetchone()

    cur.execute(
        """
        INSERT INTO delivery_metrics
            (window_start, window_end, total_orders, delivered_orders, avg_delivery_min)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (window_start, window_end, total_orders, delivered_orders, avg_delivery_min),
    )
    logger.info(
        "delivery_metrics : total=%s delivered=%s avg_delivery_min=%s",
        total_orders, delivered_orders,
        round(avg_delivery_min, 2) if avg_delivery_min is not None else None,
    )

def run_cycle(
    interval_seconds: int,
    inactive_threshold_minutes: int,
):
    conn = get_connection()

    try:
        window_end = datetime.now(timezone.utc)
        window_start = window_end - timedelta(
            seconds=interval_seconds
        )

        with conn.cursor() as cur:
            logger.info(
                "Cycle démarré — fenêtre %s → %s",
                window_start,
                window_end,
            )

            compute_driver_metrics(cur, window_start, window_end)
            scan_driver_alerts(cur, window_end, inactive_threshold_minutes)

            compute_delivery_metrics(cur, window_start, window_end)
            scan_delivery_alerts(cur, window_end)

        conn.commit()
        logger.info("Cycle terminé")

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()



def main():
    shutdown = ShutdownController()
    shutdown.install()
    interval_seconds = get_metrics_interval_seconds()
    inactive_threshold_minutes = get_driver_inactive_minutes()

    logger.info(
        "Metrics Aggregator démarré (intervalle = %ss)",
        interval_seconds,
    )

    while not shutdown.is_requested():
        try:
            run_cycle(
                interval_seconds,
                inactive_threshold_minutes,
            )

        except Exception:
            logger.exception(
                "Erreur pendant le cycle — on continue"
            )

        shutdown.wait(interval_seconds)

    logger.info("Metrics Aggregator arrêté.")


if __name__ == "__main__":
    main()
