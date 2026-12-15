"""
Order Simulator — fait avancer des commandes à travers leurs statuts
pour exercer le trigger PostgreSQL (outbox_events) et, en aval,
le DB Producer déjà en place (section 5.1).

Contrairement à gps-simulator, ce service ne publie JAMAIS dans Kafka
directement : il se contente de modifier orders.status. C'est le trigger
PostgreSQL (014_orders_contract_v2.sql) qui écrit dans outbox_events, et db-producer qui s'occupe de la publication.
"""

import logging
import random
import os
from dataclasses import dataclass, field

import psycopg2
from order_data import generate_order_data

from delivery_shared.config import get_postgres_dsn

from delivery_shared.shutdown import ShutdownController

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [order-simulator] %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

TICK_SECONDS = 3  # une vérification/action toutes les 3 secondes

# Statuts dans l'ordre du chemin nominal.
STATUS_SEQUENCE = ["CREATED", "ASSIGNED", "PICKED_UP", "IN_TRANSIT", "DELIVERED"]

@dataclass
class SimulatedOrder:
    """
    Représente une commande en cours de simulation.

    order_id : rempli après l'INSERT initial (retourné par PostgreSQL).
    profile_type : "normal" | "slow_delivery" | "cancelled" — détermine
    le comportement une fois la commande créée.
    next_transition_tick : tick auquel la prochaine transition doit avoir lieu
    (délai aléatoire, différent selon le profil).
    """
    order_id: int
    profile_type: str
    status_index: int = 0  # position actuelle dans STATUS_SEQUENCE
    finished: bool = False
    next_transition_tick: int = field(default=0)
    current_tick: int = field(default=0)


def create_order(cur, profile_type: str, rng, merchant_ids, zone_ids) -> int:
    """New orders obey V2; PostgreSQL alone creates events."""
    cur.execute(
        """
        INSERT INTO orders (customer_id, merchant_id, zone_id, amount, currency,
            promised_at, pickup_lat, pickup_lon, delivery_lat, delivery_lon)
        VALUES (%s, %s, %s, %s, 'MAD', now() + %s * interval '1 minute', %s, %s, %s, %s)
        RETURNING order_id
        """,
        generate_order_data(rng, merchant_ids, zone_ids, profile_type),
    )
    order_id = cur.fetchone()[0]
    logger.info("Commande créée: order_id=%s (profil=%s)", order_id, profile_type)
    return order_id


def advance_order(cur, order: SimulatedOrder, rng, driver_ids) -> None:
    """
    Fait avancer une commande au statut suivant. Déclenche
    trg_orders_outbox, qui contrôle la transition et son horodatage.
    """
    next_status = STATUS_SEQUENCE[order.status_index + 1]

    # À l'étape ASSIGNED, on assigne un livreur (driver_id passe de NULL à une valeur).
    if next_status == "ASSIGNED":
        driver_id = rng.choice(driver_ids)
        cur.execute(
            "UPDATE orders SET status = %s, driver_id = %s WHERE order_id = %s",
            (next_status, driver_id, order.order_id),
        )
    else:
        cur.execute(
            "UPDATE orders SET status = %s WHERE order_id = %s",
            (next_status, order.order_id),
        )

    order.status_index += 1
    logger.info("Commande order_id=%s -> %s", order.order_id, next_status)

    if next_status == STATUS_SEQUENCE[-1]:
        order.finished = True


def cancel_order(cur, order: SimulatedOrder, rng) -> None:
    """Annule une commande (profil 'cancelled'). Déclenche trg_orders_outbox."""
    cur.execute(
        "UPDATE orders SET status = 'CANCELLED', cancellation_reason = %s WHERE order_id = %s",
        (rng.choice(["CUSTOMER_REQUEST", "MERCHANT_UNAVAILABLE", "DELIVERY_ISSUE"]), order.order_id),
    )
    order.finished = True
    logger.info("Commande order_id=%s -> CANCELLED", order.order_id)


def schedule_next_transition(order: SimulatedOrder, rng) -> None:
    """
    Détermine dans combien de ticks la prochaine transition doit avoir lieu,
    selon le profil de la commande.
    """
    if order.profile_type == "slow_delivery" and order.status_index + 1 == len(STATUS_SEQUENCE) - 1:
        # Juste avant IN_TRANSIT -> DELIVERED : délai volontairement long
        # pour rester "coincée" en IN_TRANSIT (exercera DELIVERY_DELAY plus tard).
        order.next_transition_tick = order.current_tick + 999  # ne se déclenchera jamais dans ce test
    else:
        order.next_transition_tick = order.current_tick + rng.randint(1, 4)


def main() -> None:
    rng = random.Random(os.getenv("ORDER_SIMULATOR_SEED", "42"))
    shutdown = ShutdownController()
    shutdown.install()
    logger.info("Démarrage du Order Simulator...")
    conn = psycopg2.connect(get_postgres_dsn())
    conn.autocommit = True  # chaque INSERT/UPDATE est indépendant, pas de transaction longue ici
    orders: list[SimulatedOrder] = []
    tick = 0

    try:
        with conn.cursor() as cur:
            logger.info("Connecté à PostgreSQL.")
            cur.execute("SELECT driver_id FROM drivers ORDER BY driver_id")
            driver_ids = [row[0] for row in cur.fetchall()]
            cur.execute("SELECT merchant_id FROM merchants ORDER BY merchant_id")
            merchant_ids = [row[0] for row in cur.fetchall()]
            cur.execute("SELECT zone_id FROM zones ORDER BY zone_id")
            zone_ids = [row[0] for row in cur.fetchall()]
            if not (driver_ids and merchant_ids and zone_ids):
                raise RuntimeError("Missing simulator reference data")
            # Resume active orders after restart, including legacy rows.
            cur.execute("SELECT order_id,status FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED') ORDER BY order_id")
            for order_id, status in cur.fetchall():
                order = SimulatedOrder(order_id, "normal", status_index=STATUS_SEQUENCE.index(status))
                schedule_next_transition(order, rng)
                orders.append(order)

            while not shutdown.is_requested():
                tick += 1

                # Crée occasionnellement une nouvelle commande (~1 fois sur 2 ticks).
                if rng.random() < 0.5:
                    profile_type = rng.choices(
                        ["normal", "slow_delivery", "cancelled"],
                        weights=[0.6, 0.2, 0.2],
                    )[0]
                    order_id = create_order(cur, profile_type, rng, merchant_ids, zone_ids)
                    new_order = SimulatedOrder(order_id=order_id, profile_type=profile_type, current_tick=tick)
                    schedule_next_transition(new_order, rng)
                    orders.append(new_order)

                # Fait avancer les commandes actives dont c'est le tour.
                for order in orders:
                    if shutdown.is_requested():
                        break

                    if order.finished:
                        continue
                    order.current_tick = tick
                    if tick < order.next_transition_tick:
                        continue

                    if order.profile_type == "cancelled" and order.status_index == 1:
                        # S'annule juste après ASSIGNED.
                        cancel_order(cur, order, rng)
                    elif order.status_index + 1 < len(STATUS_SEQUENCE):
                        advance_order(cur, order, rng, driver_ids)
                        schedule_next_transition(order, rng)

                orders = [order for order in orders if not order.finished]
                shutdown.wait(TICK_SECONDS)
    finally:
        logger.info("Arrêt du Order Simulator...")
        conn.close()
        logger.info("Order Simulator arrêté.")


if __name__ == "__main__":
    main()
