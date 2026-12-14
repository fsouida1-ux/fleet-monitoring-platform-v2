# Real-Time Delivery & Fleet Monitoring Platform

Pipeline de données temps réel simulant le suivi de livraisons et de flotte
de livreurs : événements de commandes et positions GPS ingérés via Kafka,
traités avec garantie d'idempotence, puis agrégés périodiquement pour un
dashboard de reporting Metabase.

Projet personnel construit pour apprendre et démontrer une architecture de
streaming de données production-representative (Transactional Outbox
Pattern, consumer group Kafka avec commit manuel, séparation traitement
temps réel / traitement par lot).

## État du projet

Le MVP V1 est conservé par le tag `v1.0-mvp`. La V2 est en cours de développement selon le cahier des charges V2.4. La tâche S1.02 stabilise le socle existant, sans introduire encore CDC, ClickHouse ou Superset. Voir le [bilan S1.02](docs/sprint-1/S1.02-docker-config.md).

## Ce que ce projet démontre

- Un événement traverse tout le système de bout en bout : source → Kafka → traitement → PostgreSQL → dashboard.
- **Le rejeu GPS testé après un crash du Consumer ne crée pas de doublons** (idempotence transactionnelle, validée par un test de crash dédié et un test d'intégration automatisé — voir plus bas).
- **Le traitement temps réel (par événement) est séparé du traitement analytique (par lot)** : les règles qui détectent une absence ou un dépassement de délai (livreur inactif, retard de livraison) ne peuvent pas se déclencher au passage d'un événement — elles sont donc évaluées par un scan périodique, pas dans le flux Kafka.

## Architecture

Schéma complet dans [`docs/architecture.md`](docs/architecture.md).

En résumé :

```
Order Simulator → PostgreSQL (orders + trigger Outbox)
    → outbox_events → db-producer → Kafka (orders-events)
GPS Simulator → Kafka (gps-events)
    → processing-consumer (validation → dédup → cleaning → traitement)
    → PostgreSQL (driver_positions, alerts, processed_events)
    → commit manuel des offsets après traitement
PostgreSQL → metrics-aggregator (intervalle configurable, 30 s par défaut)
    → SQL Views → Metabase
```

## Stack technique

| Composant | Technologie |
|---|---|
| Message broker | Apache Kafka 3.8.0 (mode KRaft, sans Zookeeper) |
| Base de données | PostgreSQL 16.15-alpine |
| Langage des services | Python 3.11.18 (Docker), kafka-python 3.0.13, psycopg2-binary 2.9.13, python-dotenv 1.2.4 |
| Orchestration | Docker Compose (volumes nommés pour la persistance) |
| UI Kafka | Kafbat v1.1.0 |
| Dashboard BI | Metabase v0.51.4 |
| Tests | pytest 9.2.0 (unitaires + intégration) |

## Lancer le projet

Prérequis : Docker + Docker Compose installés (Docker Desktop en mode Linux sous Windows). Pour les tests locaux : Python 3.11. La matrice de compatibilité et les dépendances verrouillées sont documentées dans le [bilan S1.02](docs/sprint-1/S1.02-docker-config.md).

### S1.03 — Database migrations and DB Producer

- Migration des timestamps PostgreSQL vers TIMESTAMPTZ.
- Migration de l'Outbox vers UUID et event_seq.
- Préservation des données et des identifiants historiques.
- Adaptation du DB Producer et conservation de l'identité au rejeu.
- Sauvegarde et restauration vérifiées.
- Validation Kafka : 14 messages, 13 événements uniques, lag nul.

Documentation : [S1.03 — Database migrations](docs/sprint-1/S1.03-db-migrations.md)

```powershell
git clone https://github.com/fsouida1-ux/Real-Time-Delivery-and-Fleet-Monitoring-Plateform.git
cd Real-Time-Delivery-and-Fleet-Monitoring-Plateform
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
# Ajuster les valeurs et le mot de passe avant le démarrage.
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

Sur des volumes neufs, PostgreSQL initialise les tables et `kafka-init` crée ou vérifie les topics. Les services Python concernés attendent les healthchecks et la réussite de `kafka-init`. Les ports publiés sont liés à `127.0.0.1`. Les ports et seuils sont configurables dans `.env` (non versionné).

**Attention aux installations V1 existantes :** les scripts SQL init ne migrent pas une base déjà initialisée. Les anciens journaux Kafka sous `/tmp/kafka-logs` ne sont pas transférés automatiquement vers `/var/lib/kafka/data`. Sauvegarder et préparer la migration avant toute recréation des anciens conteneurs. Ne pas utiliser `docker compose down -v` sur des données à conserver.

Pour arrêter sans supprimer les données : `docker compose stop`. Pour consulter les logs : `docker compose logs --tail 50`.

Accès une fois démarré :
- **Kafbat** (observation Kafka) : http://localhost:8080
- **Metabase** (dashboard) : http://localhost:3000

## Structure du repo

```
racine-du-projet/
├── infrastructure/postgres/          # SQL numéroté (001_ à 011_+), exécuté à l'init du conteneur
├── infrastructure/kafka/             # Initialisation et vérification des topics
├── reporting/views/                  # Vues SQL pour Metabase, appliquées manuellement (isolées du schéma transactionnel)
├── shared/python/                    # Package partagé et dépendances verrouillées
│   ├── delivery_shared/              # config.py et shutdown.py
│   ├── pyproject.toml
│   ├── requirements.lock
│   └── requirements-dev.lock
├── services/
│   ├── db-producer/                  # Poll outbox_events → publie sur orders-events
│   ├── gps-simulator/                # Génère les positions GPS + publie sur gps-events (Producer intégré)
│   ├── order-simulator/              # Fait avancer des commandes à travers leurs statuts
│   ├── processing-consumer/          # Validation, déduplication, cleaning, écriture PostgreSQL, commit manuel
│   └── metrics-aggregator/           # Boucle 30s : agrégations + scans périodiques (DRIVER_INACTIVE, DELIVERY_DELAY)
├── tests/
│   ├── conftest.py                   # Rend les modules des services importables depuis les tests
│   ├── unit/                         # pytest — validation.py, cleaning.py (fonctions pures, sans dépendance externe)
│   ├── integration/                  # pytest — idempotence GPS avec une vraie base PostgreSQL
│   ├── manual/                       # Scripts à exécuter à la main (test_duplicate.py, crash test batch, etc.)
├── docs/
│   ├── architecture.md               # Diagramme d'architecture (Mermaid)
│   ├── sprint-1/S1.02-docker-config.md
│   └── dashboard-screenshot.png
├── docker-compose.yml
└── .env.example                      # Variables d'environnement attendues (copier en .env)
```

## Tests

Depuis la racine, dans PowerShell :

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -c shared/python/requirements.lock setuptools wheel packaging
python -m pip install --no-build-isolation -c shared/python/requirements.lock -e "./shared/python[dev]" -r shared/python/requirements-dev.lock -r services/db-producer/requirements.txt
python -m pip check
python -m pytest tests/unit -q
```

- **Tests unitaires :** 77 réussis à la clôture technique de S1.02 (validation, nettoyage, configuration et arrêt coopératif).
- **Intégration GPS :** sur une base de test initialisée, renseigner les variables PostgreSQL correspondant à cette base, puis lancer `python -m pytest tests/integration/test_gps_idempotency.py -v`. Ne pas utiliser une base contenant des données à conserver.
- **Tests SQL :** sur le PostgreSQL de test initialisé, depuis PowerShell, adapter le projet Compose et les identifiants à l'environnement de test :

```powershell
Get-Content tests/integration/test_outbox_initialization.sql -Raw -Encoding UTF8 | docker compose exec -T postgres psql -U admin -d delivery -v ON_ERROR_STOP=1
```

- **Tests manuels :** scripts dans `tests/manual/` pour les scénarios de démonstration.

Les résultats détaillés et les limites sont dans le [bilan S1.02](docs/sprint-1/S1.02-docker-config.md).

## Preuve de robustesse — test de crash

Protocole exécuté (section 13 du cahier des charges technique) :

1. Publication d'un lot de 60 événements GPS.
2. Démarrage du `processing-consumer`, traitement d'une partie du lot.
3. Arrêt brutal du process (`Stop-Process -Force`, équivalent Windows d'un `kill -9`) après écriture DB mais avant certains commits Kafka.
4. Redémarrage du consumer.

**Résultat :** les événements non committés ont été rejoués par Kafka depuis le dernier offset committé, et **zéro doublon** créé — ni dans `processed_events` (contrainte `UNIQUE(event_id)`), ni dans `driver_positions`. 60/60 événements traités au total.

La contrainte `ON CONFLICT (event_id) DO NOTHING` sur `processed_events` et l’écriture métier dans **la même transaction PostgreSQL** protègent contre les doublons pour les événements GPS valides rejoués avec le même identifiant. Le test automatisé couvre l’idempotence en base ; le crash réel reste un test manuel V1. Cela ne constitue pas une garantie exactly-once de bout en bout.

## Dashboard

![Dashboard Metabase](docs/dashboard-screenshot.png)

5 KPI (Total Orders, Delivered Orders, Active Drivers, Delayed Deliveries, Total Alerts), répartition des commandes par statut, répartition des alertes par type (temps réel vs. scans périodiques), activité par livreur, et temps moyen de livraison — tous calculés depuis des vues SQL dédiées (`reporting/views/`), jamais depuis les tables internes directement.

## Limitations connues

- **Configuration Metabase non versionnée** : la connexion à la base, les questions et le dashboard vivent uniquement dans le store interne de Metabase (persistant via le volume Docker `metabase-data`). Si ce volume est perdu, la configuration doit être recréée manuellement via l'UI — ce n'est pas reproductible par `docker compose up` seul.
- **Pas d'optimisation de performance** : l'objectif du MVP est la compréhension de l'architecture, pas le débit (cf. section 1.2 du cahier des charges).
- **Un seul producer/consumer par service** : pas de scaling horizontal démontré (voir Extensions ci-dessous).
- **Tests d'intégration limités** : seule l'idempotence GPS est couverte automatiquement ; le crash test lui-même (kill -9 réel) reste manuel.

## Extensions possibles

Pistes du MVP ; le périmètre et l’ordre des travaux V2 sont définis par le cahier des charges V2.4 :

- **Outbox Pattern complet** : gestion des échecs de publication, retry avec backoff, purge périodique des lignes `published = true`.
- **Routing API / OSRM** : enrichissement des événements GPS avec distance restante et ETA, en appel asynchrone/best-effort pour ne jamais bloquer le pipeline.
- **Dead Letter Queue** : rediriger les événements invalides vers un topic dédié plutôt que de les stocker en base, pour analyse a posteriori.
- **Consumers séparés** : scinder `processing-consumer` en consumers Tracking / Analytics / Alerting distincts, chacun dans son propre Consumer Group, pour démontrer le découplage.