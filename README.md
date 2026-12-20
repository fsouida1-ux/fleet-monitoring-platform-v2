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

Le MVP V1 est conservé par le tag `v1.0-mvp`. La V2 est en cours de développement selon le cahier des charges V2.4. Les cinq tâches de stabilisation du Sprint 1 sont validées techniquement sur les scénarios documentés ; le Sprint 1 est clôturé. Les Sprints 2 à 5 sont clôturés. ClickHouse, le consumer analytique, les marts de base, la qualification Superset et le CDC sont validés sur les scénarios documentés. Le CDC n'a pas été basculé sur les volumes historiques ; le repli reste disponible. Le Sprint 6a (modèle analytique, qualité GPS, réconciliation et ordonnanceur) est clôturé. Le Sprint 6b est clôturé : datasets, deux dashboards et export/import Superset. La campagne de performance S7.01 et la simulation finale S7.02 sont qualifiées. Voir le [bilan Sprint 1](docs/sprint-1/SPRINT-1-SUMMARY.md).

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
GPS Simulator (generator → publisher) → Kafka (gps-events, clé driver_id)
    → processing-consumer (validation → dédup → cleaning → traitement)
    → PostgreSQL (driver_positions, driver_positions_current, alerts, processed_events, invalid_events)
    → commit manuel des offsets après traitement
PostgreSQL → metrics-aggregator (intervalle configurable, 30 s par défaut)
    → SQL Views → Metabase
PostgreSQL + Kafka AdminClient → scheduled-jobs-core (scans, lag, seuils)
    → PostgreSQL (alerts, technical.pipeline_metrics)
processing-consumer → compteurs asynchrones → technical.pipeline_metrics
```

## Stack technique

| Composant | Technologie |
|---|---|
| Message broker | Apache Kafka 3.8.0 (mode KRaft, sans Zookeeper) |
| Base de données opérationnelle | PostgreSQL 16.15-alpine |
| Base analytique | ClickHouse 26.8.68.13 (profil analytics, stockage S4.01) |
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
git clone https://github.com/fsouida1-ux/fleet-monitoring-platform-v2.git
cd fleet-monitoring-platform-v2
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
# Ajuster les valeurs et le mot de passe avant le démarrage.
docker compose --profile core --profile tools config --quiet
docker compose --profile core --profile tools up -d --build
docker compose --profile core --profile tools ps -a
```

Le profil `core` lance le pipeline opérationnel actuel (y compris DB Producer, Metrics Aggregator et Scheduled Jobs Core). Le profil `tools` ajoute Kafbat et Metabase, conservé comme interface MVP temporaire. Pour le pipeline seul : `docker compose --profile core up -d --build`. Utiliser les deux profils pour les outils et leurs dépendances.

Sur des volumes neufs, PostgreSQL initialise les tables et `kafka-init` crée ou vérifie les topics. Les services Python concernés attendent les healthchecks et la réussite de `kafka-init`. Les ports publiés sont liés à `127.0.0.1`. Les ports et intervalles sont configurables dans `.env` (non versionné). Le seuil GPS V2 est fixé à 130 km/h par le cahier V2.4.

**Attention aux installations V1 existantes :** les scripts SQL init ne migrent pas une base déjà initialisée. Les anciens journaux Kafka sous `/tmp/kafka-logs` ne sont pas transférés automatiquement vers `/var/lib/kafka/data`. Sauvegarder et préparer la migration avant toute recréation des anciens conteneurs. Ne pas utiliser `docker compose down -v` sur des données à conserver.

**Contrat commandes V2 :** les nouvelles commandes sont complètes, les anciennes lignes restent identifiées par `legacy_order`. Sur une base existante, appliquer 014 après 013, services arrêtés et sauvegarde vérifiée ; voir [S2.02](docs/sprint-2/S2.02-orders-pipeline.md). Ne pas relancer les scripts init sur une base existante.

**Contrat GPS V2 :** le générateur pur produit des positions reproductibles pour une même graine, période et configuration. Le publisher horodate la publication et attend Kafka. Sur une base existante, appliquer 015 après 014, services arrêtés et sauvegarde vérifiée ; voir [S2.03](docs/sprint-2/S2.03-gps-pipeline.md). Les variables `GPS_SIMULATOR_SEED`, `GPS_START_TIME`, `GPS_INTERVAL_SECONDS`, `GPS_DURATION_SECONDS` et `GPS_FAULT_PROBABILITY` configurent la simulation.

Pour arrêter sans supprimer les données : `docker compose --profile core --profile tools stop`. Pour consulter les logs : `docker compose --profile core --profile tools logs --tail 50`.

Accès une fois démarré :
- **Kafbat** (observation Kafka) : http://localhost:8080
- **Metabase** (dashboard) : http://localhost:3000

## Structure du repo

```
racine-du-projet/
├── .github/workflows/ci.yml           # GitHub Actions : non-régression
├── scripts/test-postgres-ci.ps1       # Tests PostgreSQL isolés
├── infrastructure/postgres/          # SQL 001 à 019 ; init et migration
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
│   ├── metrics-aggregator/           # Agrégations historiques MVP (30 s)
│   └── scheduled-jobs-core/         # Scans alertes, lag Kafka, seuils techniques
├── tests/
│   ├── conftest.py                   # Rend les modules des services importables depuis les tests
│   ├── unit/                         # pytest — logique Python et mocks, sans services externes
│   ├── integration/                  # pytest et SQL — PostgreSQL, Outbox, migration
│   ├── manual/                       # Scripts à exécuter à la main (test_duplicate.py, crash test batch, etc.)
├── docs/
│   ├── architecture.md               # Diagramme d'architecture (Mermaid)
│   ├── sprint-1/                    # Rapports S1.01 à S1.05 et bilan
│   └── dashboard-screenshot.png.png
├── docker-compose.yml
└── .env.example                      # Variables d'environnement attendues (copier en .env)
```

## Tests et intégration continue

Depuis la racine, dans PowerShell, avec Python 3.11 (3.11.9 validé) et Docker Desktop démarré :

```powershell
# Créer le venv seulement s'il n'existe pas.
if (-not (Test-Path .venv)) { python -m venv .venv }
.\.venv\Scripts\Activate.ps1
python -m pip install -r shared/python/requirements.lock -r shared/python/requirements-dev.lock
python -m pip install --no-build-isolation --no-deps -e shared/python
python -m pip check
python -m pytest tests/unit -q
& ./scripts/test-postgres-ci.ps1
```

Vérifier les codes de sortie et arrêter en cas d'échec. Le script crée un projet Compose jetable, attend PostgreSQL, exécute les tests SQL et pytest d'intégration puis vérifie la migration d'une fixture V1. Il nettoie uniquement le projet de test. Port 15435 par défaut ; option `-PostgresPort 15436` en cas de conflit. Il vérifie également les profils Compose, la migration 013 après 012 et la restauration de la sauvegarde pré-013 sur une base distincte. Il valide aussi 014, les transitions V2, la conservation des payloads historiques et la restauration pré-014. Il valide également 015, la migration des positions historiques, la restauration pré-015 et les tests Python du traitement GPS V2. Il ne requiert pas la base historique, ni Kafka, ni un `.env` réel. Voir [S2.01](docs/sprint-2/S2.01-database-infrastructure.md) pour la migration et ses limites.

Le workflow `.github/workflows/ci.yml` lance les mêmes contrôles sur Ubuntu 24.04 à chaque push et lors des pull requests vers `main`. Résultat du 14/12/2026 : **199 tests unitaires + 6 tests d'intégration réussis**, 10 assertions Outbox et contrôles de migration verts sur Windows et Linux. [Premier run GitHub Actions](https://github.com/fsouida1-ux/fleet-monitoring-platform-v2/actions/runs/49382367018), 54 s.

Les résultats se consultent dans Actions > CI > MVP regression tests ; ouvrir l'étape concernée pour lire ses logs. Voir [S1.05 — CI et tests](docs/sprint-1/S1.05-ci-tests.md) pour les commandes CLI, la reproduction et les limites. Un smoke test manuel isolé du 14/12/2026 a également validé le démarrage nominal de la stack finale, les flux commandes et GPS (58 événements commandes traités, 155 positions GPS), les agrégations et un lag nul au relevé. Le smoke test, les scénarios de rejeu Kafka et le crash V1 restent distincts de la CI ; voir les rapports du sprint pour les limites et les projets de test isolés.

## Preuve de robustesse — test de crash

Protocole exécuté (section 13 du cahier des charges technique) :

1. Publication d'un lot de 60 événements GPS.
2. Démarrage du `processing-consumer`, traitement d'une partie du lot.
3. Arrêt brutal du process (`Stop-Process -Force`, équivalent Windows d'un `kill -9`) après écriture DB mais avant certains commits Kafka.
4. Redémarrage du consumer.

**Résultat :** les événements non committés ont été rejoués par Kafka depuis le dernier offset committé, et **zéro doublon** créé — ni dans `processed_events` (contrainte `UNIQUE(event_id)`), ni dans `driver_positions`. 60/60 événements traités au total.

Depuis S3.03, la clé de déduplication est `(consumer_group, event_id)` (migration 017) ; le test de crash V1 ci-dessus reste historique. La contrainte `ON CONFLICT (consumer_group, event_id) DO NOTHING` sur `processed_events` et l’écriture métier dans **la même transaction PostgreSQL** protègent contre les doublons pour les événements GPS valides rejoués avec le même identifiant. Le test automatisé couvre l’idempotence en base ; S3.06 ajoute des crash tests réels automatisés par scripts, lancés manuellement hors CI, pour les deux flux. Cela ne constitue pas une garantie exactly-once de bout en bout.

## Dashboard

![Dashboard Metabase](docs/dashboard-screenshot.png.png)

5 KPI (Total Orders, Delivered Orders, Active Drivers, Delayed Deliveries, Total Alerts), répartition des commandes par statut, répartition des alertes par type (temps réel vs. scans périodiques), activité par livreur, et temps moyen de livraison — tous calculés depuis des vues SQL dédiées (`reporting/views/`), jamais depuis les tables internes directement.

## Limitations connues

- **Configuration Metabase non versionnée** : la connexion à la base, les questions et le dashboard vivent uniquement dans le store interne de Metabase (persistant via le volume Docker `metabase-data`). Si ce volume est perdu, la configuration doit être recréée manuellement via l'UI — ce n'est pas reproductible par un démarrage Compose seul.
- **Pas d'optimisation de performance** : l'objectif du MVP est la compréhension de l'architecture, pas le débit (cf. section 1.2 du cahier des charges).
- **Un seul producer/consumer par service** : pas de scaling horizontal démontré (voir Extensions ci-dessous).
- **Tests d'intégration limités** : idempotence GPS, quarantaine JSONB, Outbox et migrations sont automatisés ; la CI ne démarre pas Kafka ; les smokes et crash tests S3.06 sont versionnés et lancés manuellement.

## Extensions possibles

Pistes du MVP ; le périmètre et l’ordre des travaux V2 sont définis par le cahier des charges V2.4 :

- **Outbox Pattern complet** : gestion des échecs de publication, retry avec backoff, purge périodique des lignes `published = true`.
- **Routing API / OSRM** : enrichissement des événements GPS avec distance restante et ETA, en appel asynchrone/best-effort pour ne jamais bloquer le pipeline.
- **Dead Letter Queue** : rediriger les événements invalides vers un topic dédié plutôt que de les stocker en base, pour analyse a posteriori.
- **Consumers séparés** : scinder `processing-consumer` en consumers Tracking / Analytics / Alerting distincts, chacun dans son propre Consumer Group, pour démontrer le découplage.

### Simulation historique et rejeu (S2.04)

Les outils `historical-generator` et `fault-injector` du profil `tools` se lancent à la demande
avec `docker compose --profile core --profile tools run --rm --build <service> --help`.
Ils exigent `--apply` pour écrire. Utiliser un environnement isolé et conserver DB Producer
et Processing Consumer actifs. Voir [S2.04](docs/sprint-2/S2.04-simulation-acceptance.md)
pour les paramètres, exemples, limites et preuves d'acceptation. Smoke test manuel :
`./scripts/test-s204-smoke.ps1` depuis PowerShell.

### Qualification du client Kafka (S3.01)

Le client verrouillé kafka-python 3.0.13 a passé le test de capacité avec
Kafka 3.8.0 ; les producteurs actifs utilisent une configuration idempotente
partagée. Voir [S3.01](docs/sprint-3/S3.01-kafka-client-qualification.md) pour
les preuves, les paramètres et les limites. Rejouer le test isolé manuellement :
`./scripts/test-s301-qualification.ps1` depuis PowerShell.


### Gestion des erreurs et DLQ (S3.02)

Les rejets permanents Kafka sont routés vers une DLQ par topic et groupe ;
les pannes d'infrastructure ne valident pas l'offset source. GPS_JUMP reste
en quarantaine métier. Sur un volume PostgreSQL existant, appliquer la
migration 016 après 015 avec les services arrêtés et une sauvegarde vérifiée.
Voir [S3.02](docs/sprint-3/S3.02-error-handling-dlq.md) pour les paramètres,
la trace durable, les limites et le runbook. Test réel isolé :
`./scripts/test-s302-smoke.ps1`.

### Fiabilité de la consommation Kafka (S3.03)

Le consumer opérationnel sépare polling et traitement ; il suspend une
partition tant que son événement n'est pas durablement traité ou confirmé
en DLQ. Les rebalances invalident les travaux d'une ancienne affectation ;
le rejeu conserve l'idempotence métier. Sur une installation existante,
appliquer la migration 017 après 016, services arrêtés et sauvegarde vérifiée,
puis déployer le consumer compatible. Voir [S3.03](docs/sprint-3/S3.03-reliable-consumers-offsets.md)
pour les garanties, limites et procédures. Acceptation réelle isolée :
`./scripts/test-s303-smoke.ps1` depuis PowerShell.

### Alertes opérationnelles (S3.04)

Les alertes V2 sont des épisodes déterministes avec un seul état actif par
type et entité et un historique dans `alert_state_changes`. Le consumer
gère la vitesse et la reprise GPS dans la transaction métier ; les scans
détectent l'inactivité, les échéances `promised_at` et l'expiration des
épisodes. La migration 018 conserve les alertes historiques sans inventer
leur cycle de vie. Sur une base existante, appliquer 018 après 017 avec
les services arrêtés et une sauvegarde vérifiée, puis déployer consumer et
metrics-aggregator compatibles. Les scans ont été transférés à scheduled-jobs-core en S3.05. Voir
[S3.04](docs/sprint-3/S3.04-operational-alerts.md) pour les règles, tests et
limites. Acceptation réelle isolée : `./scripts/test-s304-smoke.ps1`.

### Ordonnanceur et monitoring (S3.05)

Le service `scheduled-jobs-core` du profil core exécute les scans d'alertes,
la collecte du lag Kafka et l'évaluation des seuils techniques. Les
compteurs du consumer sont écrits par lots sur une connexion indépendante
dans `technical.pipeline_metrics`, sans conditionner le commit Kafka.
Les mesures CDC restent explicitement indisponibles jusqu'au Sprint 5.
Sur un volume existant, appliquer 019 après 018, services arrêtés et
sauvegarde vérifiée, puis déployer ensemble les images compatibles.
Voir [S3.05](docs/sprint-3/S3.05-scheduled-jobs-monitoring.md) pour les
paramètres, requêtes de diagnostic, tests, garanties et limites.
Acceptation réelle isolée : `./scripts/test-s305-smoke.ps1`.

### Crash tests et acceptation (S3.06)

Deux campagnes isolées vérifient trois arrêts avant écriture et trois
arrêts après écriture PostgreSQL mais avant commit Kafka, pour chacun des
flux GPS et commandes. Les 12 arrêts SIGKILL ont été suivis d'un rejeu
sans perte ni double effet dans les scénarios testés ; 1 000 positions GPS
et 18 événements commandes réconciliés, aucun rejet inattendu, lag nul.
L'override de test ne modifie pas le service normal ni les volumes
historiques. Rejouer depuis PowerShell :

```powershell
.\scripts\test-s306-crashes.ps1
.\scripts\test-s306-order-crashes.ps1
```

Voir [S3.06](docs/sprint-3/S3.06-crash-tests-acceptance.md) pour le protocole,
les preuves et limites, et le [bilan du Sprint 3](docs/sprint-3/SPRINT-3-SUMMARY.md).
La CI existante inclut les nouveaux tests unitaires ; les crash tests réels
restent manuels. ClickHouse est introduit au Sprint 4 ; le CDC reste prévu au Sprint 5.

### Infrastructure analytique (S4.01)

Le profil `analytics` ajoute ClickHouse sans modifier le pipeline core.
Les bases `raw` et `marts` sont créées ; `raw` contient quatre tables
ReplacingMergeTree (commandes, GPS, alertes et métriques techniques).
La table GPS est partitionnée par mois et conserve une rétention de 90 jours.
Le compte BI peut uniquement lire les marts. Le serveur n'expose pas de
port ClickHouse sur l'hôte. Compléter les quatre mots de passe distincts
dans le .env local avant le démarrage de ce profil.

```powershell
docker compose --profile analytics up -d --wait clickhouse
.\scripts\test-s401-qualification.ps1
.\scripts\test-s401-storage.ps1
```

Les scripts ClickHouse sont isolés et manuels. Ne pas utiliser `down -v`
sur les volumes à conserver. La synchronisation PostgreSQL vers ClickHouse
et les marts de base sont disponibles depuis S4.03 ; les dashboards existants
restent sur PostgreSQL/Metabase. Voir
[S4.01](docs/sprint-4/S4.01-clickhouse-infrastructure-storage.md)
pour le schéma, les rôles, les résultats et les limites.

### Ingestion analytique (S4.02)

Le service analytics-consumer utilise le groupe Kafka
`delivery-analytics-group`, distinct du groupe opérationnel. Il consomme
orders-events et gps-events, partage la validation des contrats avec le
consumer opérationnel et écrit dans les tables raw de ClickHouse.
Les erreurs permanentes sont dirigées vers les DLQ analytics ; les
pannes de destination laissent les offsets en attente.
Les lots sont bornés par partition (100 événements ou 1 seconde par
défaut) et les insertions sont synchrones. Le rejeu conserve l'identité :
`FINAL` permet de lire les lignes logiques sans attendre les fusions.

Après configuration du .env (quatre mots de passe ClickHouse distincts) :

```powershell
docker compose --profile core --profile analytics up -d --build
.\scripts\test-s402-smoke.ps1
```

Le smoke test utilise un projet Docker isolé. Le profil analytics seul
ne démarre pas Kafka ni PostgreSQL : utiliser les deux profils pour
l'ingestion complète. Les crash tests analytiques sont validés en S4.05.
Voir [S4.02](docs/sprint-4/S4.02-analytics-consumer.md) pour les garanties,
les tests, les limites et les paramètres.


### Synchronisation et marts (S4.03)

Le profil analytics inclut désormais `clickhouse-schema` (migrations
additives, exécution ponctuelle) et `scheduled-jobs-analytics` (service
permanent). Les alertes et métriques PostgreSQL sont synchronisées toutes
les minutes avec chevauchement de cinq minutes ; les dimensions et les
marts livraisons/alertes sont recalculés toutes les cinq minutes.
Les marts sont construits en staging privé, contrôlés puis publiés
par échange atomique de tables. Le mart GPS est une structure cible :
ses calculs et les KPI complets restent prévus au Sprint 6a.

Après sauvegarde vérifiée d'une installation existante et configuration
des quatre mots de passe ClickHouse dans le .env :

```powershell
docker compose --profile core --profile analytics up -d --build
docker compose --profile core --profile analytics ps -a
docker compose logs --tail 100 scheduled-jobs-analytics
```

Le service clickhouse-schema doit sortir avec le code 0 avant le
démarrage de l'ordonnanceur analytique. Les volumes ne sont pas réinitialisés.
Les tests manuels isolés sont :
`./scripts/test-s403-sync.ps1`, `./scripts/test-s403-dimensions.ps1`,
`./scripts/test-s403-marts.ps1`, `./scripts/test-s403-jobs.ps1`.
Voir [S4.03](docs/sprint-4/S4.03-synchronization-marts.md)
pour les garanties, paramètres, résultats et limites.

### Qualification Superset (S4.04)

Le profil optionnel `bi` ajoute Superset 6.1.0 avec ClickHouse et un
driver dédié, et une base PostgreSQL distincte `superset_meta`. Le service
`superset-init` provisionne les métadonnées et le compte local ; le service
`superset` n'utilise pas les identifiants PostgreSQL opérationnels.
Redis/Celery ne sont pas déployés ; seuls les usages synchrones locaux
sont qualifiés. Metabase/MVP est conservé.

Les tests isolés depuis PowerShell :

```powershell
.\scripts\test-s404-qualification.ps1
.\scripts\test-s404-bi.ps1
.\scripts\test-s404-chart.ps1
```

Le dernier test demande une connexion UI, une requête SQL Lab et un graphique.
Les jeux de données sont fictifs et les volumes de test jetables. Le graphique
de qualification affiche 1 commande CANCELLED et 2 DELIVERED.
Le profil BI est optionnel ; les datasets sont qualifiés au Sprint 6b.
Voir [S4.04](docs/sprint-4/S4.04-superset-qualification.md) pour les versions,
procédures, preuves et limites.


### Acceptation analytique (S4.05)

```powershell
.\scripts\test-s405-acceptance.ps1
```

Campagne manuelle isolée : six SIGKILL, panne réelle de ClickHouse,
rejeu et rapprochement de 1 000 nouveaux événements (500 GPS et 500
commandes, plus 12 historiques). Aucun événement perdu, aucun doublon
logique, aucune DLQ et lag final nul lors de l'acceptation locale.
Les doublons physiques temporaires sont mesurés avant les fusions.
Voir [S4.05](docs/sprint-4/S4.05-analytics-crash-acceptance.md) et le
[bilan du Sprint 4](docs/sprint-4/SPRINT-4-SUMMARY.md).


### Qualification de l'infrastructure CDC (S5.01)

Le profil optionnel `cdc` ajoute `cdc-init` (rôle et publication
PostgreSQL limités à l'Outbox) et `kafka-connect` (Debezium 3.0.1.Final,
runtime Connect 3.9.0, image figée). Le broker Kafka 3.8.0 et
`db-producer` restent inchangés. Le WAL logique est configuré sur
PostgreSQL ; aucun slot permanent ni connecteur métier n'est créé.

Qualification locale sur un projet isolé, sans modification du .env :

```powershell
.\scripts\test-s501-qualification.ps1
```

La qualification infrastructure et les régressions locales ont réussi.
Avant toute activation sur un volume historique, prévoir sauvegarde,
redémarrage PostgreSQL contrôlé et mise à jour du .env privé
(`CDC_POSTGRES_PASSWORD`). La publication métier, le heartbeat et la
bascule restent des travaux ultérieurs du Sprint 5.
Voir [S5.01](docs/sprint-5/S5.01-cdc-infrastructure-qualification.md)
pour les versions, procédures, preuves et limites.


### Qualification Outbox Event Router (S5.02)

Le connecteur `fleet-orders-cdc-test` est configuré dans
`infrastructure/cdc/orders-test-connector.json`. Il utilise le slot
`fleet_outbox_test`, la publication INSERT-only et `snapshot.mode=no_data`.
Le SMT produit le payload JSON canonique, la clé order_id et les headers
id/type sur `orders-events-cdc-test`. Le secret est résolu par un fournisseur
de configuration limité aux paramètres CDC ; aucune valeur secrète
n'est stockée dans le JSON du connecteur.

Depuis l'environnement Python existant et Docker Desktop :

```powershell
.\scripts\test-s502-outbox-router.ps1
```

Le scénario isolé a comparé neuf événements nouveaux via CDC avec ceux
publiés par db-producer : 21 événements sur orders-events (12 historiques
+ 9 nouveaux) et 9 sur orders-events-cdc-test, sans extra. La publication
UPDATE/DELETE et la republication historique sont exclues dans ce scénario.
Le profil core et le chemin de production demeurent inchangés.
Voir [S5.02](docs/sprint-5/S5.02-outbox-event-router.md) pour le contrat,
la preuve et les limites avant la bascule.

### Monitoring CDC et heartbeat (S5.03)

Le scheduler core échantillonne Kafka Connect REST et
`pg_replication_slots` lorsque `CDC_MONITORING_ENABLED=true`.
Par défaut (`false`), les métriques ont une valeur NULL et le statut
UNAVAILABLE ; le profil CDC reste optionnel. Activer seulement après
enregistrement du connecteur attendu. Pour S5.03, les noms ciblent le
connecteur et le slot de qualification de S5.02.

| Métrique | Signification |
|---|---|
| cdc_connector_running | 1 si connecteur et unique tâche RUNNING, 0 si indisponibilité observée, NULL si état inconnu |
| cdc_slot_active | 1 si slot actif, 0 si inactif, NULL si absent/inapplicable |
| cdc_lag_bytes | Distance WAL courant - confirmed_flush_lsn, en octets |
| cdc_wal_retained_bytes | Distance WAL courant - restart_lsn, estimation de la rétention du slot |

Les tags des métriques du slot contiennent les trois LSN. Le retard
en octets ne représente ni une durée ni la taille exacte des fichiers
du répertoire pg_wal. Les alertes existantes utilisent les seuils
configurables (120 s non RUNNING et 1 000 000 000 octets par défaut).
Un endpoint inaccessible pour un déploiement attendu signale une
indisponibilité ; une réponse invalide n'est pas une mesure de santé.

Le heartbeat Debezium est configuré à 5 s ; le worker vide ses offsets
toutes les 10 s par défaut. Le topic technique
`__debezium-heartbeat.fleet-orders-cdc-test` est créé explicitement par
les scripts de qualification, avec une partition et compaction. Le SMT
Outbox ne s'applique qu'au topic source de l'Outbox. Après l'échec
du heartbeat natif seul, l'exception technique approuvée S5.03 ajoute
`technical.cdc_heartbeat` à la publication INSERT-only (aucune autre
table métier capturée). `heartbeat.action.query` remplace la ligne
technique par DELETE + INSERT dans une seule instruction SQL ; seul
l'INSERT est publié sur `fleet-orders-cdc-test.technical.cdc_heartbeat`
(topic technique à une partition, rétention 24 h, créé par les scripts).
Le rôle CDC dispose de SELECT/INSERT/DELETE sur cette seule table technique ;
l'Outbox reste en lecture seule et les tables métier restent interdites.
La qualification vérifie la progression du LSN avec des écritures hors
Outbox dans la même base. Le slot existant n'est pas supprimé.

```powershell
.\scripts\test-s503-cdc-monitoring.ps1
```

Ce scénario crée son propre projet et ses volumes temporaires. Il
ne bascule pas le chemin de production ; le db-producer reste actif.
Ne jamais supprimer un slot permanent pour résoudre une alerte WAL.

Voir [S5.03](docs/sprint-5/S5.03-cdc-monitoring-heartbeat.md) pour les
preuves, les paramètres, les corrections de qualification et les limites.

### Bascule CDC et rollback (S5.04)

La configuration `infrastructure/cdc/orders-prod-connector.json`
définit le connecteur distinct `fleet-orders-cdc-prod` (slot
`fleet_outbox`, destination `orders-events`). Le mode historique
reste le défaut. Après preuve du chevauchement, l'override
`docker-compose.cdc-active.yml` fixe le producteur historique à
zéro replica et cible les métriques du nouveau connecteur.
Conserver `published` et le code du producteur jusqu'à la bascule
effective sur les volumes historiques et une décision explicite de retrait
(écart au §6.4 accepté à la clôture de S5.05). Le mode historique
reste le défaut ; appliquer le runbook avant toute bascule réelle.

```powershell
.\scripts\test-s504-cutover-rollback.ps1
```

Le scénario isolé compare les deux producteurs, les deux vrais
consumers, les offsets, les positions WAL, les identités et les
effets dans PostgreSQL et ClickHouse. Il qualifie bascule, rollback
et nouvelle bascule sans supprimer de slot pendant le test.
Voir [le runbook S5.04](docs/sprint-5/S5.04-cdc-cutover-runbook.md).

### Crash tests CDC (S5.05)

```powershell
.\scripts\test-s505-cdc-crashes.ps1
```

Cette campagne isolée réutilise les sondes de crash S3.06 (opérationnel)
et S4.05 (analytique), sans les importer en production. Les sondes
n'acceptent S5.05 que pour la base jetable fleet_s505 et les garde-fous
d'isolation. Le scénario démarre le connecteur de production dans le
projet temporaire, conserve la baseline V1 et un événement sentinelle
de chevauchement, puis génère exactement 1 000 nouveaux événements
de commandes par le trigger et Debezium seul. Aucun événement de
campagne n'est écrit directement dans Kafka. Les deux groupes réels
sont arrêtés par SIGKILL trois fois avant et trois fois après écriture
durable, avec contrôle de l'offset et de l'effet avant et après
redémarrage. Un arrêt brutal de Connect après une transaction de
commandes est suivi de nouvelles écritures pendant l'arrêt ; le même
slot et les offsets persistés doivent reprendre sans reset.

La réconciliation finale contrôle IDs, payloads, provenance, historique
et offsets des deux consumers, ClickHouse FINAL et DLQ. Les douze
événements historiques et la sentinelle de bascule sont comptés
séparément des 1 000 IDs CDC. La campagne a réussi : 1 013 identités
source, 1 014 messages Kafka, 1 013 effets logiques dans chaque
destination, zéro perte et zéro DLQ. Le scénario ne retire ni published ni db-producer
et ne modifie pas les volumes historiques. L'acceptation ne simule pas
un crash déterministe du connecteur entre ACK Kafka et flush d'offset ;
elle vérifie un SIGKILL réel avec récupération du backlog WAL.

Voir [S5.05](docs/sprint-5/S5.05-cdc-crash-tests-acceptance.md),
[les preuves](docs/sprint-5/evidence/s505-validation.log) et
[le bilan du Sprint 5](docs/sprint-5/SPRINT-5-SUMMARY.md).

### Modèle analytique et KPI métier (S6a.01)

La migration additive `005_business_kpi.sql` expose les faits livraisons
et alertes via `marts.v_delivery_analytics` et `marts.v_alert_analytics`.
Les dimensions sont dédupliquées et les références inconnues résolues à
la clé 0 sans modifier les IDs métier. Les vues `marts.v_delivery_kpi`
et `marts.v_alert_kpi` calculent les KPI versionnés ; les montants
simulés sont en MAD, les taux sont des fractions et les valeurs historiques
inconnues restent NULL. Les exemples de requêtes sont dans
`reporting/analytics/business_kpi.sql`.

```powershell
.\scripts\test-s6a01-business-kpi.ps1
```

Le test isolé du 20 décembre 2026 a validé les résultats SQL (6 commandes,
3 livraisons, 50 % à l'heure sur 2 éligibles, 280 MAD bruts et 230 MAD nets),
le grain, les dimensions, le rejeu, les dates UTC et les permissions BI.
Les 488 tests unitaires et les 14 tests PostgreSQL sont verts. Voir la
[documentation S6a.01](docs/sprint-6a/S6a.01-star-schema-business-kpi.md).
Le GPS et la réconciliation à maturité sont traités dans les sections suivantes.

### Qualité analytique GPS et événements tardifs (S6a.02)

La migration 006 complète `marts.fact_gps` et crée les vues
`marts.v_gps_analytics`, `marts.v_gps_kpi` et `marts.v_gps_quality_kpi`.
Les quatre flags sont calculés à partir des positions raw dédupliquées :
LATE_EVENT, GPS_JUMP, ANOMALOUS_SPEED et UNKNOWN_DRIVER.
Le module gps_marts fournit les reconstructions 24 h, quotidienne des
jours affectés et complète ; les écritures versionnées sont lues avec FINAL.
Le KPI compte les livreurs avec une position valide dans les cinq dernières
minutes. Le consumer opérationnel et le pipeline CDC sont inchangés.

```powershell
.\scripts\test-s6a02-gps-quality.ps1
```

Le test d'acceptation isolé du 20 décembre 2026 a réussi : 11 positions GPS
logiques, 2 livreurs émetteurs récents, correction de positions historiques
et classification après rejeu. Les 494 tests unitaires et 14 tests
PostgreSQL sont verts. Le calcul LATE_EVENT utilise la dernière version
canonique, pas une première réception immuable (décision validée). La planification automatique
est activée en S6a.04. Voir [S6a.02](docs/sprint-6a/S6a.02-gps-data-quality-late-events.md)
et les exemples SQL dans `reporting/analytics/gps_kpi.sql`.

### Qualité et réconciliation à maturité (S6a.03)

Les modules `analytics_quality.py` et `reconciliation.py` vérifient
l'unicité logique, la complétude, la validité, les références et la fraîcheur.
La réconciliation utilise une coupure UTC commune T = now - watermark,
avec un minimum de 900 s et adaptation à l'âge du raw, à l'intervalle
des marts et à la durée des jobs. Les commandes V2 sont reconstruites
depuis leur historique à T ; les montants MAD sont comparés exactement.
Les historiques V1 sont comptés séparément (non republiés intégralement).
Le GPS compare les identités des positions acceptées et GPS_JUMP en
quarantaine PG au raw ClickHouse FINAL sur 7 jours. Les événements
postérieurs à T sont immatures, pas des pertes présumées.
Les écarts matures sont enregistrés en ALERT dans technical.pipeline_metrics ;
les données source ne sont jamais modifiées par le contrôle.

```powershell
.\scripts\test-s6a03-data-quality.ps1
```

Le test isolé du 20 décembre 2026 a validé la coupure fixe, les rejeux,
les écarts matures injectés et la détection d'un doublon de fact.
498 tests unitaires, 104 subtests et 14 tests PostgreSQL réussis.
La fraîcheur des marts mesure la couverture d'ingestion, pas une
latence de publication par ligne. Pas de snapshot distribué.
L'automatisation est activée en S6a.04.
Voir [S6a.03](docs/sprint-6a/S6a.03-data-quality-reconciliation.md)
et [les preuves](docs/sprint-6a/evidence/s6a03-validation.log).

### Jobs analytiques et acceptation (S6a.04)

Le scheduler analytics existant exécute les trois nouveaux jobs :
GPS sur 24 h (300 s), recalcul des jours GPS affectés (86400 s) et
réconciliation (900 s). Les contrôles qualité sont effectués après
publication, et la fraîcheur des commandes/GPS est mesurée.
Les modes GPS partagent un verrou d'écriture PostgreSQL et les deux
jobs périodiques sont sérialisés par un mutex local. Les exécutions
sont auditées dans technical.pipeline_metrics ; les écarts matures
et violations qualité sont tracés en ALERT.

```powershell
.\scripts\test-s6a04-analytics-jobs.ps1
```

Le test isolé du 20 décembre 2026 a réussi, ainsi que les 504 tests
unitaires, 104 subtests et 14 tests PostgreSQL. Le scénario qualifie
les KPI, le verrou partagé, les jobs et le retour à MATCH après
rattrapage, puis la reconstruction complète. Le script accélère les
intervalles uniquement dans le projet de test.

Pour reconstruire tout le GPS retenu, arrêter le scheduler du projet
concerné, lancer `python main.py --rebuild-gps-all` via le service
scheduled-jobs-analytics en one-shot, vérifier son code de sortie
et redémarrer le scheduler. Les commandes complètes, l'audit et les
limites sont décrits dans [S6a.04](docs/sprint-6a/S6a.04-analytics-jobs-acceptance.md).
Voir aussi [les preuves](docs/sprint-6a/evidence/s6a04-validation.log)
et [le bilan du Sprint 6a](docs/sprint-6a/SPRINT-6A-SUMMARY.md).

### Configuration et datasets Superset (S6b.01)

La version Superset 6.1.0 et le driver clickhouse-connect 1.14.0
qualifiés au Sprint 4 sont confirmés. `dataset_contract.py` définit
cinq datasets physiques et 14 métriques sur les vues `marts` existantes.
`provision_datasets.py` crée ou vérifie la connexion Fleet ClickHouse
en lecture seule et crée les datasets sans dupliquer les identités.

Sur le projet local avec les secrets BI renseignés dans le .env,
démarrer Superset puis, après vérification de sa santé :

```powershell
docker compose --profile core --profile analytics --profile bi up -d --build superset
docker compose --profile core --profile analytics --profile bi run --rm --no-deps -T --entrypoint python superset-init /opt/fleet-bi/provision_datasets.py
```

Pour qualifier sur des volumes jetables :

```powershell
.\scripts\test-s6b01-superset-datasets.ps1
```

Le test du 20 décembre 2026 a validé les permissions, le reprovisionnement
et les résultats SQL Lab (3 commandes, 50 % à l'heure, 140,40 MAD bruts,
130,35 MAD nets, 2 livreurs récents). 508 tests unitaires et 14 tests
PostgreSQL réussis. Voir [S6b.01](docs/sprint-6b/S6b.01-superset-configuration-datasets.md)
et [les preuves](docs/sprint-6b/evidence/s6b01-validation.log).
Les graphiques sont qualifiés en S6b.02 ; l'export/import en S6b.03.

### Dashboards métier Superset (S6b.02)

Deux dashboards publiés, huit visualisations : Delivery Performance
(5) et Fleet & Data Quality (3). Les graphiques utilisent uniquement
les cinq datasets physiques de S6b.01. Les KPI globaux ne sont pas
filtrés par date/zone ; le tableau par zone utilise les faits détaillés.
Les formats distinguent pourcentages, minutes et MAD.

Après démarrage et vérification de la santé de Superset, sur le projet
local voulu et avec les secrets BI privés configurés :

```powershell
docker compose --profile core --profile analytics --profile bi run --rm --no-deps -T --entrypoint python superset-init /opt/fleet-bi/provision_dashboards.py
```

L'acceptation isolée combine requêtes API des graphiques persistés,
reprovisionnement idempotent et contrôle visuel manuel :

```powershell
.\scripts\test-s6b02-business-dashboards.ps1
```

Le 20 décembre 2026, l'acceptation a réussi après correction de la
hauteur de la première rangée : 3 commandes, 2 livrées, 50 % à temps,
60 min, 140,40 MAD bruts, deux zones, 2 livreurs récents, trois flags
GPS et deux épisodes d'alerte. 512 tests unitaires et 104 sous-tests
réussis dans l'environnement assistant.
Voir [S6b.02](docs/sprint-6b/S6b.02-business-dashboards.md) et
[les preuves](docs/sprint-6b/evidence/s6b02-validation.log).
L'export/import et la restauration sont qualifiés en S6b.03.

### Export, import et restauration Superset (S6b.03)

Le ZIP natif `reporting/superset/fleet-dashboards.zip` contient
les deux dashboards, huit graphiques, cinq datasets et la connexion
BI masquée. Les actifs sont exportés, contrôlés et importés dans une
seconde instance vierge avec de nouveaux secrets. Les permissions,
relations et valeurs des huit graphiques restaurés sont vérifiées.
Un import sur un namespace déjà occupé est refusé sans écrasement.

```powershell
.\scripts\test-s6b03-export-import.ps1
```

Le test du 20 décembre 2026 a réussi. Il refuse d'écraser le ZIP
versionné : déplacer le fichier existant hors dépôt avant un nouveau
test. Le ZIP sauvegarde les configurations BI, pas les données ou
l'ensemble de la base de métadonnées Superset.
Voir le [runbook S6b.03](docs/sprint-6b/S6b.03-export-import-acceptance.md),
[les preuves](docs/sprint-6b/evidence/s6b03-validation.log)
et [le bilan du Sprint 6b](docs/sprint-6b/SPRINT-6B-SUMMARY.md).

### Performance et observabilité (S7.01)

Une campagne jetable CDC-only après overlap génère 1000 commandes
CREATED et 1000 GPS V2, vérifie les identités des deux destinations et
mesure le débit, la latence de réception, le lag ainsi que les ressources.

```powershell
.\scripts\test-s701-performance.ps1 -EventsPerStream 1000
```

Résultat local Windows du 20 décembre 2026 : 2000 événements logiques
en 111,5 s, 17,937 événements/s, zéro perte, zéro DLQ, lag final nul
pour les deux groupes. Le P95 de réception est compris entre 1,228
et 2,231 s pour ClickHouse et 70,268 à 106,699 s pour PostgreSQL,
sur cette rafale contrôlée ; le consumer opérationnel constitue la
limite observée. 52 relevés ressources ; pic mémoire cumulé
échantillonné ~1,76 GiB sur huit conteneurs. Pas de SLA ni de
capacité maximale déduits de ce test local.
Le rapport JSON est conservé dans
[reporting/performance/s701-report.json](reporting/performance/s701-report.json).
Voir [le rapport S7.01](docs/sprint-7/S7.01-performance-observability.md)
et [les preuves](docs/sprint-7/evidence/s701-validation.log).


### Démonstration finale persistante (S7.02)

Le projet Docker dédié `fleet-s702-demo` utilise des ports et volumes
distincts du projet principal. Les secrets et les marqueurs locaux
sont ignorés par Git et Docker. La première exécution crée 2 000
commandes et 12 livreurs fictifs sur sept jours UTC ; les événements
transitent réellement par PostgreSQL, Debezium, Kafka, les consumers
et les jobs analytiques. Deux dashboards et onze graphiques sont
provisionnés dans ce projet uniquement ; le bundle initial S6b.03
(8 graphiques) est préservé.

```powershell
# Une seule fois, venv active, Docker Desktop demarre :
.\scripts\start-s702-demo.ps1 -Action New -Orders 2000
# Arret et redemarrage du projet de demonstration uniquement :
.\scripts\start-s702-demo.ps1 -Action Stop
.\scripts\start-s702-demo.ps1 -Action Start
# Rafraichir les positions recentes sans recreer les commandes :
.\scripts\start-s702-demo.ps1 -Action RefreshGPS
```

Superset : http://127.0.0.1:28092. Le compte dédié est fleet_demo_admin,
mot de passe local communiqué par le script via le presse-papiers.

La campagne du 20 décembre 2026 a vérifié 9 747 identités commandes,
2 076 identités GPS, un lag final nul pour les deux groupes, le
rebuild GPS complet, les onze requêtes BI et le contrôle visuel.
Les KPI globaux observés : 2 005 commandes (warm-up inclus),
1 816 livrées, 78,7 % à temps, ~28 min, 522 938,29 MAD bruts.
Le mode Resume permet de reprendre après une génération complète
sans recréer de commandes. Ne pas supprimer les volumes de la démo
si l'on veut préserver les données.
Voir [le runbook S7.02](docs/sprint-7/S7.02-demo-runbook.md) et
[le rapport](reporting/demo/s702-report.json).
