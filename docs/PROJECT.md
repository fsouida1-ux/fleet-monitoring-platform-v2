# Fleet Monitoring V2 — Documentation technique et bilan

Projet de portfolio réalisé sur données synthétiques. Ce document
consolide les informations utiles des sprints ; les preuves et procédures
détaillées d'origine sont conservées dans l'historique Git au
[commit 4732a4a](https://github.com/fsouida1-ux/fleet-monitoring-platform-v2/tree/4732a4a/docs).
Le tag `v1.0-mvp` préserve le MVP. Référence fonctionnelle : cahier V2.4.

## 1. Architecture et contrats

```mermaid
flowchart TD
  OS[Order Simulator] -->|Transaction| O[(PostgreSQL orders + Outbox)]
  O -->|WAL / pgoutput| CDC[Debezium / Kafka Connect]
  O -. Repli polling .-> P[db-producer]
  CDC --> K1[orders-events]
  P -. Repli .-> K1
  G[GPS Generator] --> GP[GPS Publisher] --> K2[gps-events]
  K1 --> OP[Processing Consumer]
  K2 --> OP
  K1 --> A[Analytics Consumer]
  K2 --> A
  OP --> DB[(PostgreSQL état / historique / alertes)]
  OP --> DLQ[DLQ ops]
  A --> RAW[(ClickHouse Raw)]
  A --> DLQA[DLQ analytics]
  CORE[Scheduled Jobs Core] --> DB
  CORE --> MON[Monitoring lag / WAL]
  DB --> J[Scheduled Jobs Analytics]
  RAW --> J
  J --> M[(ClickHouse dimensions / faits / vues)]
  M --> BI[Superset fleet_bi lecture seule]
```

| Flux | Contrat / traitement |
|---|---|
| Commandes | PostgreSQL valide les transitions et crée dans la même transaction un événement Outbox avec UUID, event_seq, statut, montant MAD, références et timestamps UTC. Debezium route vers Kafka avec order_id comme clé. |
| GPS | Générateur pur et publisher séparés dans le même service. GPS_UPDATE V2 : event_id, driver_id, latitude, longitude, speed_kmh, gps_accuracy_m, event_time, produced_at. Clé driver_id. |
| Consommation | Deux groupes indépendants : delivery-processing-group et delivery-analytics-group. Offsets manuels après effet durable ou DLQ confirmée. En cas de destination/DLQ indisponible, l'offset reste en attente. |
| PostgreSQL | Historique des transitions, position courante et historique GPS, alertes, processed_events, invalid_events et métriques. Déduplication et écriture dans une transaction. |
| ClickHouse | Raw pour les événements décodables, dimensions synchronisées, faits et vues marts. Déduplication logique, reconstruction et publication des marts. Superset accède seulement aux marts via fleet_bi. |

Les topics orders-events et gps-events ont trois partitions et une rétention
de sept jours. Le modèle est **at-least-once**, pas exactly-once global.
L'event_id est stable au rejeu ; des copies physiques restent possibles.

## 2. Installation et exploitation

Suivre le démarrage de la [racine du dépôt](../README.md). Python 3.11.9
est la version CI ; les services Docker utilisent Python 3.11.18.
Versions : PostgreSQL 16.15, Kafka 3.8.0, Debezium Connect 3.0.1.Final,
ClickHouse 26.8.68.13, Superset 6.1.0, clickhouse-connect 1.14.0.
Les dépendances sont verrouillées dans les fichiers .lock.

| Profil Compose | Fonction |
|---|---|
| core | PostgreSQL, Kafka, traitements opérationnels et simulateurs |
| cdc | Kafka Connect, préparation du PostgreSQL logique |
| analytics | ClickHouse, analytics-consumer, scheduled-jobs-analytics |
| bi | Superset et initialisation BI |
| tools | Kafbat, Metabase historique et outils de simulation |

### Démonstration recommandée

La démo `fleet-s702-demo` est isolée et persistante. Elle qualifie une
bascule CDC fraîche avant d'arrêter db-producer et d'émettre les commandes.
Ports locaux : PostgreSQL 25472, Kafka 29072, Connect 28072, Superset 28092.

```powershell
.\scripts\start-s702-demo.ps1 -Action New -Orders 2000
.\scripts\start-s702-demo.ps1 -Action Status
.\scripts\start-s702-demo.ps1 -Action Stop
.\scripts\start-s702-demo.ps1 -Action Start
.\scripts\start-s702-demo.ps1 -Action RefreshGPS
.\scripts\start-s702-demo.ps1 -Action Style
```

New est exécuté une seule fois. Si la génération complète a réussi mais
la qualification échoue, utiliser `-Action Resume -Orders 2000` ;
ne pas réensemencer un état partiel. Start conserve les commandes et
émet des GPS récents ; RefreshGPS actualise uniquement les positions.
Style applique la présentation versionnée sur une démo déjà qualifiée et
en cours d'exécution, sans réensemencer les données.
Les secrets et le rapport local sont sous .fleet-demo/ (hors Git).
Ne pas supprimer les volumes si l'on veut garder la démo.

### Projet principal (séparé de la démo)

Dans un projet neuf, copier .env.example vers .env si absent ;
renseigner les mots de passe PostgreSQL, ClickHouse et Superset avec des
valeurs distinctes, et la clé Superset. Ne jamais versionner .env.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
# Renseigner les secrets avant la suite.
docker compose --profile core --profile analytics --profile bi config --quiet
docker compose --profile core --profile analytics --profile bi up -d --build postgres kafka db-producer processing-consumer analytics-consumer scheduled-jobs-core scheduled-jobs-analytics superset
# Après vérification de la santé Superset :
docker compose --profile core --profile analytics --profile bi run --rm --no-deps -T --entrypoint python superset-init /opt/fleet-bi/provision_dashboards.py
# Facultatif : données synthétiques en continu, uniquement dans le projet voulu.
docker compose --profile core up -d order-simulator gps-simulator
```

Le mode ci-dessus utilise le producteur historique en polling, pas le CDC.
Superset standard : localhost:8088 (port configurable). Kafbat : 8080
si lancé via tools. Les profils ne changent pas d'eux-mêmes le mode CDC.
Pour inspecter/arrêter : `docker compose --profile core --profile analytics --profile bi ps -a`,
`logs --tail 50` ou `stop` avec les mêmes profils.

### CDC, migrations et repli

Le CDC est qualifié sur des volumes isolés, démo comprise ; la bascule
sur les volumes historiques n'a pas été effectuée. Les scripts SQL init
ne migrent pas automatiquement une base PostgreSQL déjà initialisée.
Avant migration ou cutover : identifier le projet réel, sauvegarder
et vérifier la restauration, lire les procédures correspondant aux versions.

Séquence qualifiée : baseline via db-producer, inscription du connecteur,
chevauchement contrôlé, comparaison des IDs/headers et LSN, puis arrêt
de db-producer et activation de docker-compose.cdc-active.yml.
En cas de panne : arrêter Connect sans supprimer offsets/slot, vérifier
l'arrêt, redémarrer le producteur historique avec Compose de base,
contrôler la réconciliation et surveiller le WAL retenu. Répéter la
qualification avant la re-bascule. Le champ published est conservé ;
il sert au repli. Ne pas démarrer deux publishers simultanément hors
chevauchement contrôlé. Ne pas employer down --volumes sur des données
à préserver.

[Procédure complète de cutover et rollback qualifiée](https://github.com/fsouida1-ux/fleet-monitoring-platform-v2/blob/4732a4a/docs/sprint-5/S5.04-cdc-cutover-runbook.md).
[Historique des migrations](https://github.com/fsouida1-ux/fleet-monitoring-platform-v2/tree/4732a4a/docs).

## 3. Qualité, monitoring et KPI

- Rejets invalides tracés en quarantaine/DLQ ; erreurs transitoires
  retriées. Une position GPS tardive plausible enrichit l'historique sans
  faire régresser la position courante. Saut impossible : quarantaine
  opérationnelle et flag analytique ; vitesse anormale : alerte/flag.
- Les jobs core scannent les alertes et collectent les métriques :
  consumer lag, état Connect, heartbeat, progression et rétention WAL.
  Les jobs analytics synchronisent dimensions/alertes/métriques, publient
  les marts, recalculent les GPS tardifs et réconcilient à maturité.
- PostgreSQL et ClickHouse sont comparés sur des identités et valeurs
  comparables ; historiques V1 séparés, GPS acceptés + sauts quarantainés
  côté PostgreSQL comparés aux événements raw.
- KPI : commandes, livraisons, taux à temps parmi les livraisons éligibles,
  durée moyenne, montant brut/net MAD, zones, livreurs récents (5 min),
  flags GPS et épisodes d'alerte. Les inconnues restent NULL ; les flags
  peuvent se chevaucher, et les verdicts GPS ops/analytics peuvent différer.

## 4. BI et résultats

La version standard expose 5 datasets, 14 métriques et 8 visuels. La
démo porte les deux dashboards à 11 visuels : commandes et retards par
jour de création, performances par livreur. L'export standard est
[`fleet-dashboards.zip`](../reporting/superset/fleet-dashboards.zip) sans
secrets ; les 3 visuels complémentaires sont reproductibles via
`provision_demo.py`. La présentation de la démo (titres, axes, couleurs,
disposition) est définie dans `demo_presentation.py` ; le contrat et
l'export standard de huit visuels restent inchangés. L'import standard avec de nouveaux identifiants a
été qualifié ; il ne restaure ni les données ni les secrets.
Voir la [procédure export/import](https://github.com/fsouida1-ux/fleet-monitoring-platform-v2/blob/4732a4a/docs/sprint-6b/S6b.03-export-import-acceptance.md).

Aperçus des deux dashboards de démonstration (partie supérieure) :

![Livraisons](assets/delivery-dashboard.webp)
![Flotte et qualité](assets/fleet-dashboard.webp)

Le compteur GPS peut revenir à zéro en l'absence de positions valides
récemment émises ; RefreshGPS permet d'actualiser la démo.

| Campagne S7.02 (13–19 décembre 2026 UTC) | Résultat |
|---|---:|
| Commandes synthétiques / livreurs | 2 000 / 12 |
| Outbox nouvelle / identités commandes globales | 9 734 / 9 747 |
| Kafka commandes physiques (overlap inclus) | 9 748 |
| GPS historiques + burst contrôlé | 2 016 + 60 |
| GPS acceptés / sauts quarantainés | 2 064 / 12 |
| Flags analytiques vitesse / retard / saut | 12 / 12 / 24 |
| Commandes globales / livrées | 2 005 / 1 816 |
| Éligibles / à temps / tardives | 1 815 / 1 429 / 386 |
| Taux à temps / durée moyenne | 78,73 % / 27,98 min |
| Montant brut / net MAD | 522 938,29 / 474 218,92 |
| Lag final ops / analytics | 0 / 0 |

Les cinq commandes préexistantes incluent la fixture et le sentinel du
cutover. Le rapport précède les rafraîchissements GPS ultérieurs.
La reprise après IndexError (filtre LIKE paramétré) a conservé les
2 000 commandes. Le redémarrage a confirmé 2 005 commandes persistantes.

Rapports : [simulation](../reporting/demo/s702-report.json) et
[performance](../reporting/performance/s701-report.json). S7.01 : rafale
de 2 000 événements en 111,5 s, 17,94 événements/s, zéro perte logique
et lag final nul. P95 réception : commandes PG 70,27 s / CH 2,231 s ;
GPS PG 106,70 s / CH 1,228 s. Pic mémoire cumulé échantillonné : 1,76 Gio
sur huit conteneurs. Ces mesures ne démontrent pas un SLA ou un débit maximal.

## 5. Tests et CI

```powershell
python -m pytest tests/unit -q
.\scripts\test-postgres-ci.ps1
# Quelques qualifications poussées (projets jetables) :
.\scripts\test-s306-crashes.ps1
.\scripts\test-s405-acceptance.ps1
.\scripts\test-s505-cdc-crashes.ps1
.\scripts\test-s6a04-analytics-jobs.ps1
.\scripts\test-s701-performance.ps1
```

S7.02 : 529 tests unitaires, 104 sous-tests, 14 tests PostgreSQL et
migrations réussis. Les scénarios de crash, DLQ, réconciliation, CDC et
restauration BI sont documentés dans l'historique de chaque sprint.
Les scripts test-s... sont des qualifications reproductibles ; ne pas
les confondre avec les services de production ni les exécuter sur
des volumes historiques. Avant de rejouer S7.01 ou l'export BI, déplacer
leurs rapports/bundle existants hors de leur destination afin d'éviter
un écrasement ; voir le runbook historique correspondant.

GitHub Actions : [.github/workflows/ci.yml](../.github/workflows/ci.yml),
déclenché par push et PR vers main. Installe les dépendances verrouillées,
lance les tests unitaires puis la validation Compose/régression
PostgreSQL avec Docker. Les secrets Docker Hub sont configurés dans
GitHub Actions, jamais dans Git. Les logs des jobs permettent de
diagnostiquer le test en échec.

## 6. Bilan des sprints

| Sprint | Livrable principal |
|---|---|
| 1 | Stabilisation PostgreSQL/Outbox, Docker, migrations, validation et CI. |
| 2 | Contrats enrichis commandes/GPS, simulation historique, injection d'erreurs. |
| 3 | Client Kafka, DLQ, offsets, idempotence, alertes, monitoring et crash tests. |
| 4 | ClickHouse, consumer analytique, synchronisation, marts et qualification Superset. |
| 5 | CDC Debezium, Event Router, heartbeat/WAL, cutover, rollback et crash tests. |
| 6a | Modèle analytique, KPI, qualité GPS, réconciliation et ordonnanceur. |
| 6b | Datasets Superset, dashboards, export et import qualifiés. |
| 7 | Performance, démonstration persistante, nettoyage et documentation consolidée. |

Les anciens Markdown/rapports de validation et la capture MVP ont été
retirés de l'arbre courant avec l'accord du projet. Les deux captures
V2 et les rapports JSON restent disponibles. Les tests V2, scripts de
qualification, migrations, services de compatibilité et tag MVP sont
préservés. Les trois scripts manuels V1 ne sont plus proposés ; leurs
scénarios sont couverts par des tests reproductibles.
[Consulter les comptes rendus détaillés conservés dans Git](https://github.com/fsouida1-ux/fleet-monitoring-platform-v2/tree/4732a4a/docs).

## 7. Limites et prochaines évolutions

Déploiement local mono-broker, données synthétiques, pas de HA ni SLA.
Le CDC historique n'est pas activé en production ; repli conservé.
La réception n'est pas la latence jusqu'au commit durable. La charge
S7.01 est une rafale sur une machine locale, pas une capacité maximale.
Le flag tardif analytique peut changer au rejeu canonique sans doublon
logique. GPS raw/facts : rétention 90 jours ; les KPI récents expirent.
Les visuels journaliers groupent par date de création UTC. Les commandes
livrées sont un sous-ensemble des commandes ; ne pas interpréter leur
somme dans l'infobulle comme un KPI métier.
Airflow, Grafana et déploiement distribué sont des pistes, pas des
fonctionnalités livrées.
