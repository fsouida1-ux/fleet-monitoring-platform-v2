# Sprint 3 — Bilan consolidé : fiabilité Kafka

Date : 17 décembre 2026. Référence : cahier des charges V2.4, §14–15 et
sections fiabilité, alertes et monitoring. Statut : acceptation locale des
crash tests achevée ; CI de livraison et clôture GitHub à confirmer.

## 1. Livraisons

| Tâche | Réalisation | Preuve principale | Git |
|---|---|---|---|
| [S3.01](S3.01-kafka-client-qualification.md) | Qualification kafka-python 3.0.13 ; configuration idempotente des producteurs | 13 records physiques / 12 identités, ordre par clé, configurations incompatibles refusées | #19 fermée, PR #25 fusionnée, main 5820937 |
| [S3.02](S3.02-error-handling-dlq.md) | Erreurs permanentes/transitoires/infrastructure, retries et jitter, DLQ par topic/groupe avec trace durable (016) | 4 tentatives maximum, octets préservés, reprise des pannes PostgreSQL et DLQ sans commit prématuré | #20 fermée, PR #26 fusionnée, main 7a924d7 |
| [S3.03](S3.03-reliable-consumers-offsets.md) | Déduplication par groupe (017), worker séparé, pause/reprise partition, offsets fiables et rebalances | Partition bloquée sans bloquer les autres, rejeu après révocation sans double effet, lag nul | #21 fermée, PR #27 fusionnée, main 58f8f0e |
| [S3.04](S3.04-operational-alerts.md) | Épisodes d'alertes et historique des transitions (018) | Vitesse, inactivité, retard, résolution et expiration ; absence de duplication lors du rejeu GPS | #22 fermée, PR #28 fusionnée, main 84f4a0c |
| [S3.05](S3.05-scheduled-jobs-monitoring.md) | Ordonnanceur indépendant, scans, lag et seuils techniques, compteurs isolés (019) | Lag 0 → 3 → 0, audit des jobs et reprise du writer de métriques sans blocage métier | #23 fermée, PR #29 fusionnée, main fb2cca3 |
| [S3.06](S3.06-crash-tests-acceptance.md) | Crash tests déterministes GPS et commandes, réconciliation | 12 arrêts SIGKILL réussis ; 1 000 GPS et 18 événements commandes, aucun écart, lag 0 | #24 ouverte ; PR/CI à confirmer |

## 2. Architecture opérationnelle à la sortie

Commandes : PostgreSQL → trigger transactionnel Outbox → db-producer par
polling → Kafka orders-events → consumer opérationnel → PostgreSQL
(order_status_history et processed_events).

GPS : générateur pur et publisher → Kafka gps-events → consumer opérationnel
→ validation et plausibilité → transaction de déduplication, historique,
position courante et alertes concernées.

Les deux producteurs actifs utilisent l'idempotence Kafka configurée en
S3.01. Les erreurs permanentes et les retries épuisés éligibles ont une
DLQ dédiée au topic et au groupe ; une panne d'infrastructure maintient
l'offset en attente. GPS_JUMP reste une quarantaine métier. Le scheduler
exécute les scans et la collecte des métriques ; metrics-aggregator
conserve les agrégations MVP. Le monitor ne consomme pas les topics métier.

## 3. Critères de sortie

| Exigence | Preuve |
|---|---|
| Configuration Kafka qualifiée | Test réel des capacités, sans remplacement du client verrouillé. |
| Retries/DLQ | 1 tentative + 3 retries (1, 2, 4 secondes + jitter), trace durable et publication confirmée avant commit source. |
| At-least-once et idempotence | Même transaction pour déduplication et effets métier PostgreSQL ; offset par partition après traitement durable. |
| Rebalance et reprise | Pause/reprise ciblée, protection contre ancienne affectation, rejeu confirmé par test réel. |
| Alertes et monitoring | Épisodes, transitions historiques, jobs audités, seuils et lag ; métriques indépendantes des écritures métier. |
| Crash tests | GPS : 3 avant + 3 après écriture, 1 000 identités. Commandes : 3 avant + 3 après écriture, 18 identités (12 historiques, 6 V2). Zéro perte ou double effet constaté, zéro DLQ, lag nul. |
| Préservation MVP | Migrations 016–019 additives ou compatibles, migrations/restaurations sur fixtures ; tag local v1.0-mvp présent. CI finale et tag distant à confirmer. |

## 4. Validation et limites

La dernière CI de main pour S3.05 (49938157649) est réussie. La suite
locale S3.05 comptait 370 tests unitaires et 26 sous-tests ; ne pas en
déduire un total final S3.06 non enregistré. S3.06 : 6 tests unitaires
ciblés et 9 sous-tests, deux campagnes crash réussies. Dernière régression
S3.03–S3.06 GPS vérifiée par les logs. Les résultats complets de la suite
unitaire, PostgreSQL, S2.04, S3.01 et S3.02 ont été observés sans anomalie
par le développeur, mais leur détail n'est plus disponible dans le terminal.
Les tests réels Kafka restent manuels ; CI automatisée sur unitaires et
PostgreSQL. Aucun secret, nouveau workflow ni changement métier en S3.06.

La fiabilité démontrée concerne le consumer opérationnel et la destination
PostgreSQL, sur le broker unique de développement. Pas de garantie
exactly-once end-to-end, de haute disponibilité ni de benchmark de charge.
La perte de métriques techniques reste possible sans perte métier.
Les anciens volumes ne sont pas migrés ni supprimés en conditions réelles.

## 5. Suite et clôture GitHub

1. Intégrer documentation et scripts, contrôler staging et tag MVP.
2. PR S3.06 liée à #24 et milestone 3, checks CI verts, fusion dans main.
3. Synchroniser main, vérifier CI finale, issues S3.01–S3.06 fermées,
   aucune ouverte dans le milestone 3, puis fermer le milestone.
   Les PR associées peuvent aussi être comptées par GitHub ; filtrer les
   vraies issues sans imposer un nombre total de cartes fermées.
4. Sprint 4 : destination analytique ClickHouse et son consumer, tests
   d'idempotence/réconciliation/crash selon cahier V2.4. Sprint 5 : CDC,
   Debezium et Kafka Connect, bascule et repli ; compléter les métriques CDC.
   Les validations analytiques et CDC ne sont pas anticipées.

Ne pas annoncer le Sprint 3 définitivement clos avant les contrôles GitHub.
