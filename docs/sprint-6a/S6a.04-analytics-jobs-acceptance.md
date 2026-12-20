# S6a.04 — Analytics Jobs & Acceptance

Issue #54. Cahier V2.4 : §7.3, §8.2, §10, §14, §15.5 et §16.

## Objectif

Activer les calculs S6a.01–03 dans le scheduler analytique existant.
Aucun nouveau service, aucune dépendance supplémentaire et aucune nouvelle
migration. Le scheduler core, les consumers et le mode CDC restent inchangés.

## Planification et monitoring

| Job | Intervalle par défaut |
|---|---:|
| analytics_alert_sync et analytics_metric_sync | 60 s |
| analytics_dimensions | 300 s |
| analytics_deliveries_mart et analytics_alerts_mart | 300 s |
| analytics_lag et analytics_thresholds | 60 s |
| analytics_gps_mart | 300 s |
| analytics_gps_late_days | 86400 s |
| analytics_reconciliation | 900 s |
| analytics_gps_full | à la demande |

Les dix jobs périodiques réutilisent JobRunner et run_fixed_rate : boucle
indépendante, première exécution immédiate, échéances monotones, audit
job_started et job_execution dans technical.pipeline_metrics. Les slots
manqués sont comptés SKIPPED. Le recalcul quotidien suit un intervalle
de 24 h à partir du démarrage, pas une heure civile fixe ; il peut être
rejoué après redémarrage.

Les paramètres ANALYTICS_MARTS_INTERVAL_SECONDS (300),
ANALYTICS_GPS_LATE_INTERVAL_SECONDS (86400) et
ANALYTICS_RECONCILIATION_INTERVAL_SECONDS (900) sont validés strictement
positifs et transmis au conteneur par Compose. Les anciennes variables
restent compatibles avec les valeurs par défaut. Les nouveaux jobs sont
inclus dans l'évaluation des deux échecs consécutifs (JOB_FAILED_TWICE).
Les métriques sont synchronisées vers ClickHouse par le job existant.

La qualité est exécutée après chaque publication réussie : contrôle des
livraisons/raw commandes, alertes, GPS/raw GPS ou date selon le traitement.
Les 22 contrôles de S6a.03 ne sont ainsi pas répétitivement lancés au
complet après chaque mart. Les écarts de qualité sont persistés en ALERT
et journalisés en ERROR ; détecter un écart ne signifie pas que le
job de contrôle est techniquement en échec. En cas d'erreur de requête
le job FAILED est audité. La fraîcheur des commandes et GPS est mesurée
après publication et lors de la réconciliation, sans confondre couverture
d'ingestion et délai précis de publication par ligne. Les alertes
n'ont pas de timestamp de réception raw comparable.

## Protection du staging GPS

Les trois modes (rolling, daily, full) appellent gps_publication, qui
acquiert pg_advisory_xact_lock avec le même identifiant GPS_WRITER_LOCK.
Le verrou reste détenu jusqu'au commit ou rollback JobRunner. Les deux
jobs périodiques partagent aussi un mutex Python : si le recalcul quotidien
et le rolling démarrent ensemble, l'un attend l'autre au lieu de sauter
systématiquement le traitement quotidien. Le verrou PG protège aussi le
mode manuel, y compris entre processus. Un timeout du verrou échoue
avant mutation du staging ; les jobs suivants peuvent reprendre.

Le stockage ClickHouse n'est pas dans la transaction PostgreSQL
d'audit. La publication reste rejouable (versions monotones, FINAL
et checkpoint par événement), sans garantie de fencing distribué en
cas de perte du lien PG pendant une écriture CH. Utiliser une seule
instance de scheduler ; pour une reconstruction manuelle, arrêter
le scheduler périodique sur le même projet, puis le redémarrer.
Aucun reset d'offset Kafka ou suppression de données n'est nécessaire.

## Reconstruction complète à la demande

Depuis le répertoire du projet et avec la configuration de l'environnement
à reconstruire (ne pas utiliser le projet de test) :

```powershell
docker compose --profile core --profile analytics stop scheduled-jobs-analytics
docker compose --profile core --profile analytics run --rm --no-deps scheduled-jobs-analytics python main.py --rebuild-gps-all
docker compose --profile core --profile analytics start scheduled-jobs-analytics
```

Vérifier le code de sortie de la commande run et les métriques
job_execution, tags.job = analytics_gps_full et status = SUCCESS.
En cas d'échec, diagnostiquer et relancer ; redémarrer le scheduler
après l'intervention pour reprendre les jobs périodiques.
Le mode manuel nécessite une base PG et ClickHouse disponibles et le
schéma 006/007 appliqué. Il ne purge pas les volumes.

## Fichiers modifiés

| Fichier | Rôle |
|---|---|
| .env.example / docker-compose.yml | Configuration des deux intervalles supplémentaires |
| shared/python/delivery_shared/analytics_jobs.py | Jobs, contrôles post-publication, verrou GPS et mode full |
| shared/python/delivery_shared/analytics_quality.py | Contrôles ciblés par scope, journal ERROR des violations |
| shared/python/delivery_shared/reconciliation.py | Freshness réutilisable, journal ERROR des MISMATCH |
| services/scheduled-jobs-analytics/src/main.py | CLI --rebuild-gps-all auditée |
| tests/unit/test_s403_analytics_jobs.py | Adaptation des attentes de la suite historique |
| tests/unit/test_s6a04_analytics_jobs.py | Six nouveaux cas unitaires |
| scripts/test-s403-jobs.ps1 / tools/simulation/s403_jobs_acceptance.py | Intervalles accélérés et attente des dix jobs pour l'ancien scénario |
| scripts/test-s6a04-analytics-jobs.ps1 | Qualification isolée et arrêt coopératif |
| tools/simulation/s6a04-jobs.compose.override.yml | Sonde de qualification |
| tools/simulation/s6a04_jobs_acceptance.py | KPI, jobs, verrou, rattrapage tardif et réconciliation |

## Qualification du 20 décembre 2026

```powershell
.\scripts\test-s6a04-analytics-jobs.ps1
python -m pytest tests/unit -q
.\scripts\test-postgres-ci.ps1
```

Le résultat final fourni par l'utilisateur est S6a.04 ANALYTICS JOBS PASSED
et le nettoyage des 10 ressources isolées a réussi. Le script n'imprime
ce résultat qu'après le succès de la sonde, l'arrêt coopératif du
scheduler (exited|0|0), l'exécution full et sa vérification.
Les détails suivants sont les assertions du scénario, non des lignes de
logs supplémentaires observées :

- 3 commandes, 2 livrées (1 à l'heure et 1 en retard), 1 annulée,
  brut 140,40 MAD, net 130,35 MAD ; rejeu logique neutralisé.
- 10 jobs audités avec au moins deux succès chacun ; checks qualité et
  couverture présents, fraîcheur représentée sur les deux flux, MATCH
  à une même coupure malgré l'annulation postérieure.
- GPS ancien bloqué tant que le verrou commun est détenu ; publication
  après libération et correction quotidienne d'un point >24 h avec
  LATE_EVENT et ANOMALOUS_SPEED.
- GPS mature absent : MISMATCH et ALERT ; après insertion de la donnée
  manquante dans la fixture, retour à MATCH (pas une réparation auto).
- Reconstruction complète manuelle : 5 faits GPS, 5 identités, succès
  audité, sans duplication.

504 tests unitaires, 104 subtests, 14 tests PostgreSQL et vérifications
de sauvegarde/migrations/restauration réussis. 218 warnings préexistants.
git diff --check sans sortie (les fichiers non suivis sont contrôlés
avec git diff --cached --check au commit).
L'ancien script S4.03 de jobs a été adapté aux nouveaux noms/intervalles
mais n'a pas été réexécuté séparément ; la campagne S6a.04 qualifie le
scheduler réel. Aucune campagne de charge ni nouveau crash test CDC.
Voir [preuve observée](evidence/s6a04-validation.log).

## Suite

Le Sprint 6a est fonctionnellement qualifié ; la clôture Git (PR, issue,
milestone, CI main et tag MVP) reste à confirmer. Sprint 6b : datasets,
dashboards et export/import Superset reproductibles à partir des marts.
