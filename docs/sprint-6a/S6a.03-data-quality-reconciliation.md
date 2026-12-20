# S6a.03 — Data Quality & Reconciliation

Issue #53. Cahier V2.4 : §8.2, §10 et §15.5.

## Objectif

Contrôler les faits et les données brutes logiques, puis comparer les
populations matures de PostgreSQL et ClickHouse à une même date métier.
Séparer les écarts d'identité des événements toujours en transit. Aucune
réparation automatique, modification du CDC ou migration PostgreSQL.

## Contrôles qualité

`shared/python/delivery_shared/analytics_quality.py` expose
`check_quality(cur, client, now)`. Les contrôles couvrent :

- unicité des event_id dans raw FINAL, cohérence des séquences V2 et
  unicité des grains publiés (order_id, alert_id, event_id, date) ;
- champs requis, états et montants MAD, coordonnées, vitesse, précision,
  timestamps de livraison/assignation et validité des flags GPS ;
- références dimensionnelles cohérentes ou explicitement UNKNOWN (clé 0).
  Les inconnues légitimes, héritages V1 et flags GPS sont comptés séparément
  comme couverture, et non assimilés à une corruption.

Les 22 requêtes produisent des compteurs dans technical.pipeline_metrics :
analytics_dq_violations (ALERT si non nul), analytics_dq_coverage (INFO).
La migration additive 007_quality_permissions.sql autorise fleet_sync à lire
les trois vues analytiques nécessaires ; elle ne modifie ni les faits ni les
droits de BI sur raw/staging. Application idempotente qualifiée deux fois.

## Réconciliation à maturité

`shared/python/delivery_shared/reconciliation.py` expose
`reconcile(cur, client, now=None, mart_interval=300, job_duration=None,
minimum=900)`.

1. Figer now en UTC, à la milliseconde. Observer le dernier received_at
   des événements commandes et GPS en raw FINAL, et le dernier temps
   d'exécution réussi des jobs concernés dans pipeline_metrics (0 si absent).
2. Calculer W = max(900 s par défaut, max des âges d'ingestion observés
   + intervalle des marts + durée observée). Arrondir à la seconde supérieure.
   Un flux vide est signalé indisponible. Fixer T = now - W une seule fois.
3. Commandes : reconstruire le dernier état à T depuis order_status_history
   (PG, event_seq décroissant), et raw.order_events FINAL (CH, event_seq
   décroissant). Rejoindre le montant et la devise immuables de orders côté PG,
   jamais son statut courant. Comparer identités, séquences, statuts,
   montants et devises ; compter absences, surplus, divergences et doublons.
   Les montants bruts et nets (hors annulations) utilisent Decimal exact.
4. GPS : comparer les event_id dans [T - 7 jours, T] côté PG et CH.
   Le filtre PG utilise une borne supérieure exclusive T + 1 ms pour
   concorder avec DateTime64(3) côté CH. Les événements plus récents que
   T, jusqu'à now, sont comptés séparément comme immatures.
5. Enregistrer analytics_reconciliation_* : MATCH (1), MISMATCH (0, ALERT),
   UNAVAILABLE (NULL, WARNING), compteurs et watermark. Journaliser les
   écarts sans payload ni identifiants personnels. Un flux raw vide sans
   différence ne prouve pas la réussite du pipeline.

### Décisions métier validées le 20 décembre 2026

- Commandes : comparer strictement les commandes V2 non legacy. Compter
  séparément les commandes legacy V1 de chaque système ; le CDC n'a pas
  republié l'ensemble de l'historique. Ne pas déclarer sa différence perte.
- GPS : PostgreSQL = positions acceptées + événements validés GPS_JUMP
  en quarantaine, ClickHouse = raw FINAL. Comparer les identités communes,
  pas les verdicts opérationnels et analytiques, qui peuvent différer.
  Les anciennes positions PG sans event_id sont comptées à part.
  Une fenêtre hors rétention garantie de la quarantaine (30 jours)
  n'est pas certifiée ; le raw GPS ClickHouse est retenu 90 jours.

## Fraîcheur

Les mesures analytics_freshness_*_seconds couvrent le délai event_time vers
received_at du dernier événement ingéré, l'âge du raw, l'âge de couverture
du mart et l'écart raw/mart. Pour le GPS, le rapprochement vérifie la version
source effectivement représentée dans le fait. Les valeurs indisponibles
restent NULL, les valeurs négatives déclenchent WARNING. La couverture du
mart n'est pas une mesure exacte de publication par ligne, notamment pour
les livraisons dépourvues d'un timestamp de publication dédié.

## Fichiers

| Fichier | Modification |
|---|---|
| infrastructure/clickhouse/migrations/007_quality_permissions.sql | SELECT des vues analytiques pour fleet_sync |
| shared/python/delivery_shared/analytics_quality.py | 22 requêtes de qualité et de couverture, métriques |
| shared/python/delivery_shared/reconciliation.py | watermark, comparaison et fraîcheur |
| tests/unit/test_s6a03_reconciliation.py | 4 cas unitaires (watermark, Decimal, identité, GPS legacy) |
| tools/simulation/s6a03_reconciliation_acceptance.py | qualification réelle PG/CH, scénario positif puis anomalies injectées |
| tools/simulation/s6a03-dq.compose.override.yml | sonde isolée, secrets éphémères |
| scripts/test-s6a03-data-quality.ps1 | migrations répétées, exécution et nettoyage de volumes jetables |

## Qualification observée — 20 décembre 2026

```powershell
.\scripts\test-s6a03-data-quality.ps1
python -m pytest tests/unit -q
.\scripts\test-postgres-ci.ps1
```

Le premier essai a échoué sur une parenthèse manquante dans le countIf
delivery_invalid. Une tentative de collage PowerShell n'a pas appliqué le
correctif ; la modification ciblée via Python a ensuite corrigé cette
syntaxe. La réexécution réelle a réussi.

- Cutoff fixe même après annulation : 2 commandes matures V2, 130,35 MAD
  bruts et 100,25 MAD nets ; une annulation ultérieure n'altère pas le résultat.
  Historique V1 compté séparément, rejeu dédupliqué, événements récents exclus.
- 2 observations GPS matures (dont GPS_JUMP) des deux côtés ; GPS récent à part.
- Une commande mature et un GPS mature absents détectés dans ClickHouse,
  ALERT persistée pour chaque flux. Les MISMATCH du scénario sont attendus.
- Un doublon de fact_deliveries provoque une violation de qualité.
- 498 tests unitaires, 104 subtests ; 14 tests de régression PostgreSQL
  et vérifications SQL/migrations/restaurations réussis. Les warnings
  de dépréciation kafka-python/importlib sont préexistants.
- Nettoyage du projet isolé ; aucune suppression de volume historique.

Voir [preuves](evidence/s6a03-validation.log).

## Limites et suite

Le cutoff commun ne crée pas de snapshot transactionnel distribué.
Les deux destinations évoluent indépendamment : un écart mature doit être
investigué et confirmé, pas réparé automatiquement. Les comparaisons
portent sur les populations observables, non sur une preuve exhaustive
de chaque écriture source ; les événements absents des deux destinations
ne sont pas détectés par cette comparaison. Les commandes sont chargées
en mémoire par identité, les GPS sur sept jours ; les scans et la capacité
à monter en charge ne sont pas qualifiés. L'âge d'ingestion peut augmenter
lorsque le flux est inactif. La planification de la réconciliation toutes
les 15 minutes, les contrôles après publication et les verrous de
reconstruction GPS restent à S6a.04. Pas de modification CI dans cette tâche.
