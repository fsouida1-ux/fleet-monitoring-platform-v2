# Sprint 6a — Analytics

## Objectif

Transformer les données raw ClickHouse en modèle analytique exploitable,
avec des KPI métier vérifiés, des règles de qualité explicites et une
réconciliation PostgreSQL/ClickHouse automatisée.

## Bilan des tâches

| Tâche | Résultat |
|---|---|
| S6a.01 (#51, PR #55) | Star schema, grain des faits, dimensions UNKNOWN, vues KPI, 6 commandes, brut 280 MAD / net 230 MAD ; 488 tests unitaires. |
| S6a.02 (#52, PR #56) | GPS dq_flag, fenêtre de 24 h, jours historiques affectés, rejeu logique ; 11 positions, 2 livreurs émetteurs récents ; 494 tests. |
| S6a.03 (#53, PR #57) | Qualité et réconciliation à cutoff fixe, Decimal MAD, V1 séparée et GPS_JUMP inclus ; écarts matures et doublons détectés ; 498 tests. |
| S6a.04 (#54) | 10 jobs périodiques, verrou commun GPS, qualité post-publication et reconstruction complète auditée ; 504 tests ; PR à fusionner. |

## Intégration dans l'architecture

```text
Kafka -> analytics-consumer -> ClickHouse raw (FINAL)
                                   |
PostgreSQL -> scheduled-jobs-analytics
                 |                 |
                 + dimensions -----+
                 + marts livraisons, alertes et GPS
                 + qualité et fraîcheur
                 + réconciliation PG / CH -> technical.pipeline_metrics
                                               |
                                               + synchronisation raw.pipeline_metrics

ClickHouse marts / vues KPI -> Superset (profil BI, Sprint 6b)
```

PostgreSQL reste la destination opérationnelle. Les facts analytiques
et les vues KPI sont en lecture seule pour BI ; raw et staging ne sont
pas accessibles au rôle BI. Les données invalides de contrat ne
doivent pas atteindre raw ; les flags GPS analytiques ne sont pas
tous des rejets de contrat.

## Résultats finaux

- 504 tests unitaires, 104 subtests, 14 tests PostgreSQL réussis.
- Acceptations isolées S6a.01, .02, .03 et .04 réussies.
- Grain logique, KPI et droits BI vérifiés ; données historiques NULL
  non inventées ; montants MAD exacts pour les comparaisons.
- Test final : trois commandes, deux livrées (une en retard), une annulée,
  cinq identités GPS après scénario de rattrapage ; assertions programmées
  et succès final utilisateur observé.
- Les 10 jobs ont été qualifiés avec intervalles de test accélérés,
  arrêt coopératif et reconstruction complète à la demande.
- La clôture Git et le tag MVP doivent encore être vérifiés.

## Décisions et limites

- LATE_EVENT dépend de l'ordre canonique d'ingestion raw FINAL :
  un rejeu peut modifier le flag, jamais créer un second événement logique.
- Réconciliation des commandes strictement V2 ; V1 historique comptée
  séparément, conformément à la non-republication. GPS : positions
  acceptées + GPS_JUMP en quarantaine vs raw, sans comparer les verdicts.
- Watermark initial de 900 s, adaptatif, commun aux deux flux ;
  il ne constitue pas un snapshot transactionnel distribué. Les écarts
  non observables dans les deux destinations ne sont pas détectés.
- Fraîcheur par couverture des données ingérées, pas publication par ligne.
- Scans de fenêtres historiques, comparaison des identités en mémoire ;
  coûts à qualifier si augmentation du volume. Pas de test de charge.
- Le verrou commun est un mécanisme de coordination, non un fencing
  distribué. Le scheduler doit rester mono-instance.
- Aucune bascule sur les volumes historiques, ni retrait du repli CDC
  conservé au Sprint 5. Les tests conteneurisés utilisent des projets jetables.
- CI existante de régression ; acceptations analytiques réelles lancées
  localement. L'ancien test S4.03 jobs adapté n'a pas été rejoué séparément.

## Notions utiles en entretien Data Engineer

- Grain d'un fact : ce que représente une ligne logique et sa clé métier.
- Star schema : facts mesurables liés aux dimensions descriptives, pour
  faciliter les agrégations décisionnelles et empêcher le double comptage.
- Arrivée tardive : event_time distinct de received_at/ordre d'ingestion ;
  recalcul des fenêtres ou jours affectés, sans dédoubler les identités.
- Data quality : unicité, complétude, validité, référence, fraîcheur ;
  tracer les erreurs et distinguer anomalie métier d'échec technique.
- Reconciliation : comparer les identités et mesures sur une même
  population et un cutoff partagé ; séparer les retards des écarts matures.
- Orchestration : jobs périodiques, audit, reprise, verrous, publication
  atomique lorsque possible et idempotence en cas de rejeu.

## Documentation

[S6a.01](S6a.01-star-schema-business-kpi.md) ·
[S6a.02](S6a.02-gps-data-quality-late-events.md) ·
[S6a.03](S6a.03-data-quality-reconciliation.md) ·
[S6a.04](S6a.04-analytics-jobs-acceptance.md) ·
[Evidence S6a.04](evidence/s6a04-validation.log)

Prochaine étape : Sprint 6b — BI & Superset, datasets et dashboards
reproductibles à partir des vues KPI existantes.
