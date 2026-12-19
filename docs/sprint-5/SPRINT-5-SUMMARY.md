# Sprint 5 — CDC Debezium

## Objectif

Remplacer le polling de l'Outbox par une capture du WAL PostgreSQL,
sans perdre la fiabilité du MVP et en conservant un chemin de repli.

| Tâche | Livrable et résultat |
|---|---|
| S5.01 (#41, PR #46) | Infrastructure Kafka Connect, publication INSERT-only, rôle CDC, slot et qualification PostgreSQL → Kafka. |
| S5.02 (#42, PR #47) | Outbox Event Router, contrat JSON, clés/headers et absence de republication des anciennes lignes ; 9 nouveaux événements CDC vérifiés. |
| S5.03 (#43, PR #48) | Heartbeat technique, progression WAL, alertes de panne du connecteur et récupération du slot. |
| S5.04 (#44, PR #49) | Bascule, repli et nouvelle bascule : 54 identités, 82 messages Kafka, aucune perte ni double effet logique. |
| S5.05 (#45) | 1 000 nouveaux événements CDC, 12 crashes consumers et 1 crash Connect, réconciliation réussie ; PR à fusionner. |

## Architecture qualifiée

```text
Order simulator → PostgreSQL (orders + trigger + Outbox)
                              │
                              ├─ WAL → Debezium / Kafka Connect ─┐
                              └─ db-producer (repli historique) ─┤
                                                                ↓
                                                           orders-events
                                                      ┌─────────┴─────────┐
                                               processing-consumer   analytics-consumer
                                                     PostgreSQL         ClickHouse
```

En mode CDC seul, le producteur historique est arrêté. Pas de
modification du pipeline GPS dans ce sprint.

## Résultats finaux

- 1 000 nouveaux événements CDC + 12 historiques + 1 sentinelle.
- 1 014 messages Kafka, 1 013 identités et effets dans chaque destination.
- Zéro perte, zéro double effet logique et zéro DLQ.
- 488 tests unitaires, 104 sous-tests et 14 tests PostgreSQL réussis.
- Le tag MVP reste à préserver et à revérifier lors de la clôture Git.

## Écarts et limites acceptés

- Publication CDC INSERT-only pour l'Outbox ; table technique de heartbeat
  dédiée (écart approuvé en S5.03, aucun événement métier supplémentaire).
- Conservation de published et db-producer comme mécanisme de repli,
  désactivé en mode CDC, jusqu'à une bascule effective sur les volumes
  historiques et une décision de retrait. Écart au §6.4 accepté en S5.05.
- L'environnement historique n'a pas été basculé. Les campagnes isolées
  démontrent la reprise et l'idempotence dans les scénarios et la fenêtre
  testés, pas une garantie de disponibilité ou d'exactly-once globale.
- CI de régression existante ; tests CDC intégrés exécutés localement.

## À retenir en entretien

- Outbox transactionnelle : écriture métier et événement atomiques.
- CDC : lecture du WAL plutôt que polling SQL des lignes.
- Slot de réplication et offsets Connect : points de reprise persistants ;
  surveiller le WAL retenu en cas de panne.
- Outbox Event Router : transforme la capture technique en événement
  métier routé, avec clé, identité et payload attendus.
- At-least-once et idempotence : le rejeu est possible, les effets
  logiques restent uniques dans les conditions validées.
- Cutover : chevauchement contrôlé, réconciliation, arrêt de l'ancien
  chemin ; rollback sans reset arbitraire du slot ou des offsets.

## Documentation

[S5.01](S5.01-cdc-infrastructure-qualification.md) ·
[S5.02](S5.02-outbox-event-router.md) ·
[S5.03](S5.03-cdc-monitoring-heartbeat.md) ·
[S5.04](S5.04-cdc-cutover-runbook.md) ·
[S5.05](S5.05-cdc-crash-tests-acceptance.md) ·
[Evidence S5.05](evidence/s505-validation.log)
