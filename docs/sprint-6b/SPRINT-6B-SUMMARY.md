# Sprint 6b — BI

## Objectif

Exploiter les marts ClickHouse via Superset en lecture seule, fournir
des dashboards métier reproductibles et restaurer les configurations BI
sans versionner de secrets.

| Tâche | Résultat |
|---|---|
| S6b.01 (#59, PR #62) | Superset 6.1.0 et driver clickhouse-connect 1.14.0, cinq datasets, 14 métriques, SQL Lab et restrictions lecture seule. |
| S6b.02 (#60, PR #63) | Deux dashboards publiés, huit visualisations, contrôle API et visuel, provisionnement idempotent, 512 tests unitaires et 14 PostgreSQL. |
| S6b.03 (#61) | Export ZIP natif, import neuf avec secrets différents, vérification des dépendances et des huit résultats, réimport non destructif refusé. 517 tests unitaires côté assistant ; régressions Windows avant commit. |

## Architecture BI

```text
Kafka -> analytics-consumer -> ClickHouse raw
                                   |
                         jobs analytiques -> marts / vues KPI
                                                |
                                     fleet_bi (SELECT uniquement)
                                                |
                                        Apache Superset
                                     /                   \\
                         Delivery Performance       Fleet & Data Quality

Superset metadata -> export ZIP sans secret -> nouvelle instance Superset
                                                + secret BI cible
```

PostgreSQL conserve la vérité opérationnelle et la base de métadonnées
Superset dédiée. Les dashboards ne lisent ni raw, ni staging, ni les
topics Kafka. Le ZIP est un export de configurations et non un backup
des données. La V1 et son tag MVP restent intacts.

## Qualification

S6b.01, S6b.02 et S6b.03 réussies sur projets Docker jetables.
KPI fixture : trois commandes, deux livrées, 50 % à temps, 60 minutes,
140,40 MAD bruts ; deux zones ; deux livreurs émetteurs récents, trois
flags GPS, deux épisodes d'alerte. Les valeurs sont réinterrogées après
restauration. Le test S6b.02 a vérifié les deux dashboards à l'écran.

## Points à retenir Data Engineering

- Séparer les marts gouvernés, les métriques BI et leur présentation.
- Utiliser un compte lecture seule à privilèges minimaux.
- Gérer les métadonnées comme des actifs versionnés, sans secrets.
- Tester la restauration réelle, pas seulement la création d'un export.
- Vérifier les mesures métier après migration, ainsi que les permissions.

## Limites

Pas de monitoring Kafka dans Superset, pas de lecture directe du raw.
Les KPI globaux ne portent pas de dimensions date/zone (pas de filtres
globaux trompeurs). Les flags GPS peuvent se recouvrir. Le ZIP n'est pas
une sauvegarde complète des utilisateurs, rôles et données.
Les données historiques de production ne sont pas modifiées ; la
démonstration avec des volumes représentatifs est distincte des fixtures.

## Prochaine étape

Fusionner S6b.03 et fermer le milestone #7 après vérification de la CI.
Poursuivre les tâches restantes du cahier V2.4 ; préparer ensuite la
démonstration de portfolio avec des flux simulés réalistes.
