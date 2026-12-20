# S6b.02 — Business Dashboards

Issue #60. Cahier des charges V2.4 §11 et §14.

## Objectif et périmètre

Publier deux dashboards Superset, huit visualisations, sur les cinq
datasets physiques qualifiés en S6b.01. Les vues ClickHouse marts
restent la source unique des KPI : pas de SQL métier dupliqué dans les
graphiques, pas d'accès raw/staging depuis la BI et pas de monitoring Kafka/DLQ.
Aucune modification du pipeline opérationnel, CDC ou des migrations.

## Dashboards

| Dashboard | Visualisation | Dataset / métriques |
|---|---|---|
| Delivery Performance | Order volume (tableau) | v_delivery_kpi : orders, delivered |
| Delivery Performance | On-time delivery rate | v_delivery_kpi : on_time_rate |
| Delivery Performance | Average delivery time (min) | v_delivery_kpi : avg_delivery_minutes |
| Delivery Performance | Gross ordered amount (MAD) | v_delivery_kpi : gross_amount_mad |
| Delivery Performance | Delivery performance by zone (tableau) | v_delivery_analytics : zone_name, orders, delivered, late_deliveries, avg_delivery_minutes |
| Fleet & Data Quality | Recent emitting drivers | v_gps_kpi : recent_emitting_drivers |
| Fleet & Data Quality | GPS quality flags (barres) | v_gps_quality_kpi : dq_flag_value, flagged_events |
| Fleet & Data Quality | Alert episodes by type (barres) | v_alert_kpi : alert_type, alert_episodes |

Les quatre KPI globaux de livraison ne sont pas filtrés par date/zone :
la vue globale ne porte pas ces dimensions. Les tableaux détaillés
offrent tri et recherche par zone ; le plafond de requête est de 1000 lignes.
Les livreurs récents correspondent à une fenêtre glissante de cinq minutes
(exclusion GPS_JUMP) ; le dashboard doit être rafraîchi pour actualiser
cette valeur. Les flags GPS peuvent se recouvrir (ne pas les sommer comme
un nombre de positions uniques). Les alertes comptent les épisodes,
non les transitions. Les durées sont des minutes et le montant est brut en MAD.
Les valeurs inconnues restent NULL dans les requêtes, pas zéro.

## Provisionnement

Les identifiants de métadonnées sont alloués par Superset ; les UUID
déterministes et slugs permettent de repérer les actifs gérés. Le script
utilise les API REST authentifiées et réutilise le provisionnement
S6b.01. Il enregistre form_data, query_context et le layout v2.
Les graphiques utilisent les métriques nommées des datasets existants.
Un second passage conserve les identifiants et vérifie les configurations.
Une collision incompatible est refusée plutôt qu'écrasée ; les actifs
non gérés ne sont pas supprimés. Le provisionnement n'est pas une
transaction globale : exécuter séquentiellement et relancer après
diagnostic d'une erreur partielle. Une modification manuelle du layout
ou des paramètres peut être refusée au prochain provisionnement.

Sur le projet local voulu avec les secrets BI privés déjà configurés :

```powershell
docker compose --profile core --profile analytics --profile bi up -d --build superset
# Apres verification de la sante de Superset :
docker compose --profile core --profile analytics --profile bi run --rm --no-deps -T --entrypoint python superset-init /opt/fleet-bi/provision_dashboards.py
```

Ouvrir les dashboards avec le compte Superset local :

- http://127.0.0.1:8088/superset/dashboard/fleet-delivery-performance/
- http://127.0.0.1:8088/superset/dashboard/fleet-data-quality/

Adapter le port si SUPERSET_PORT est différent. Le provisionnement ne
change pas les données source et ne lance pas de simulation. Il est séparé
du démarrage. Aucun secret dans les fichiers versionnés.

## Fichiers

- services/superset/src/dashboard_contract.py : contrat des huit graphiques,
  formats, requêtes et disposition des deux dashboards.
- services/superset/src/provision_dashboards.py : création/vérification
  REST, UUID déterministes, liaisons datasets/charts/dashboards et publication.
- tools/superset/s6b02_acceptance.py : test API des requêtes des graphiques
  persistés, contrôle des données, layout et idempotence.
- tools/superset/s6b02.compose.override.yml : montage de la sonde et
  identifiants jetables pour la fixture.
- scripts/test-s6b02-business-dashboards.ps1 : projet Docker isolé,
  test API, contrôle du navigateur par l'utilisateur et nettoyage.
- tests/unit/test_s6b02_dashboards.py : quatre tests purs de contrat,
  formats, cohérence des layouts et refus des doublons.

## Qualification — 20 décembre 2026

```powershell
.\scripts\test-s6b02-business-dashboards.ps1
python -m pytest tests/unit -q
.\scripts\test-postgres-ci.ps1
```

Le test API vérifie deux dashboards publiés, huit graphiques liés, les
identifiants stables après reprovisionnement, les NULL en absence de
données et les valeurs de la fixture via les contextes de requête persistés.
Le test ne publie rien sur les volumes habituels ; les données de test
sont supprimées à la fin. Il demande une confirmation du rendu réel.

L'utilisateur a montré les deux dashboards et confirmé
S6b.02 BUSINESS DASHBOARDS PASSED après correction de la hauteur de
la première rangée de Delivery Performance (18 à 28 unités).
Les cinq visualisations livraison et les trois visuels flotte sont
lisibles ; aucun message d'erreur visible. Les graduations de l'axe
Count pour le faible nombre d'événements peuvent afficher des entiers
répétés : les valeurs des barres restent exactes.

| Contrôle visuel | Observé |
|---|---|
| Commandes / livrées | 3 / 2 |
| Taux à temps | 50 % |
| Durée moyenne | 60 min |
| Montant brut | 140,40 MAD |
| Nord | 2 commandes, 1 livrée, 1 retard, 90 min |
| Centre | 1 commande, 1 livrée, 0 retard, 30 min |
| Livreurs émetteurs récents | 2 |
| Flags GPS | LATE_EVENT, GPS_JUMP, ANOMALOUS_SPEED : 1 chacun |
| Alertes | DRIVER_INACTIVE et ANOMALOUS_SPEED : 1 épisode chacune |

Tests unitaires exécutés dans l'environnement assistant après correction :
512 réussis et 104 sous-tests. Sur Windows : 512 tests unitaires, 104 sous-tests et 14 tests PostgreSQL
réussis ; régression des migrations réussie.
Voir [preuves](evidence/s6b02-validation.log).

## Entretien PFE

Les dashboards doivent rester cohérents avec les marts et être reproductibles.
J'ai séparé les calculs métier SQL des métadonnées de visualisation Superset,
provisionnées par API avec des identités stables. Les tests interrogent les
graphiques enregistrés et comparent leurs valeurs à une fixture déterministe ;
une collision de métadonnées est refusée. Le contrôle visuel complète
le test API mais ne remplace pas un test de restauration.

## Suite

S6b.03 : export/import des actifs BI, restauration sur des métadonnées
propres, contrôle des secrets et acceptation finale du Sprint 6b.
Pas d'export qualifié dans cette tâche.
