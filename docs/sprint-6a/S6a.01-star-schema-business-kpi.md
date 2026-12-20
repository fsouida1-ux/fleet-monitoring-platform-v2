# S6a.01 — Star Schema & Business KPI

Issue #51. Cahier V2.4 : §7.2–7.4, §8, §10, §11 et §15.5.

## Périmètre

Le Sprint 4 a déjà introduit les faits physiques et les dimensions, les
vues de dimensions dédupliquées, et la publication atomique par EXCHANGE.
S6a.01 ajoute une couche de lecture BI, sans reconstruction de ces tables :
les vues calculent les indicateurs et résolvent les références à la lecture.
Aucune nouvelle dépendance Python ou modification du pipeline CDC.

## Dictionnaire de données

| Objet | Grain | Identité et attributs principaux |
|---|---|---|
| marts.fact_deliveries | commande | order_id UInt32 ; dernier event_id String, event_seq Nullable(UInt32), status Nullable(String), amount Nullable(Decimal(12,2)), currency Nullable(String), dates Nullable(DateTime64(3,UTC)) |
| marts.fact_alerts | épisode d'alerte | alert_id UUID ; alert_type, status, started_at, resolved_at, duration_seconds Nullable(Float64), entité |
| marts.v_dim_driver | livreur courant | driver_id UInt32, name String, status, vehicle_type |
| marts.v_dim_merchant | marchand courant | merchant_id UInt32, name String |
| marts.v_dim_zone | zone courante | zone_id UInt32, name String |
| marts.dim_date | jour UTC | date Date32, année, mois, jour et jour de semaine |
| marts.v_delivery_analytics | commande | identité et données source, clés résolues *_dim_id UInt32, *_name, rôles de dates, flags et mesures |
| marts.v_alert_analytics | épisode d'alerte | identité, livreur résolu, dates, statut et durée |
| marts.v_delivery_kpi | ensemble des commandes connues | agrégats globaux, sans fenêtre de maturité |
| marts.v_alert_kpi | type et statut | nombres d'épisodes |
| marts.fact_gps | événement GPS | structure existante ; calcul réservé à S6a.02 |

Les faits physiques conservent l'identifiant source. Les vues joignent les
dimensions courantes dédupliquées (FINAL puis filtre is_deleted), sans
jointure interne bloquante. Une référence absente, supprimée ou NULL
est exposée sous la clé 0 et le libellé UNKNOWN_DRIVER, UNKNOWN_MERCHANT
ou UNKNOWN_ZONE. Quand une dimension arrive, la même ligne devient
résolue sans changer son identité. Les dates de création, livraison et
ouverture d'alerte sont des clés Date32 UTC ; une date manquante reste NULL.
Dimensions courantes (SCD1), pas de reconstitution historique SCD2.

## KPI et règles de calcul

| KPI | Formule |
|---|---|
| Commandes | count() du fait au grain order_id ; une identité connue représente une commande créée |
| Livraisons terminées | somme de is_delivered, statut DELIVERED |
| Éligibles | DELIVERED et promised_at et delivered_at non NULL |
| À l'heure | éligible et delivered_at <= promised_at |
| En retard | éligible et delivered_at > promised_at |
| Taux à l'heure | sum(is_on_time) / sum(is_eligible) |
| Délai moyen | moyenne de delivered_at - created_at en minutes (DELIVERED, dates présentes et cohérentes) |
| Taux d'annulation | sum(is_cancelled) / count() |
| Montant commandé simulé | somme des montants MAD connus, annulations incluses |
| Montant net simulé | somme des montants MAD connus, statut connu non CANCELLED |
| Alertes | count() des épisodes par type et statut |

Les taux sont des fractions entre 0 et 1, à formater en pourcentage dans
Superset. Dénominateur nul : NULL. Montant ou durée inconnus : NULL, jamais
un montant fictif. Les anciens événements V1 restent comptés parmi les
identités et peuvent manquer de dates, montant, devise ou statut ; ces
valeurs sont exclues uniquement des calculs qui en ont besoin. Le net
n'inclut pas un statut inconnu. Le nombre de montants et de durées connus
et le nombre de statuts inconnus sont exposés pour contrôler la couverture.
Un montant total sans valeur connue est NULL. Pas de conversion de devises.
Les KPI utilisent les faits connus au moment de la requête, pas une
réconciliation à une date T : cette dernière est réservée à S6a.03.
Ne pas moyenner les taux agrégés : utiliser les flags du grain commande.

## Fichiers et déploiement

- infrastructure/clickhouse/migrations/005_business_kpi.sql : quatre vues
  idempotentes et limitées aux marts, lisibles par fleet_bi (SELECT).
- reporting/analytics/business_kpi.sql : requêtes versionnées globales et
  par zone/livreur.
- tools/simulation/s6a01_kpi_acceptance.py : jeu de référence et assertions
  exécutées avec les comptes analytics, sync et BI existants.
- tools/simulation/s6a01-kpi.compose.override.yml et
  scripts/test-s6a01-business-kpi.ps1 : qualification dans un projet isolé.
- README.md : utilisation.

Le service clickhouse-schema applique les migrations numérotées après
sauvegarde sur une installation existante. 005 ne modifie aucune table
physique, ne purge aucune ligne. Le profil BI reste désactivé jusqu'à 6b.
Les permissions héritées du Sprint 4 n'autorisent ni raw ni staging à BI.

## Acceptation locale

```powershell
.\scripts\test-s6a01-business-kpi.ps1
python -m pytest tests/unit -q
.\scripts\test-postgres-ci.ps1
```

Valeurs attendues et confirmées par le test Docker Desktop du 20 décembre 2026 :
6 commandes, 3 DELIVERED dont 2 éligibles, 1 à l'heure (égalité avec
l'échéance), 1 en retard, taux 50 %, délai moyen 60 minutes, 1 annulation
(1/6), montant brut 280 MAD, net 230 MAD. Trois épisodes d'alerte dont
un résolu en 120 s. Rejouer un événement et une reconstruction ne doit
pas modifier les agrégats. Vérifier le rattachement d'une dimension tardive
puis sa suppression, dates UTC, vues vides et interdiction de raw/staging.

La qualification réelle a réussi dans le projet Docker isolé
`fleet-s6a01-kpi-f2b1dbac28`. Les migrations 003, 004 et 005 ont été
appliquées deux fois. Les KPI ont été vérifiés après deux reconstructions
et après rattachement/suppression de la dimension. Le compte BI ne pouvait
pas lire raw ni staging. Les volumes de test ont été supprimés.

Régressions Windows : 488 tests unitaires et 104 sous-tests réussis,
14 tests PostgreSQL réussis, contrôles des migrations et git diff --check
réussis. Les 218 warnings de dépréciation n'ont pas causé d'échec.
Preuves : [s6a01-validation.log](evidence/s6a01-validation.log).
La CI existante exécute ces régressions, pas le test ClickHouse manuel ;
les checks de PR restent à vérifier. Aucun déploiement sur les volumes
historiques ni test de charge n'a été effectué.

## Entretien

Un modèle en étoile fixe le grain métier avant les agrégations. Les
vues SQL exposent les faits livraisons et alertes et leurs dimensions
courantes sans doubler les lignes. Des références inconnues sont
conservées et résolues après synchronisation. Le jeu de référence
prouve la justesse des KPI et l'idempotence du rejeu, pas la réconciliation
à maturité, qui sera traitée en S6a.03.

Suite : S6a.02, calcul de fact_gps et KPI des livreurs émetteurs récents.
