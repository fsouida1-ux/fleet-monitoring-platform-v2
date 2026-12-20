# S6b.01 — Superset Configuration & Datasets

Issue #59. Cahier V2.4 §11, §12.2, §14, §17.
Objectif : confirmer la version candidate du Sprint 4 et préparer les
datasets BI sur les vues métier qualifiées au Sprint 6a.

## Versions et architecture

| Composant | Version confirmée |
|---|---|
| Apache Superset | 6.1.0, digest qualifié S4.04 |
| clickhouse-connect | 1.14.0 |
| SQLAlchemy | 1.4.54 |
| psycopg2-binary | 2.9.13 |
| PostgreSQL | 16.15 |
| ClickHouse | 26.8.68.13 |

L'image Superset et ses 161 contraintes de dépendances restent inchangées.
Pas de Redis/Celery ni nouvelle migration. Le profil optionnel bi conserve
les métadonnées dans superset_meta (rôle fleet_superset) et utilise la
connexion Fleet ClickHouse, fleet_bi, clickhouse:8123/marts. Le rôle BI est
limité à SELECT sur marts ; DML, CTAS, CVAS, upload et async sont désactivés
dans la connexion Superset. Le secret de connexion ClickHouse est transmis
au conteneur one-shot superset-init par le .env privé, pas au serveur web
comme nouvelle variable. La connexion enregistre le secret dans les
métadonnées Superset protégées par SECRET_KEY ; aucun secret dans Git.

## Datasets et métriques

| Dataset physique | Grain et métriques explicites |
|---|---|
| marts.v_delivery_kpi | Une ligne globale ; MAX(orders), MAX(delivered), MAX(on_time_rate), MAX(avg_delivery_minutes), MAX(gross_amount_mad), MAX(net_amount_mad), MAX(cancelled). |
| marts.v_delivery_analytics | Une ligne par commande ; COUNT(*), SUM(is_delivered), SUM(is_late), avgOrNull(delivery_minutes), regroupements zone/driver. |
| marts.v_gps_kpi | Une ligne ; MAX(recent_emitting_drivers), cinq dernières minutes. |
| marts.v_gps_quality_kpi | Une ligne par flag ; SUM(flagged_events). Plusieurs flags possibles par observation. |
| marts.v_alert_kpi | Une ligne par type et statut ; SUM(alert_episodes). |

Les 14 métriques nommées réutilisent les vues et les flags S6a. Les
agrégations MAX sur les KPI globaux évitent COUNT(*) sur une ligne
agrégée et préservent NULL. Les montants sont en MAD, les durées en minutes,
les fractions sont formatées en pourcentages. Les KPI globaux ne sont pas
filtrables rétroactivement par zone/date : seuls les faits détaillés
disposent de ces dimensions. Pas de redéfinition du contrat métier.

## Provisionnement reproductible

`dataset_contract.py` définit les noms, colonnes requises, expressions,
formats et libellés. `provision_datasets.py` utilise l'API REST locale
Superset (connexion, datasets physiques, métriques, SQL Lab) et une session
authentifiée avec jeton CSRF. La connexion existante est vérifiée par
une requête SQL Lab currentUser/currentDatabase et les options read-only.
Les datasets existants sont repérés par base, schéma et nom : création
si absent, ajout des métriques manquantes, conservation des IDs et des
métriques personnalisées. Une collision d'expression ou un dataset virtuel
incompatible échoue sans écrasement. Les cinq datasets ont été reprovisionnés
deux fois avec les mêmes IDs. L'opération ne constitue pas une transaction
globale : exécuter une seule fois à la fois ; en cas de succès partiel,
relancer après diagnostic. Pas de mot de passe ni de token dans les logs.

Activation sur le projet local voulu, depuis la racine du dépôt avec les
secrets du .env existant renseignés (voir S4.04, conserver les valeurs
existantes) :

```powershell
docker compose --profile core --profile analytics --profile bi up -d --build superset
docker compose --profile core --profile analytics --profile bi ps -a
# Attendre la sante de Superset, puis provisionner:
docker compose --profile core --profile analytics --profile bi run --rm --no-deps -T --entrypoint python superset-init /opt/fleet-bi/provision_datasets.py
```

Ouvrir http://127.0.0.1:8088, se connecter avec le compte administrateur
local puis consulter Datasets et SQL Lab. Cette opération est séparée
du démarrage, ne crée pas de charts, ne change pas les mots de passe
existants et ne modifie pas les données source. Le test d'acceptation
est jetable et ne crée pas ces datasets sur les volumes habituels.
Aucun port public supplémentaire. Les secrets ne doivent pas être
partagés dans les captures ni dans les exports futurs.

## Fichiers

- docker-compose.yml : variable CLICKHOUSE_BI_PASSWORD pour superset-init.
- services/superset/src/dataset_contract.py : cinq datasets et 14 métriques.
- services/superset/src/provision_datasets.py : provisionnement et vérification.
- tools/superset/s6b01_acceptance.py : API réelle, SQL Lab, permissions et fixture.
- tools/superset/s6b01.compose.override.yml : sonde et secret sync jetables.
- scripts/test-s6b01-superset-datasets.ps1 : lancement, santé, qualification, nettoyage.
- tests/unit/test_s6b01_superset_datasets.py : quatre tests purs de contrat et idempotence.

## Qualification — 20 décembre 2026

```powershell
.\scripts\test-s6b01-superset-datasets.ps1
python -m pytest tests/unit -q
.\scripts\test-postgres-ci.ps1
```

Acceptation réelle fournie par l'utilisateur : versions, accès raw et
staging refusés, écriture mart refusée, identité fleet_bi, cinq datasets
et 14 métriques persistés, reprovisionnement avec IDs stables et KPI
vides NULL. Résultats SQL Lab : trois commandes, deux livrées, 50 % à
l'heure, 60 minutes, brut 140,40 MAD/net 130,35 MAD, deux récents,
trois flags et deux épisodes. Nettoyage down 9/9. Les tests utilisent
des faits fictifs publiés directement, sans reprendre les campagnes
CDC/Kafka qualifiées précédemment.

508 unitaires et 104 subtests confirmés dans l'environnement assistant ;
14 tests PostgreSQL et vérifications de régression/migrations réussis
sur le PC utilisateur. Le journal Windows fourni ne contenait pas la
sortie unitaire ; le contrôle est répété avant commit et par CI existante.
Aucune modification du workflow. Voir
[evidence](evidence/s6b01-validation.log).

## Limites et suite

Configuration locale, requêtes synchrones et cache mémoire, pas de
déploiement distribué. Les requêtes SQL Lab ont été vérifiées mais pas
encore les graphiques, filtres ou rendu de dashboards définitifs ; S6b.02
traitera ces éléments. Export/import reproductible sans secrets lors
de S6b.03. Aucun test de charge ni modification du CDC.

En entretien : les datasets sont des métadonnées BI réutilisables
connectées aux vues métier, pas des copies de données. Le compte
lecture seule protège les sources ; les agrégations respectent le
grain. La création répétée conserve les identités des datasets et
permet de reconstruire la configuration à partir du dépôt.
