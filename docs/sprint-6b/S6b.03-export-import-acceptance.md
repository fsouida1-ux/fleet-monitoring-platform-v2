# S6b.03 — Export, Import & Acceptance

Issue #61. Cahier V2.4 §11 (export/import versionné, sans secrets), §14 et §17.

## Objectif

Rendre les actifs BI transportables indépendamment de la base de métadonnées
Superset et vérifier qu'une restauration sur une nouvelle installation
retrouve les résultats des KPI. L'export ne contient pas les faits ClickHouse,
les comptes locaux, les rôles personnalisés ni les secrets ; il ne remplace
pas une sauvegarde complète de PostgreSQL et ClickHouse.

## Périmètre et sécurité

L'export natif REST de Superset 6.1.0 contient 17 YAML : un manifeste,
une connexion Fleet ClickHouse, cinq datasets, huit graphiques et deux
dashboards. Il est conservé dans `reporting/superset/fleet-dashboards.zip`.
Il ne contient pas de données métier. Le mot de passe ClickHouse est masqué
(XXXXXXXXXX). Le code refuse les chemins dangereux, tailles excessives,
fichiers supplémentaires, identités/dépendances non attendues, URI non
conforme, paramètres moteur non vides et occurrences des secrets connus
dans l'environnement du processus. Un ZIP non conforme n'est pas écrit
par le script d'export.

La qualification exporte uniquement les actifs gérés dans un projet jetable,
sans connexion personnelle ou paramètres additionnels. Le contrôle de
secrets est ciblé sur ce contrat, pas un scanner universel pour un export
Superset quelconque. Aucun secret dans le ZIP versionné, aucun mot de passe
dans une commande Git. La restauration transmet le nouveau mot de passe
BI via le formulaire multipart REST, depuis l'environnement privé.

## Restauration et vérifications

Deux projets Docker indépendants sont démarrés séquentiellement. Le
premier crée les actifs avec le provisionnement S6b.01–02 puis exporte.
Il est supprimé avant le démarrage du second, qui possède des volumes,
des métadonnées, un SECRET_KEY et des mots de passe neufs. L'import natif
crée les actifs à partir du ZIP ; il ne repasse pas par le provisionnement.

Le vérificateur contrôle la connexion, les permissions, les métriques,
les colonnes, les relations UUID/datasets, les paramètres des graphiques
et l'ordre/hauteur/largeur des emplacements. Le query_context dérivé est
régénéré à partir du contrat/formulaire vérifié avec les identifiants
de dataset de la cible ; les dashboards sont publiés si nécessaire.
Cela complète l'import natif, sans recréer les actifs. Un import répété
sur le namespace géré est refusé, sans écrasement. L'archive est déplacée
vers son emplacement versionné seulement après réussite du scénario.

## Fichiers

- services/superset/src/dashboard_bundle.py : validation, export/import,
  vérification et régénération des contextes de requête dérivés.
- tools/superset/s6b03_roundtrip.py : qualification source/cible et fixture.
- tools/superset/s6b03.compose.override.yml : montage répertoire temporaire.
- scripts/test-s6b03-export-import.ps1 : gestion des projets jetables,
  nouveaux secrets, nettoyage et empreinte SHA-256.
- tests/unit/test_s6b03_dashboard_bundle.py : cinq tests de validation
  d'enveloppe, secrets, chemins, actifs inattendus et collision.
- reporting/superset/fleet-dashboards.zip : export natif réellement
  qualifié sur Windows, généré par le test et destiné à Git.

## Rejouer l'acceptation

```powershell
.\scripts\test-s6b03-export-import.ps1
python -m pytest tests/unit -q
.\scripts\test-postgres-ci.ps1
```

Le script refuse d'écraser un ZIP existant. Pour une nouvelle qualification,
déplacer d'abord le ZIP versionné vers un emplacement de sauvegarde
hors dépôt, puis comparer le nouvel export et son empreinte. Ne pas
écraser l'archive de référence sans validation.

## Runbook — restaurer sur une installation BI vierge

Préparer une instance locale disposant des vues marts et du rôle fleet_bi
(S4, S6a), des secrets privés .env et de métadonnées Superset neuves.
Ne pas supprimer les volumes historiques pour cette opération.
Démarrer Superset (profil bi) sur le projet cible, vérifier sa santé.
Depuis la racine du dépôt, monter le dossier des exports dans le
conteneur one-shot. La commande suivante utilise les identifiants du
projet cible et ne doit pas être exécutée sur une installation contenant
déjà les actifs gérés :

```powershell
$env:S6B03_BUNDLE_DIR = "./reporting/superset"
try {
    docker compose -f docker-compose.yml -f tools/superset/s6b03.compose.override.yml --profile core --profile analytics --profile bi run --rm --no-deps -T --entrypoint python superset-init /opt/fleet-bi/dashboard_bundle.py import /bundle/fleet-dashboards.zip
    if ($LASTEXITCODE -ne 0) { throw "Echec import BI" }
}
finally {
    Remove-Item Env:S6B03_BUNDLE_DIR -ErrorAction SilentlyContinue
}
```

L'override ne change pas les services démarrés ; il rend le ZIP accessible
au conteneur d'import. Pour exporter des actifs déjà qualifiés depuis
une instance locale, utiliser la même commande avec `export` et un
nouveau fichier (ne pas écraser le ZIP de référence). Ne pas committer
un export non qualifié. Une erreur d'import doit être diagnostiquée
sans écraser des actifs existants ; l'outil ne force pas de remplacement.

## Résultats

L'utilisateur a confirmé le 20 décembre 2026 :
`S6b.03 EXPORT IMPORT ACCEPTANCE PASSED`.
Ce marqueur est émis après validation des deux projets, contrôle du ZIP,
absence des secrets connus, import, refus du réimport, permissions et
requêtes de tous les huit graphiques restaurés. Les valeurs attendues
sont identiques à S6b.02 : 3 commandes, 2 livrées, 50 %, 60 min,
140,40 MAD bruts, deux zones, 2 livreurs récents, 3 flags et 2 épisodes.
Les NULL des KPI vides sont préservés. Les environnements sont nettoyés.
La sortie intermédiaire et l'empreinte du ZIP ne sont pas fournies ici ;
le fichier est contrôlé et versionné depuis le dépôt Windows.

Tests unitaires exécutés côté assistant : 517 réussis, 104 sous-tests.
Les régressions Windows sont rejouées avant commit (voir preuves).

## Entretien PFE

Le risque est de perdre les configurations BI lors d'un changement
d'environnement. J'ai exporté les actifs Superset via son format natif,
sans mot de passe, puis restauré sur des métadonnées neuves avec un
secret différent. Les relations, permissions et KPI sont contrôlés
automatiquement. Ce ZIP ne sauvegarde ni les données ClickHouse ni
l'ensemble des identités et permissions Superset.

## Limites et prochaine étape

Le rendu visuel a été qualifié en S6b.02 ; S6b.03 vérifie les requêtes
des huit graphiques après import et non une seconde inspection visuelle.
Les deux projets frais ne forcent pas un décalage artificiel des IDs
numériques ; les associations importées sont contrôlées par UUID et
par les IDs effectifs de la cible. Aucune bascule sur volumes historiques
et aucune donnée de démonstration réelle ne sont introduites ici.
Le Sprint 6b est techniquement qualifié ; la fusion et les checks
du dépôt restent à effectuer.
