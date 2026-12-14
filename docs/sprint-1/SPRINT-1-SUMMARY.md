# Sprint 1 — Bilan consolidé de stabilisation

Date : 14 décembre 2026. Référence : cahier des charges V2.4, §12–15, §18–19 et annexe A.
Statut : validation technique des cinq tâches et smoke test nominal final réalisés ; clôture GitHub et écarts ci-dessous encore ouverts.

## 1. Travaux réalisés

| Tâche | Modification essentielle | Preuve de validation | Livraison |
|---|---|---|---|
| [S1.01](S1.01-postgres-outbox.md) | Trigger Outbox canonique, initialisation SQL corrigée | 10 assertions SQL, 13 tests Python historiques ; 12 événements commandes générés et traités, lag 0 | PR #6 fusionnée |
| [S1.02](S1.02-docker-config.md) | Docker, healthchecks, kafka-init, versions figées, configuration, persistance et arrêt coopératif | 77 tests unitaires, build des 5 services, démarrage nominal de la stack, persistance Kafka après recréation de test, arrêt propre | PR #7 fusionnée |
| [S1.03](S1.03-db-migrations.md) | Migration 012 : 14 dates TIMESTAMPTZ, Outbox UUID, event_seq, assigned_at ; adaptation DB Producer | Base neuve et fixture V1, sauvegarde/restauration, 2 tests producer ; 14 messages pour 13 événements logiques, lag 0 | PR #8 fusionnée |
| [S1.04](S1.04-event-validation.md) | Validation stricte GPS/commandes V1, nettoyage UTC, quarantaine JSONB et contrôle des offsets | 132 tests unitaires ciblés + 5 intégration ; 137 réussis | PR #9 fusionnée ; issue #4 fermée |
| [S1.05](S1.05-ci-tests.md) | GitHub Actions et script de régression PostgreSQL isolé | 199 unitaires + 6 intégration, 10 assertions Outbox et contrôles migration, local et CI ; run vert en 54 s | Commit 566e78c ; PR à créer |

Les chiffres des tâches historiques se recouvrent ; le total actuel est de 205 tests Python par exécution, et non la somme de toutes les lignes. Les scénarios Kafka et sauvegarde/restauration des tâches précédentes ne sont pas des résultats de la CI S1.05.

## 2. Architecture réellement livrée

- Commandes : simulateur → PostgreSQL (trigger Outbox) → DB Producer par polling → Kafka → Processing Consumer.
- GPS : simulateur → Kafka → Processing Consumer → PostgreSQL (positions, alertes, processed_events et quarantaine).
- Reporting : PostgreSQL → Metrics Aggregator → vues SQL → Metabase.

Le tag `v1.0-mvp` conserve le MVP historique. Le schéma PostgreSQL V2 est préparé, mais les contrats et statuts restent compatibles V1. Debezium, ClickHouse, Superset, DLQ et séparation des consumers ne sont pas encore livrés.

## 3. Checklist de sortie (§14, §18, §19 et annexe A)

| Exigence | État et preuve |
|---|---|
| Tag historique et démarrage MVP | Tag local/distant identique à l'audit ; démarrage de la stack stabilisée documenté en S1.02 et smoke test final S1.05 réussi. Dernier contrôle local du tag après le smoke test. |
| Trigger unique et atomicité | Validés par S1.01 puis S1.05, y compris échec Outbox volontaire et rollback. |
| Migration Outbox et adaptation DB Producer | Validées S1.03 ; schéma et conservation fixture retestés S1.05. |
| Migration TIMESTAMPTZ avec fuseau historique | UTC confirmé pour le serveur historique ; migration de fixture réussie. Une ancienne surcharge par session ne peut être exclue. |
| driver_id et assigned_at | driver_id existant conservé, assigned_at reconstruit ; tests migration verts. |
| Dockerfiles, dépendances, healthchecks, kafka-init | Validés S1.02, config Compose et démarrage PostgreSQL rejoués S1.05 ; build des cinq services et démarrage nominal de la stack finale confirmés par le smoke test. |
| Validation Python stricte | Validée S1.04 et réexécutée S1.05. Contrats complets V2 au Sprint 2. |
| Paramètres et secrets | .env.example versionné, .env ignoré/non suivi à l'audit ; token masqué dans le run. Pas de preuve d'un scan exhaustif historique ni d'un éventuel renouvellement de secrets antérieurement exposés. |
| Versions et lockfiles | Matrice S1.02 ; tags/digests et versions Python verrouillées ; pip check vert. |
| CI minimale et non-régression MVP | Run push [49382367018](https://github.com/fsouida1-ux/fleet-monitoring-platform-v2/actions/runs/49382367018) vert ; PR et run PR à confirmer. |
| Migrations et repli | Base neuve, fixture et sauvegarde/restauration validées ; rollback opérationnel complet avec écritures/Kafka non démontré. |
| Documentation et code relu/versionné | Rapports S1.01–S1.05 et README ; commit documentaire et PR restent à effectuer. |

## 4. Écarts, limites et vérifications restantes

- Profils Compose : le fichier audité ne déclare pas `profiles: core` ni `tools` malgré l'organisation cible du §12. L'annexe A et le critère de sortie Sprint 1 ne les citent pas explicitement ; décider du moment de mise en conformité, sans prétendre qu'ils existent. Les commandes S1.04 avec `--profile core` ne prouvent pas une déclaration de profil. L'introduction des autres profils accompagne les composants futurs.
- Smoke test final isolé du 14/12/2026 : cinq services Python construits et démarrés, PostgreSQL/Kafka healthy, kafka-init code 0 ; 58 événements commandes traités et 155 positions GPS, lag 0 sur les six partitions au relevé ; agrégations produites. Cinq événements Outbox encore en attente au relevé SQL ; pas de preuve de vidage final ni de réconciliation exhaustive. Les cinq services Python ont quitté avec le code 0, Kafka/Kafbat avec 137 (cause non établie), Metabase avec 143. Les interfaces BI/UI ne sont pas testées. Ressources du projet temporaire nettoyées, tag local inchangé. Voir [S1.05](S1.05-ci-tests.md) pour les preuves et limites.
- L'ancien volume PostgreSQL incomplet et les journaux Kafka historiques hors volume ne sont pas migrés/réparés ; les ressources historiques sont conservées. Une migration réelle nécessite une sauvegarde et une validation sur copie. Le tag préservé ne prouve pas à lui seul que le défaut d'initialisation V1 est corrigé dans le tag.
- Les tests portent sur les scénarios livrés, pas sur les 1 000 événements, la DLQ, les pannes d'infrastructure ni les garanties CDC. La garantie de rejeu GPS valide est au moins une fois avec déduplication transactionnelle dans les cas testés ; pas d'exactly-once global. La quarantaine V1 n'est pas dédupliquée au rejeu et ne conserve pas toujours les octets exacts.
- Les seuils MVP et contrats historiques sont conservés volontairement en attendant les tâches métier. Les nouveaux statuts, transitions interdites, référentiels et générateur reproductible relèvent du Sprint 2 ; client Kafka, retries, DLQ, alertes et crash tests avancés du Sprint 3.
- Les actions GitHub fonctionnent sous Node 24 avec avertissement de dépréciation Node 20 ; entretien du workflow à prévoir. La configuration de la protection de main n'est pas vérifiée. La documentation complète de la machine de référence (CPU, RAM, disque) reste à confirmer (§12.1).

## 5. Clôture

Avant de fermer l'issue #5 : vérifier le tag distant et local, revoir les écarts ci-dessus, intégrer la documentation, créer la PR vers main, vérifier les checks, fusionner puis vérifier main et la fermeture de l'issue. Conserver les preuves des runs. Ne pas écraser le tag V1 ni supprimer les volumes historiques.

Prochaine étape après clôture : Sprint 2, sources et contrats (dans l'ordre du backlog et du §14). Aucun composant analytique ou CDC ajouté en avance.
