# Sprint 2 — Bilan consolidé : sources et contrats

Date : 15 décembre 2026. Référence : cahier des charges V2.4 §4, §7.1, §12, §14, §15.1, §19. Statut : validation technique locale achevée ; livraison S2.04 et clôture GitHub à confirmer.

## 1. Livraisons

| Tâche | Travail principal | Preuve | État Git |
|---|---|---|---|
| [S2.01](S2.01-database-infrastructure.md) | Migration 013 : référentiels, enrichissement, profils Docker | 199 unitaires, 6 intégration ; migration et restauration, smoke isolé | Issue #11 fermée, PR #15 fusionnée, main 7f941cc |
| [S2.02](S2.02-orders-pipeline.md) | Migration 014 : statuts, séquence, contrat et historique transactionnel | 241 unitaires, 7 intégration ; 36/36 événements commandes réconciliés | Issue #12 fermée, PR #16 fusionnée, main 100ba95 |
| [S2.03](S2.03-gps-pipeline.md) | Migration 015 : GPS V2, plausibilité, historique et current | 276 unitaires, 8 intégration ; diagnostic 83 messages = 78 acceptés + 3 rejets attendus + 2 doublons | Issue #13 fermée, PR #17 fusionnée, main b20d415 ; CI main 49604024722 verte |
| [S2.04](S2.04-simulation-acceptance.md) | Historique, fault-injector, test de bout en bout | 287 unitaires + 9 intégration avant correctif, 12 ciblés après correctif ; smoke final réussi | Issue #14 ; PR et CI à confirmer |

Les résultats historiques se recouvrent. Le total initial Sprint 1 était 205 tests Python ; 296 ont réussi dans la dernière suite locale complète avant correctif. Après ajout d'un test de non-régression, 297 sont attendus en CI (288 unitaires + 9 intégration), soit +92 par rapport à Sprint 1. Ce total n'a pas encore été exécuté en une seule suite sur le code final.

## 2. Architecture livrée

Commandes : simulateur temps réel ou historique → PostgreSQL → trigger (validation des transitions, event_seq, UUID, Outbox atomique) → DB Producer par polling → Kafka → consumer opérationnel → historique et déduplication. Le consumer ne réécrit pas la table source orders.

GPS : générateur pur et publisher dans un seul service temps réel ; outil historique réutilisant ces modules → Kafka (driver_id comme clé) → validation et plausibilité → transaction de déduplication, historique et position courante éventuelle. Les positions tardives plausibles sont historisées sans régression de current. Les livreurs inconnus sont acceptés et signalés. Les rejets restent dans la quarantaine PostgreSQL à ce stade.

Profil core : 8 services ; tools : Kafbat, Metabase, historical-generator, fault-injector. Les deux derniers sont ponctuels et nécessitent --apply pour écrire. PostgreSQL reste la base opérationnelle ; ClickHouse, Superset et CDC ne sont pas introduits en avance.

## 3. Critères de sortie et traçabilité

| Exigence | Preuve / statut |
|---|---|
| Enrichissement et référentiels (§4.1) | 013, 014 ; anciennes informations inconnues conservées NULL ; nouvelles commandes strictes. Tests SQL et intégration verts. |
| Transitions et event_seq (§4.1, §4.5–4.6) | 014, test_orders_v2.sql, test_order_history_v2.py ; transition interdite refusée ; séquences continues dans les smokes. |
| Compatibilité V1 | Historique Outbox et identités préservés, statuts migrés, legacy_order explicite ; aucune fausse republication. Migration/restauration sur fixtures, pas sur volume réel. |
| Contrat GPS et plausibilité (§4.2–4.4, §7.1) | 015, test_gps_v2.py, test_gps_current_v2.py ; injection contrôlée S2.03 avec retard, doublon, saut, vitesse et schéma invalide. |
| Reproductibilité (§4.3, §14) | S2.04 : graine, période et débit ; plans déterministes à paramètres/références identiques ; deux générations avec 41 à l'heure, 14 tardives, 5 annulées. UUID Outbox et dates techniques réelles non déterministes. |
| Rejeu (§4.3, §15.1) | 20 republications de cinq événements originaux ; octets clé/payload contrôlés dans l'ordre prévu, lag nul ; sept tables inchangées selon leurs empreintes. |
| Réconciliation opérationnelle | Smoke S2.04 : 60 commandes historiques et 72 GPS, 378 événements logiques ; après temps réel, 321 Outbox/historique, 150 GPS, 471 événements traités ; zéro écart et rejet. |
| Démarrage, migrations, repli (§12) | 10 assertions Outbox ; SQL et intégration verts, sauvegardes/restaurations pré-013/014/015 sur bases jetables ; arrêt propre des cinq services Python. |
| CI et tag MVP (§14) | CI S2.01–S2.03 vertes ; tag local vérifié après S2.03 ; CI S2.04 et vérification finale du tag local/distant encore nécessaires. |

## 4. Limites et suites

- Les anciens volumes ne sont ni supprimés ni migrés en production. Restaurations validées sur fixtures ; sauvegarde et test sur copie nécessaires avant migration réelle.
- Quatre rejets GPS supplémentaires au premier smoke S2.03 non expliqués ; pas de reproduction au diagnostic ni au smoke S2.04 sans fautes. L'attente de l'instant métier avant publication est une prévention et non une preuve causale.
- Les données historiques sont fictives ; pas de corrélation exacte des trajets GPS aux commandes. Les livreurs historiques dédiés ne sont pas tous émetteurs en temps réel. La génération interrompue n'a pas de reprise automatique globale.
- Déduplication transactionnelle vérifiée sur les scénarios testés ; pas de garantie exactly-once globale. Rejeu de messages déjà traités, pas de crash réel. Les alertes et métriques ne sont pas incluses dans les empreintes de rejeu S2.04. La quarantaine actuelle n'est pas une DLQ Kafka.
- Sprint 3 : qualification du client Kafka, classification des erreurs, retries/backoff, offsets, DLQ, séparation des consumers, alertes opérationnelles et épisodes, crash tests selon §14 et §15. ClickHouse, CDC et BI restent aux sprints prévus. Aucun benchmark de charge ni validation de KPI analytiques à ce stade.
- CI inchangée : push et pull_request vers main ; tests Python et PostgreSQL via scripts/test-postgres-ci.ps1. Smoke Kafka manuel versionné : scripts/test-s204-smoke.ps1. Les avertissements de dépréciation du client restent à suivre lors de sa qualification.

## 5. Clôture GitHub

Intégrer les rapports, vérifier le diff et le tag v1.0-mvp local/distant (objet annoté 19b33514cd12e9fc79de18748bdcc9c66a76ccb0, commit 60adcfc622d7f0dfc6b79e4d98a5bedf043fadad), créer la PR S2.04 avec Closes #14 et milestone Sprint 2, vérifier les checks, fusionner, synchroniser main, vérifier la CI finale et les issues #11–14, fermer le milestone 2 après confirmation. Ne pas annoncer le Sprint 2 définitivement clos avant ces contrôles.
