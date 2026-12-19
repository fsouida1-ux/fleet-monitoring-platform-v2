# Sprint 4 — Bilan consolidé : ClickHouse

19 décembre 2026 — cahier V2.4 §14–15. Acceptation locale achevée ;
CI de livraison, fusion et fermeture du milestone à confirmer.

## 1. Livraisons

| Tâche | Réalisation | Validation | Git |
|---|---|---|---|
| [S4.01](S4.01-clickhouse-infrastructure-storage.md) | ClickHouse 26.8.68.13, client 1.14.0, stockage raw et accès séparés | Déduplication, UTC ms, EXCHANGE TABLES, persistance, rétention et rôles | #31 fermée, PR #36 fusionnée, c796910 |
| [S4.02](S4.02-analytics-consumer.md) | Consumer analytique indépendant, lots bornés, commits après ACK durable | Rejeu, DLQ analytics, compatibilité V1/V2, groupes indépendants | #32 fermée, PR #37 fusionnée, ec364d5 |
| [S4.03](S4.03-synchronization-marts.md) | Synchronisation PostgreSQL, dimensions, staging et publication atomique des marts, ordonnanceur | Quatre campagnes sync/dimensions/marts/jobs réussies | #33 fermée, PR #38 fusionnée, 5e9603f |
| [S4.04](S4.04-superset-qualification.md) | Superset 6.1.0 profil BI optionnel, métadonnées distinctes, compte BI lecture seule | SQL Lab et graphique de qualification : CANCELLED=1, DELIVERED=2 | #34 fermée, PR #39 fusionnée, 58d1f51 |
| [S4.05](S4.05-analytics-crash-acceptance.md) | Crash tests et rapprochement | Six SIGKILL, panne ClickHouse, 1000 nouveaux événements sans perte | #35 à clôturer |

## 2. Architecture obtenue

PostgreSQL demeure la source opérationnelle des commandes, publiée
par trigger Outbox et db-producer. Le flux GPS utilise le publisher
Kafka. Les deux groupes indépendants consomment orders-events et
gps-events. Le consumer opérationnel applique les effets PostgreSQL ;
le consumer analytique écrit les événements validés en lots synchrones
dans ClickHouse raw. Les autres données opérationnelles sont
synchronisées par jobs ; les dimensions et marts sont publiés via
staging privé et échange atomique de tables. Superset lit les marts avec
un compte dédié, sans modifier le reporting MVP.

## 3. Critères de sortie

- Stockage analytique, déduplication logique et persistance : validés.
- Ingestion analytique indépendante : validée ; les erreurs permanentes
  utilisent la DLQ analytics, les pannes conservent les offsets.
- Synchronisation, staging protégé et publication : validés sur les
  périmètres S4.03.
- Qualification BI : connexion, SQL Lab et graphique préliminaire validés.
- Crash tests avant/après écriture : trois répétitions chacun,
  1 000 événements V2 + 12 historiques, zéro perte et zéro doublon
  logique, lag final nul. Panne réelle ClickHouse : reprise réussie.
- Régression : 458 tests locaux, 104 sous-tests, 218 avertissements
  connus. CI finale et tag MVP à confirmer.

## 4. Limites et suite

La campagne démontrée est locale et mono-nœud. Elle ne prouve ni la
haute disponibilité, ni une garantie exactly-once physique, ni la
performance à volume de production. Les marts et KPI complets, le
watermark métier et les dashboards définitifs sont reportés aux Sprints
6a et 6b ; Superset reste un profil optionnel hors qualification.
Debezium et Kafka Connect ne sont pas encore déployés : le chemin actif
est db-producer. Les tests de reprise et de bascule CDC sont à refaire
dans le cadre du Sprint 5, conformément au cahier.

Après fusion, vérifier main et sa CI, le tag v1.0-mvp local/distant,
la fermeture des cinq vraies issues et zéro élément ouvert du milestone
4 avant clôture. Le nombre d'éléments fermés peut inclure des PR.

Conformément au §14.1, faire valider le choix de la prochaine étape :
Sprint 5 (CDC) dans l'ordre normal, ou séquence accélérée Sprints 6a/6b
avant le Sprint 5. Aucun sprint ultérieur n'est déclaré réalisé ici.
