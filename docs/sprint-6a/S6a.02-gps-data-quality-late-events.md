# S6a.02 — GPS Data Quality & Late Events

Issue #52. Cahier V2.4 : §7.2–7.5, §8.1–8.2, §9, §10 et §15.5.

## Objectif

Compléter le fait GPS au grain d'un événement logique et qualifier la qualité
analytique, les arrivées hors fenêtre et le KPI des livreurs émetteurs récents.
Le consumer opérationnel, les alertes, CDC et les contrats restent inchangés.

## Schéma et calcul

- raw.gps_events FINAL : source canonique, dédupliquée sur la clé physique
  (driver_id, event_time, event_id) ; ces valeurs sont immuables au rejeu.
- marts.fact_gps : même clé et TTL 90 jours ; ReplacingMergeTree(ingest_version).
  La migration 006 ajoute source_ingest_version UInt64 (0 sur une ancienne
  ligne, qui sera recalculée). Le premier identifie la version publiée du
  mart, le second la version canonique de raw. La version de publication
  est strictement supérieure au maximum durable du mart pour permettre
  de changer le verdict d'un événement dont le payload n'a pas changé.
- marts_staging.fact_gps : table privée de candidats, qualifiée avant INSERT.
- marts.v_gps_analytics : lecture FINAL, date UTC, identifiant de référence
  courant, clé 0 et UNKNOWN_DRIVER si référence absente.
- marts.v_gps_kpi : nombre distinct de driver_id avec au moins une position
  valide dans [now UTC - 5 minutes, now UTC], sans GPS_JUMP. Les positions
  rejetées en DLQ ne parviennent pas à raw ; une vitesse élevée plausible,
  une référence inconnue ou un événement tardif plausible ne sont pas exclus.
- marts.v_gps_quality_kpi : répartition des flags, un point pouvant contribuer
  à plusieurs catégories. Les points sans flag ne sont pas des anomalies.

### Règles des flags

| Flag | Critère |
|---|---|
| LATE_EVENT | event_time strictement inférieur au maximum antérieur selon (source_ingest_version, event_id) par livreur |
| GPS_JUMP | distance minimale entre deux points successifs chronologiques > durée × 250/3,6 m/s |
| ANOMALOUS_SPEED | 130 < speed_kmh <= 250 |
| UNKNOWN_DRIVER | dimension courante absente ou supprimée |

Les quatre règles ne sont pas exclusives. La distance utilise Haversine
(R=6 371 000 m), moins les deux rayons de précision (NULL = 0), bornée à zéro.
À timestamps égaux, un déplacement est possible si les rayons se
chevauchent. L'ordre (event_time,event_id) départage les égalités.
Le premier point sans précédent dans la rétention n'est pas classé GPS_JUMP.
Le verdict analytique est basé sur le voisin chronologique, non le dernier
point opérationnel accepté. Différences attendues : elles ne doivent pas
être forcées à coïncider.

## Fenêtres de reconstruction

Les fonctions de gps_marts.py sont indépendantes du scheduler :
- rebuild_recent : fixe une coupure UTC, prépare uniquement les sorties des
  dernières 24 h ; les calculs de fenêtres considèrent l'historique brut
  retenu, y compris le prédécesseur d'un point en bordure.
- rebuild_late_days : prépare un snapshot privé des candidats retenus puis
  compare les anciens points à la table logique publiée. Une absence, une
  version raw différente ou un changement de flags marque le jour UTC
  entier à republier. Ceci couvre aussi le jour du successeur dont le
  voisin change, même lorsqu'il est différent du jour d'arrivée tardive.
  Un jour peut chevaucher la fenêtre récente, il est néanmoins réécrit en entier
  dans les limites du snapshot. Sans changement, aucune publication.
- rebuild_all : reconstruire à la demande l'intégralité de la rétention.

L'état durable du mart (source_ingest_version et flags) sert de checkpoint
par événement : pas de curseur global fragile. Un échec avant publication
n'affecte pas les faits ; un INSERT ambigu/partiellement validé peut être
rejoué, la prochaine exécution détecte les candidats restant à corriger.
Ne pas utiliser count() sans FINAL sur le fait physique. Ce mécanisme assure
l'unicité logique, pas une transaction multi-partitions globale.

Les trois fonctions supposent un seul writer sur le staging partagé.
S6a.04 doit les appeler séquentiellement, sous un verrou commun, avec les
intervalles de 5 minutes et 1 jour. Pas d'automatisation active en S6a.02.
La dimension résolue est exposée à la lecture ; les flags physiques sont
mis à jour au recalcul correspondant. Un événement futur n'est pas publié
avant sa date et les points hors rétention ne sont pas reconstruits.

## Décision et limite

Décision explicite utilisateur (20 décembre 2026, option A) : LATE_EVENT
est calculé sur l'ordre des versions canoniques retenues dans raw FINAL.
Après rejeu Kafka, la première réception peut ne plus être
observable ; un rejeu peut modifier le flag LATE_EVENT. Il ne crée pas un
second point logique. Le KPI des livreurs émetteurs récents n'exclut pas
LATE_EVENT seul. Pas de refonte de l'ingestion pour mémoriser une première
réception immuable. Une mesure de latence historique exacte nécessiterait
un journal d'arrivée dédié. Limite documentée, pas de garantie de première
arrivée.

Le calcul utilise des fenêtres SQL sur les 90 jours retenus pour obtenir
le contexte chronologique et d'ingestion ; la publication récente est
bornée à 24 h. Le snapshot quotidien peut scanner/stager la rétention
entière : optimisation incrémentale/charge à qualifier si le débit réel
l'exige. Aucun test de charge, aucune purge ni migration des volumes
historiques par le scénario isolé.

## Tests

```powershell
.\scripts\test-s6a02-gps-quality.ps1
python -m pytest tests/unit -q
.\scripts\test-postgres-ci.ps1
```

Le test d'acceptation construit des points synthétiques dans un projet
Docker jetable : 6 points dans la fenêtre initiale, 9 après rattrapage
historique, 10 après un GPS tardif de plus de 24 h, 11 après un point
supplémentaire à timestamp égal. KPI attendu et validé : 2 livreurs émetteurs récents.
Vérifie les quatre flags, le point avant fenêtre, le voisin d'un autre jour,
la précision, le rejeu, la reconstruction complète, la dimension tardive
et le compte BI. Les migrations s'appliquent deux fois.

Qualification locale du 20 décembre 2026 : le test réel ClickHouse est
réussi dans le projet isolé fleet-s6a02-gps-c935cc4b48. Le scénario ne
retourne son marqueur de succès qu'après toutes les assertions. Les six
ressources isolées ont été supprimées. Régressions Windows : 494 tests
unitaires, 104 sous-tests, 14 tests PostgreSQL et contrôles de migration
réussis ; git diff --check sans erreur. Les 218 warnings de dépréciation
n'ont pas causé d'échec. CI inchangée, checks PR à vérifier.
Preuves observées : [s6a02-validation.log](evidence/s6a02-validation.log).

## Entretien

Le temps événementiel peut être différent de l'ordre d'ingestion. Les
fenêtres SQL calculent la qualité selon les voisins chronologiques,
et une arrivée tardive déclenche le recalcul du jour affecté, voire
du jour du successeur. Le versionnement ClickHouse et la lecture FINAL
neutralisent les doublons logiques. La première réception n'est pas
reconstituée après rejeu : c'est la limite acceptée.

Suite : S6a.03 (qualité/réconciliation), S6a.04 (ordonnancement).
