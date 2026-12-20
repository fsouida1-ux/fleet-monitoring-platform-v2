# Real-Time Delivery & Fleet Monitoring — V2

Plateforme Data Engineering de suivi des livraisons et des positions GPS,
du streaming événementiel jusqu'aux indicateurs métier. Projet personnel
sur données synthétiques, conçu pour démontrer la fiabilité, la qualité et
la reproductibilité d'un pipeline complet.

## Architecture

```mermaid
flowchart LR
  Orders[Order Simulator] --> PG[(PostgreSQL + Outbox)]
  PG --> CDC[Debezium CDC]
  GPS[GPS Simulator] --> K[Kafka]
  CDC --> K
  K --> Ops[Processing Consumer]
  K --> Ana[Analytics Consumer]
  Ops --> PGO[(PostgreSQL opérationnel)]
  Ana --> CH[(ClickHouse Raw)]
  PGO --> Jobs[Scheduled Jobs]
  CH --> Jobs
  Jobs --> Marts[(ClickHouse Marts)]
  Marts --> BI[Superset]
```

**Stack :** Python 3.11, Kafka 3.8 (KRaft), PostgreSQL 16, Debezium 3,
ClickHouse 26.8, Superset 6.1, Docker Compose, pytest, GitHub Actions.

- Outbox transactionnelle, CDC et chemin de repli.
- Consommation au moins une fois, effets opérationnels idempotents.
- Validation, quarantaine, DLQ, suivi des offsets et du WAL.
- Modèle analytique, modélisation métier, qualité GPS et réconciliation.
- Deux dashboards Superset, cinq datasets et onze visuels de démonstration.

## Démonstration locale

Prérequis : Git, Python 3.11.9, PowerShell et Docker Desktop (moteur Linux).
Cloner le dépôt puis installer les dépendances :

```powershell
git clone https://github.com/fsouida1-ux/fleet-monitoring-platform-v2.git
cd fleet-monitoring-platform-v2
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r shared/python/requirements.lock -r shared/python/requirements-dev.lock
python -m pip install --no-build-isolation --no-deps -e shared/python
python -m pip check

# Première exécution uniquement : projet Docker isolé et persistant.
.\scripts\start-s702-demo.ps1 -Action New -Orders 2000
```

Superset : [localhost:28092](http://127.0.0.1:28092). Le script fournit
les instructions de connexion. Il crée ses propres secrets locaux,
distincts des volumes du projet principal. La qualification peut prendre
plusieurs minutes ; répondre OUI après contrôle des deux dashboards.

```powershell
.\scripts\start-s702-demo.ps1 -Action Stop
.\scripts\start-s702-demo.ps1 -Action Start
```

Stop conserve les données. Start redémarre la démo et actualise le GPS.
Ne pas relancer New sur une démo existante. Pour actualiser le design
versionné d'une démo qualifiée en cours d'exécution, utiliser
`.\scripts\start-s702-demo.ps1 -Action Style`.

## Résultats vérifiés

| Campagne | Résultat |
|---|---|
| Tests S7.02 | 529 unitaires, 104 sous-tests, 14 PostgreSQL + régression migrations |
| Simulation CDC | 2 000 commandes synthétiques, 12 livreurs, 7 jours |
| Réconciliation | 9 747 identités commandes, 2 076 GPS, lag final nul |
| BI | 2 005 commandes (fixture incluse), 1 816 livrées, 78,7 % à temps |
| Performance locale S7.01 | 2 000 événements en 111,5 s (17,94 événements/s) |

Aperçu des dashboards de démonstration (partie supérieure) :

![Delivery Performance — données simulées](docs/assets/delivery-dashboard.webp)

[Voir le dashboard flotte et qualité](docs/assets/fleet-dashboard.webp).
Les résultats de performance ne constituent pas un SLA de production.

## Structure

| Dossier | Rôle |
|---|---|
| `services/`, `shared/` | Services et logique Python commune |
| `infrastructure/` | SQL, topics Kafka, CDC, migrations |
| `tests/`, `tools/`, `scripts/` | Tests, simulations et commandes de qualification |
| `reporting/` | SQL analytique, export BI, rapports de campagnes |
| `docs/` | Documentation consolidée et captures |

## Documentation et tests

La [documentation unique](docs/PROJECT.md) décrit l'architecture,
les contrats, les commandes d'exploitation, les tests, les limites
et le bilan de tous les sprints.

```powershell
python -m pytest tests/unit -q
.\scripts\test-postgres-ci.ps1
```

La CI exécute les régressions sur push et pull request. Le MVP historique
reste accessible via le tag `v1.0-mvp`. Le [détail des sprints avant
consolidation](https://github.com/fsouida1-ux/fleet-monitoring-platform-v2/tree/4732a4a/docs)
reste consultable dans Git.
