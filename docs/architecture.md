# Architecture — Real-Time Delivery & Fleet Monitoring Platform

Schéma du pipeline complet : sources → Kafka → traitement temps réel →
PostgreSQL → agrégation périodique → reporting.

```mermaid
flowchart TB
    subgraph Sources
        PG_SRC[(PostgreSQL<br/>orders / drivers)]
        ORD_SIM[order-simulator]
        GPS_SIM[gps-simulator<br/>+ GPS Producer intégré]
    end

    ORD_SIM -->|UPDATE status| PG_SRC
    PG_SRC -->|trigger PostgreSQL| OUTBOX[(outbox_events)]

    subgraph Producers
        DB_PROD[db-producer<br/>poll outbox toutes les 2s]
    end

    OUTBOX -->|SELECT published=false| DB_PROD

    subgraph Kafka["Kafka (KRaft)"]
        T1[["orders-events<br/>key=order_id · 3 partitions"]]
        T2[["gps-events<br/>key=driver_id · 3 partitions"]]
    end

    DB_PROD -->|publish + mark published=true| T1
    GPS_SIM -->|publish| T2

    subgraph Processing["processing-consumer (Consumer Group)"]
        direction TB
        VALID[1. Validation]
        DEDUP[2. Déduplication<br/>processed_events]
        CLEAN[3. Cleaning]
        RULE[4. Règle rapide<br/>ANOMALOUS_SPEED]
        COMMIT[5. Commit manuel<br/>après écriture DB]
        VALID --> DEDUP --> CLEAN --> RULE --> COMMIT
    end

    T1 --> Processing
    T2 --> Processing

    subgraph DB["PostgreSQL — traitement"]
        DP[(driver_positions)]
        AL[(alerts)]
        PE[(processed_events)]
    end

    Processing --> DP
    Processing --> AL
    Processing --> PE

    subgraph Analytics["metrics-aggregator (sleep 30s)"]
        direction TB
        AGG[Agrégations<br/>COUNT/AVG/SUM]
    end

    DP --> AGG
    AGG --> DM[(delivery_metrics<br/>driver_metrics)]

    subgraph Scheduler["scheduled-jobs-core (60s par défaut)"]
        SCAN[Scans alertes et expiration]
        LAG[Kafka AdminClient : offsets]
        THR[Seuils techniques]
        CDC[Mesures CDC indisponibles avant S5]
    end
    PG_SRC --> SCAN
    DP --> SCAN
    SCAN --> AL
    Kafka -->|lecture seule| LAG
    LAG --> PM[(technical.pipeline_metrics)]
    CDC --> PM
    PM --> THR
    THR -->|alertes techniques| PM
    Scheduler -->|audit jobs| PM
    Processing -->|compteurs par lots indépendants| PM

    subgraph Reporting["reporting/views/"]
        VIEWS[["vw_delivery_summary<br/>vw_driver_activity<br/>vw_alert_summary"]]
    end

    PG_SRC --> VIEWS
    AL --> VIEWS
    DP --> VIEWS
    DM --> VIEWS

    VIEWS --> META[Metabase<br/>Dashboard]

    style Kafka fill:#2b2b2b,color:#fff
    style Processing fill:#1a3a5c,color:#fff
    style Analytics fill:#5c3a1a,color:#fff
```
Les agrégations restent dans le service MVP metrics-aggregator. Les scans
et le monitoring sont séparés dans scheduled-jobs-core depuis S3.05.

## Extension analytique — état S4.03

Le profil core demeure opérationnel indépendamment du profil analytics.
Le second profil ajoute ClickHouse, le consumer analytique, un service
ponctuel de migration et l'ordonnanceur analytique. Utiliser les deux
profils pour faire fonctionner le pipeline complet.

```mermaid
flowchart LR
    K[Kafka orders-events et gps-events]
    P[(PostgreSQL alert_state_changes et technical.pipeline_metrics)]
    REF[(PostgreSQL drivers, merchants, zones)]
    A[analytics-consumer]
    J[scheduled-jobs-analytics]
    SC[clickhouse-schema]
    subgraph CH["ClickHouse"]
        R[(raw : commandes, GPS, alertes, métriques)]
        DIM[(marts : dimensions)]
        ST[(marts_staging : tables privées)]
        M[(marts : fact_deliveries, fact_alerts)]
        G[(fact_gps : structure seule)]
    end
    K -->|groupe analytique| A
    A -->|insertions synchrones| R
    A -->|erreurs permanentes| D[DLQ analytics]
    P -->|lecture incrémentale| J
    REF -->|rechargement complet| J
    K -->|lecture des offsets| J
    J -->|audit et lag| P
    J -->|synchronisation 60s| R
    J -->|dimensions 300s| DIM
    J -->|reconstruction 300s| ST
    R --> ST
    ST -->|contrôles puis EXCHANGE| M
    SC -->|DDL additif| CH
    SC -->|succès requis| J
    M -.->|S4.04 qualification BI| S[Superset]
    R -.->|S6a calcul GPS| G
```

Le consumer analytique confirme ses offsets après insertion synchrone ou
publication DLQ confirmée. L'ordonnanceur lit les tables opérationnelles
sans modifier les effets métier, conserve les identités de synchronisation
et audite ses jobs dans PostgreSQL. La publication par table est atomique,
mais il n'existe pas de transaction distribuée entre ClickHouse et PostgreSQL
ni de publication atomique commune à plusieurs marts. Les dimensions
sont versionnées (état courant) ; les identifiants métiers restent conservés
dans les faits. Les dashboards existants demeurent inchangés.
