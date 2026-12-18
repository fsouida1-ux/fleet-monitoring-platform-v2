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

## Extension analytique — état S4.02

Le schéma précédent représente le pipeline actif du profil core.
ClickHouse et analytics-consumer sont disponibles dans le profil analytics.
Le consumer utilise un groupe Kafka indépendant du groupe opérationnel.
Les flèches en pointillés représentent les flux futurs, non encore actifs.

```mermaid
flowchart LR
    K[Kafka orders-events et gps-events]
    P[(PostgreSQL alert_state_changes et technical.pipeline_metrics)]
    subgraph CH["ClickHouse — stockage et ingestion disponibles"]
        R[(raw : order_events, gps_events, alert_events, pipeline_metrics)]
        M[(marts : base vide)]
    end
    K -->|delivery-analytics-group| A[analytics-consumer]
    A -->|insertions synchrones| R
    A -->|erreurs permanentes| D[DLQ analytics]
    P -.->|S4.03 synchronisation| R
    R -.->|S4.03 construction des marts| M
    M -.->|S4.04 qualification BI| S[Superset]
```

Les deux voies demeurent indépendantes : PostgreSQL conserve les effets
opérationnels ; ClickHouse stocke les événements analytiques à grain stable,
avec déduplication logique. Le consumer analytique confirme ses offsets
après insertion synchrone ou publication DLQ confirmée. Les compteurs
et durées sont écrits dans technical.pipeline_metrics de PostgreSQL ;
les marts restent à construire et le reporting MVP demeure inchangé.
