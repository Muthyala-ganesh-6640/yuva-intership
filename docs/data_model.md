# Guwahati OTA Analytics Warehouse — Data Model & Architecture

## 1. End-to-End Pipeline Architecture

```mermaid
flowchart LR
    subgraph Sources["Source Systems (14 Guwahati Properties)"]
        F1["Daily Bookings CSV"]
        F2["Daily Room Inventory CSV"]
        F3["Daily Guest Stays JSONL"]
        A1["Reviews REST API (Paginated)"]
    end

    subgraph Staging["Staging Layer (UNLOGGED / Batch-Indexed)"]
        SB["staging.bookings"]
        SI["staging.room_inventory"]
        SS["staging.guest_stays"]
        SR["staging.reviews"]
    end

    subgraph DQ["Automated Quality & Quarantine"]
        QCHK["DQ Checks: Row Counts, Nulls, Dupes, RI, Ranges"]
        QR["quarantine.records (Reason Codes + Raw JSON)"]
        AL["meta.alerts + Webhook Notifier"]
    end

    subgraph DW["Star Schema Analytics Warehouse"]
        DIM["Conformed Dimensions: dim_date, dim_property, dim_room_type, dim_guest, dim_fx_rate"]
        FACT["Range-Partitioned Facts: fact_bookings, fact_room_inventory, fact_guest_stays, fact_reviews"]
    end

    subgraph Control["Reconciliation & Watermarks"]
        REC["meta.reconciliation (<0.1% Variance SLA)"]
        WM["meta.watermarks (High-Watermark Cursors)"]
    end

    F1 --> SB
    F2 --> SI
    F3 --> SS
    A1 --> SR

    SB & SI & SS & SR --> QCHK
    QCHK -- "Failed Rows" --> QR --> AL
    QCHK -- "VALID Rows" --> DIM --> FACT
    FACT --> REC --> WM
```

## 2. Star Schema Entity-Relationship Diagram (ERD)

```mermaid
erDiagram
    dim_date ||--o{ fact_bookings : "booking_date_key / checkin / checkout"
    dim_property ||--o{ fact_bookings : "property_sk"
    dim_room_type ||--o{ fact_bookings : "room_type_sk"
    dim_guest ||--o{ fact_bookings : "guest_sk"

    dim_date ||--o{ fact_room_inventory : "snapshot_date_key"
    dim_property ||--o{ fact_room_inventory : "property_sk"
    dim_room_type ||--o{ fact_room_inventory : "room_type_sk"

    dim_date ||--o{ fact_guest_stays : "checkin_date_key / checkout_date_key"
    dim_property ||--o{ fact_guest_stays : "property_sk"
    dim_room_type ||--o{ fact_guest_stays : "room_type_sk"
    dim_guest ||--o{ fact_guest_stays : "guest_sk"

    dim_date ||--o{ fact_reviews : "review_date_key"
    dim_property ||--o{ fact_reviews : "property_sk"
    dim_guest ||--o{ fact_reviews : "guest_sk"

    dim_room_type ||--o{ ref_room_type_mapping : "canonical_code"
    dim_guest ||--o{ dim_guest_id_map : "guest_sk"

    dim_date {
        int date_key PK
        date full_date UK
        smallint year
        smallint quarter
        smallint month
        boolean is_weekend
        boolean is_holiday_assam
        varchar season
    }

    dim_property {
        int property_sk PK
        varchar property_code UK
        varchar property_name
        varchar neighborhood
        varchar city
        numeric star_rating
        int total_rooms
    }

    dim_room_type {
        int room_type_sk PK
        varchar canonical_code UK
        varchar canonical_name
        smallint tier_rank
        smallint max_occupancy
        boolean has_ac
    }

    ref_room_type_mapping {
        varchar property_code PK
        varchar raw_room_type PK
        varchar canonical_code FK
    }

    dim_guest {
        bigint guest_sk PK
        varchar canonical_guest_key UK
        varchar full_name
        varchar email_norm
        varchar phone_norm
        varchar city
        varchar loyalty_tier
    }

    dim_guest_id_map {
        varchar source_guest_id PK
        varchar canonical_guest_key
        bigint guest_sk FK
    }

    dim_fx_rate {
        date fx_date PK
        varchar from_currency PK
        varchar to_currency PK
        numeric rate
    }

    fact_bookings {
        varchar booking_id PK
        int booking_date_key PK
        int checkin_date_key FK
        int checkout_date_key FK
        int property_sk FK
        int room_type_sk FK
        bigint guest_sk FK
        varchar channel
        varchar booking_status
        int rooms_booked
        int nights
        numeric rate_orig
        varchar currency_orig
        numeric fx_rate_used
        numeric gross_amount_inr
        numeric discount_inr
        numeric net_amount_inr
        char record_hash
        varchar batch_id
    }

    fact_room_inventory {
        varchar inventory_nk PK
        int snapshot_date_key PK
        int property_sk FK
        int room_type_sk FK
        int total_rooms
        int available_rooms
        int sold_rooms
        int blocked_rooms
        numeric occupancy_pct
        numeric adr_orig
        varchar currency_orig
        numeric adr_inr
        varchar batch_id
    }

    fact_guest_stays {
        varchar stay_id PK
        varchar booking_id
        int checkin_date_key PK
        int checkout_date_key FK
        int property_sk FK
        int room_type_sk FK
        bigint guest_sk FK
        varchar stay_status
        int actual_nights
        numeric room_revenue_inr
        numeric incidental_inr
        numeric total_folio_inr
        varchar batch_id
    }

    fact_reviews {
        varchar review_id PK
        varchar booking_id
        int review_date_key PK
        int property_sk FK
        bigint guest_sk FK
        numeric rating
        numeric cleanliness_score
        numeric service_score
        numeric value_score
        varchar sentiment_bucket
        varchar batch_id
    }
```

## 3. Fact Grains, Partitioning & Standardization Rules

| Table | Grain | Partition Key (PostgreSQL) | Natural / Upsert Key | Key Transformations |
| :--- | :--- | :--- | :--- | :--- |
| `fact_bookings` | One row per OTA booking (`booking_id`) | `RANGE (booking_date_key)` monthly | `(booking_id, booking_date_key)` | FX conversion (`USD`/`INR` -> `INR`), guest dedup, room-type alias mapping |
| `fact_room_inventory` | One row per property + canonical room + snapshot date (`inventory_nk`) | `RANGE (snapshot_date_key)` monthly | `(inventory_nk, snapshot_date_key)` | Occupancy `%`, ADR normalization to `INR` |
| `fact_guest_stays` | One row per guest stay (`stay_id`) | `RANGE (checkin_date_key)` monthly | `(stay_id, checkin_date_key)` | Folio revenue = `room_revenue_inr + incidental_inr` |
| `fact_reviews` | One row per guest review (`review_id`) | `RANGE (review_date_key)` monthly | `(review_id, review_date_key)` | Sentiment bucketing (`POSITIVE` >= 4.0, `NEUTRAL` >= 3.0, else `NEGATIVE`) |

### Guest Entity Resolution (`dim_guest` + `dim_guest_id_map`)
- Source guest profiles frequently arrive with duplicate `guest_id`s across properties/channels (`G-000123` vs `G-ALT-00456-G-000123`), mixed email casing, extra whitespace, or `+91-` / leading `0` phone prefixes.
- Canonical matching key priority: `email:{LOWER(TRIM(email))}` -> `phone:{RIGHT(digits, 10)}` -> `id:{source_guest_id}`.
- `dim_guest_id_map` preserves lineage from every `source_guest_id` to the single golden `guest_sk`, eliminating duplicate guest dimensions in analyst queries.

### DDL Scripts
- PostgreSQL production DDLs: [01_schemas_and_meta.sql](file:///d:/yuva%20internship/sql/postgres/01_schemas_and_meta.sql), [02_dimensions.sql](file:///d:/yuva%20internship/sql/postgres/02_dimensions.sql), [03_facts_partitioned.sql](file:///d:/yuva%20internship/sql/postgres/03_facts_partitioned.sql), [04_indexes_and_tuning.sql](file:///d:/yuva%20internship/sql/postgres/04_indexes_and_tuning.sql)
- SQLite local runtime DDL: [01_schema.sql](file:///d:/yuva%20internship/sql/sqlite/01_schema.sql)
