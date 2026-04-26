# Real-Time Data Lakehouse Pipeline (CDC + Streaming)
End-to-end modern data pipeline using **PostgreSQL, Debezium, Kafka, and ClickHouse** with a **Medallion  architecture**.
## Diagram
![Diagram](img/diag2.png)

```mermaid
flowchart LR
    A[Faker CRUD] -->|Insert/Update/Delete| B[Postgres]
    B -->|WAL Log| C[Debezium CDC]
    C -->|Event Stream| D[Kafka]
    D -->|Raw Ingestion| E[Bronze (Raw)]
    E -->|Cleaning & Deduplication| F[Silver (Processed)]
    F -->|Aggregation & KPI| G[Gold (Analytics)]
    G -->|Dashboard| H[Metabase]
```
---

## 📌 Overview

This project demonstrates how to build a **real-time data pipeline** that captures changes from a transactional database and transforms them into analytics-ready datasets.

### 🔄 Flow
1. **Faker CRUD** → Simulated data generation
2. **PostgreSQL** → Source database
3. **Debezium (CDC)** → Capture changes from WAL
4. **Kafka** → Streaming backbone
5. **ClickHouse Bronze** → Raw data (single source of truth)
6. **ClickHouse Silver** → Cleaned & structured data
7. **ClickHouse Gold** → Aggregated & business-ready
8. **Metabase** → Visualization & dashboards
---
## 🧱 Architecture Layers

### 🥉 Bronze (Raw)
- Stores raw CDC events
- Immutable & replayable
- Source of truth

### 🥈 Silver (Cleaned)
- Deduplication
- Data type normalization
- Filtering invalid records

### 🥇 Gold (Curated)
- Aggregations (KPIs, metrics)
- Business-ready tables
- Optimized for BI queries
---
## ⚙️ Tech Stack

- **PostgreSQL** – OLTP database
- **Debezium** – Change Data Capture
- **Apache Kafka** – Streaming platform
- **ClickHouse** – OLAP database
- **Metabase** – BI & visualization
- **Python Faker** – Data generator

---

## Services
|Service|Username|Password|Database|
|---|---|---|--|
|[Clikhouse](http://localhost:8123/play)|hamim|StrongPassword123|
|Postgres|hamim|StrongPassword123|db|
|Debezium||||
|[Kafka](http://localhost:8080)||||
|[Metabase](http://localhost:3000/)|admin@x.com|StrongPassword123||


## Run Cluster Clickhouse
```bash
docker compose up -d
```

## Register Debezium connect
```bash
curl -X POST http://localhost:8083/connectors \
-H "Content-Type: application/json" \
-d '{
  "name": "postgres-connector2",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "hamim",
    "database.password": "StrongPassword123",
    "database.dbname": "db",
    "database.server.name": "pg-main-server",

    "plugin.name": "pgoutput",
    "slot.name": "debezium_slot",
    "publication.name": "dbz_publication",
    "table.include.list": "public.products,public.transactions",
    "topic.prefix": "cdc",
    "tombstones.on.delete": "false"
  }
}'
```

## Monitoring CDC in [Kafka UI](http://localhost:8080/ui/clusters/local/all-topics?perPage=25)
![kafka](img/kafka.png)


## [Clickhouse](http://localhost:8123/play)

```sql
-- ========================
-- BRONZE TABLE
-- ========================
CREATE DATABASE bronze;
DROP TABLE IF EXISTS bronze.transactions_kafka;
CREATE TABLE bronze.transactions_kafka (
    raw String
)
ENGINE = Kafka('kafka:29092','cdc.public.transactions','clickhouse-consumer','JSONAsString');

DROP TABLE IF EXISTS bronze.transactions;
CREATE TABLE bronze.transactions (
    ingestion_time DateTime,
    op String, -- c=insert, u=update, d=delete r=snapshot
    ts_ms UInt64,
    db String,
    table String,
    before JSON,
    after JSON
)
ENGINE = MergeTree
PARTITION BY toDate(ingestion_time)
ORDER BY (ts_ms);

DROP TABLE IF EXISTS bronze.mv_transactions;
CREATE MATERIALIZED VIEW bronze.mv_transactions
TO bronze.transactions
AS
SELECT
    now() AS ingestion_time,
    JSONExtractString(raw,'payload','op') AS op,
    JSONExtractUInt(raw,'payload','ts_ms') AS ts_ms,
    JSONExtractString(raw,'payload','source','db') AS db,
    JSONExtractString(raw,'payload','source','table') AS table,
    JSONExtractRaw(raw,'payload','before') AS before,
    JSONExtractRaw(raw,'payload','after') AS after
FROM bronze.transactions_kafka;

DROP TABLE IF EXISTS bronze.products_kafka;
CREATE TABLE bronze.products_kafka (
    raw String
)
ENGINE = Kafka('kafka:29092','cdc.public.products','clickhouse-consumer','JSONAsString');

DROP TABLE IF EXISTS bronze.products;
CREATE TABLE bronze.products (
    ingestion_time DateTime,
    op String, -- c=insert, u=update, d=delete r=snapshot
    ts_ms UInt64,
    db String,
    table String,
    before JSON,
    after JSON
)
ENGINE = MergeTree
PARTITION BY toDate(ingestion_time)
ORDER BY (ts_ms);

DROP TABLE IF EXISTS bronze.mv_products;
CREATE MATERIALIZED VIEW bronze.mv_products
TO bronze.products
AS
SELECT
    now() AS ingestion_time,
    JSONExtractString(raw,'payload','op') AS op,
    JSONExtractUInt(raw,'payload','ts_ms') AS ts_ms,
    JSONExtractString(raw,'payload','source','db') AS db,
    JSONExtractString(raw,'payload','source','table') AS table,
    JSONExtractRaw(raw,'payload','before') AS before,
    JSONExtractRaw(raw,'payload','after') AS after
FROM bronze.products_kafka;

-- ========================
-- SILVER TABLE
-- ========================
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.transactions;
CREATE TABLE silver.transactions (
	ingestion_time DateTime,
	transaction_id String,
	order_date DateTime,
	product_id Int64,
	quantity Int64,
	status String
)
ENGINE = MergeTree
PARTITION BY toDate(ingestion_time)
ORDER BY tuple();

DROP TABLE IF EXISTS silver.products;
CREATE TABLE silver.products (
    ingestion_time DateTime,
	product_id Int64,
	product_name String,
	category String,
	price Int64,
	created_at String
)
ENGINE = MergeTree
PARTITION BY toDate(ingestion_time)
ORDER BY tuple();

-- ========================
-- MATERIALIZED VIEW BRONZE → SILVER
-- ========================
CREATE MATERIALIZED VIEW silver.mv_transactions
TO silver.transactions
AS
SELECT
    ingestion_time,
    JSONExtractString(after, 'transaction_id') AS transaction_id,
    JSONExtractString(after, 'order_date') AS order_date,
    toInt64(JSONExtract(after, 'product_id', 'Int64')) AS product_id,
    toInt64(JSONExtract(after, 'quantity', 'Int64')) AS quantity,
    JSONExtractString(after, 'status') AS status
FROM bronze.transactions;

CREATE MATERIALIZED VIEW silver.mv_products
TO silver.products
AS
SELECT
    ingestion_time,
    JSONExtractString(after, 'product_id') AS product_id,
    JSONExtractString(after, 'product_name') AS product_name,
    JSONExtractString(after, 'category') AS category,
    toInt64(JSONExtract(after, 'price', 'Int64')) AS price,
    JSONExtractString(after, 'created_at') AS created_at
FROM bronze.products;

-- ========================
-- GOLD TABLE
-- ========================
CREATE DATABASE gold;
CREATE TABLE gold.transactions_daily_summary (
    order_date Date,
    status String,
    total_transactions UInt64,
    total_quantity UInt64
)
ENGINE = SummingMergeTree
PARTITION BY order_date
ORDER BY (order_date, status);

CREATE MATERIALIZED VIEW gold.mv_transactions_daily_summary
TO gold.transactions_daily_summary
AS
SELECT
    toDate(order_date) AS order_date,
    status,
    count() AS total_transactions,
    sum(quantity) AS total_quantity
FROM silver.transactions
GROUP BY
    order_date,
    status;
```

### Add connection [Metabase](http://localhost:3000/)
![metabase](img/conn.png)
![metabase](img/metabase.png)