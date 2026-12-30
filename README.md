# Real-Time CDC-to-Iceberg Lakehouse & Live RAG Platform

> **Current Sequence:** **Step 3 of 4** — Flagship end-to-end bridge connecting streaming Data Platform infrastructure to live incremental RAG and automated evaluation.

## 🎯 Main Goal & Master Roadmap

**Target Role:** AI Engineer roles close to Data Platforms (e.g., Databricks-style Lakehouse + GenAI teams).  
**Daily Pace:** ~2 hrs/day (~14 hrs/week). Steps 1–3 typically take **~105–125 hrs (~7.5–9 weeks, or ~10–11 weeks with rest days)**.

| Order | Track / Repo | Est. Time (2 hrs/day) | Role in Portfolio |
| :--- | :--- | :--- | :--- |
| **1st** | **AI Evaluation & Tracing** *(MLflow + Ragas + DeepEval)* | ~20–24 hrs (~10–12 days) | Closes the remaining AI stack gap on existing RAG/LangGraph work |
| **2nd** | **`declarative-spark-platform`** | ~36–42 hrs (~18–21 days) | Core Spark compute, DQ gates, tuning & distributed `rag_prep` |
| **3rd** | **`cdc-flink-iceberg-platform`** *(⬅️ **This Repo**)* | ~48–60 hrs (~24–30 days) | Flagship live CDC → Iceberg → incremental RAG + MLflow eval bridge |
| **4th** | **`java-lsm-kv-engine`** *(Optional / Queued)* | ~35 hrs (~18 days) | Storage/persistence internals for DB-focused loops (ServiceNow-style) |

**When to Start Interviewing:**
* **After Steps 1 + 2 (~Week 5–6):** Apply to Applied AI / GenAI Engineer and data-heavy product roles.
* **After Step 3 (~Week 9):** Target top-choice Data + AI Platform roles (Databricks-style) with an end-to-end CDC-to-RAG + eval demo.
* **Step 4 (`java-lsm-kv-engine`):** Keep queued unless also interviewing for pure persistence/storage engineering teams.

**Cross-Cutting Glue Skills (Weave Across All Repos):**
* **Permissioned Retrieval:** Propagate user/department ACL tags into chunk metadata (Unity Catalog-style filtering).
* **Model Context Protocol (MCP):** Wrap retrieval or Iceberg/SQL queries as clean MCP tools for LangGraph agents.
* **Production Cost & Rate-Limit Controls:** Track token usage, span latency, and retry/rate-limit handling.
* **Bilingual Stack:** Stay sharp in **Python + SQL** (LangChain, LangGraph, MLflow, evals, PySpark) alongside **Java/Scala** (Spark internals, Flink).

<details>
<summary><strong>Step 1 Prerequisite Checklist: AI Evaluation & Tracing (Completed Before This Repo)</strong></summary>

- [ ] **Retrieval metrics:** `Precision@K`, `Recall@K`, `MRR`, and `NDCG` on chunking/embedding outputs
- [ ] **Ragas:** Faithfulness, Answer Relevancy, Context Precision, and Context Recall
- [ ] **MLflow tracing & evals:** Instrument retriever with `@mlflow.trace(span_type="RETRIEVER")`, run `mlflow.genai.evaluate()` (`RetrievalRelevance`, `RetrievalSufficiency`, `RetrievalGroundedness`), build a custom judge (`make_judge()` / `@scorer`), and calibrate with `align()`
- [ ] **DeepEval (CI/CD):** Add `pytest`-style regression checks for prompt/chunk/model changes
- [ ] **LangGraph Agent evals:** Score tool selection, multi-step planning, and failure handling

</details>

---

## Why This Project?
Mirrors the core streaming ingestion architecture of modern big-tech data platforms—and extends it into a **production incremental RAG engine**. Proves mastery over real-time freshness, exactly-once semantics, schema drift, dead-letter isolation, idempotent vector updates, permissioned retrieval, tracing, and automated evaluation.

## Required Skills
* **Docker & Docker Compose:** Wiring multi-container networks, mounting volumes, and debugging container logs.
* **Java or Scala + Python:** JVM for Flink streaming jobs (Maven/Gradle/SBT); Python for vector sync, LangGraph, MCP, and MLflow/Ragas evaluation.
* **SQL & Relational DBs:** PostgreSQL operations (`CREATE TABLE`, `INSERT`, `UPDATE`, `DELETE`), primary keys, and `pgvector`.
* **Kafka Fundamentals:** Brokers, topics, partitions, offsets, consumer groups, KRaft listener configs, and Avro/Schema Registry concepts.
* **Streaming Concepts:** Event time vs. processing time, watermarks, checkpointing, and tombstone handling.
* **AI Agent & Eval Stack:** Incremental chunking/embedding, LangGraph, MCP server basics, MLflow tracing, and Ragas/DeepEval.
* **REST / CLI Basics:** Using `curl` to register connectors and inspect service endpoints.

## Architecture Overview
```text
PostgreSQL (Logical Replication)
   -> Debezium Connect
   -> Apache Kafka (Avro + Schema Registry | DLQ for malformed/schema-breaking events)
   -> Apache Flink
      ├──> Apache Iceberg (MinIO/S3)          [System-of-record Lakehouse + snapshots/compaction]
      └──> Incremental Vector Sync (pgvector) [Re-chunk/re-embed changed rows + delete tombstones + ACL tags]
              -> LangGraph Agent (via MCP tool layer)
              -> MLflow Tracing + Ragas / DeepEval Verification
```

* **Observability:** Consumer lag, Flink checkpoint durations, and JVM metrics scraped by Prometheus and visualized in Grafana; token usage, span latency, and retry/rate-limit behavior tracked via MLflow.

## Tech Stack
* **Source DB & Vector Store:** PostgreSQL 15+ (`wal_level=logical`) + `pgvector` (or standalone vector DB container)
* **CDC & Streaming:** Debezium, Apache Kafka (KRaft mode), Confluent Schema Registry
* **Stream Processing:** Apache Flink *(pin **Flink 2.3** or **1.20** for compatibility with **Iceberg 1.12.0**—avoid Flink 2.4 until Iceberg ships a matching runtime)*
* **Lakehouse & Storage:** Apache Iceberg 1.12.0, MinIO (S3-compatible object store)
* **AI & Evaluation Layer:** Python, LangGraph, MCP server, MLflow, Ragas, DeepEval
* **Infrastructure & Ops:** Docker Compose, Prometheus, Grafana

> **Setup Guardrails:** Set `KAFKA_ADVERTISED_LISTENERS` carefully for local KRaft Docker networking, and use a pre-packaged Debezium Connect image (or mount plugin JARs explicitly) since stock Kafka Connect images omit third-party connectors.

## Implementation Roadmap
- [ ] **Milestone 1: Local Infrastructure & CDC**
  - [ ] `docker-compose.yml` with Postgres, Kafka (KRaft), Debezium, and MinIO
  - [ ] Register Debezium Postgres connector and verify raw change events in Kafka
- [ ] **Milestone 2: Flink Streaming to Iceberg**
  - [ ] Flink job consuming Kafka CDC events
  - [ ] Handle `INSERT`, `UPDATE`, and `DELETE` upserts into an Iceberg table on MinIO
  - [ ] Configure Flink checkpointing for fault tolerance
- [ ] **Milestone 3: Schema Contracts & DLQ**
  - [ ] Migrate payloads to Avro with Schema Registry
  - [ ] Implement a Dead Letter Queue (DLQ) for deserialization/schema failures
  - [ ] Test backward-compatible schema evolution (adding/dropping columns)
- [ ] **Milestone 4: Observability & Maintenance**
  - [ ] Expose Flink/Kafka metrics to Prometheus + Grafana dashboard
  - [ ] Trigger Iceberg snapshot expiration and file compaction
- [ ] **Milestone 5: Incremental Vector Sync, MCP & Live Eval** *(~8–10 extra hrs)*
  - [ ] Sync document `INSERT`/`UPDATE`/`DELETE` events to `pgvector`—re-chunking/re-embedding only changed rows and deleting tombstones so no stale answers leak
  - [ ] Store ACL/department metadata tags per chunk and enforce permission-filtered retrieval
  - [ ] Wrap the retrieval / Iceberg SQL query endpoint as an MCP tool for a LangGraph agent
  - [ ] Instrument retrieval spans with MLflow (`@mlflow.trace`), log token usage/latency/retries, and verify answer quality with Ragas/DeepEval

## Getting Started
```bash
git clone https://github.com/<your-username>/cdc-flink-iceberg-platform.git
cd cdc-flink-iceberg-platform

# 1. Start the local data stack
docker compose up -d

# 2. Register the Debezium connector
curl -X POST -H "Content-Type: application/json" --data @connectors/postgres-cdc.json http://localhost:8083/connectors
```

## Key Engineering Scenarios Tested
* [ ] **Broker/Worker Crash:** Kill Flink TaskManager mid-stream and verify zero data loss/duplication upon restart.
* [ ] **Schema Drift:** Alter source Postgres table and verify downstream Iceberg table evolution.
* [ ] **Live RAG Freshness & Tombstone Safety:** Update/delete a policy row in Postgres → CDC updates Iceberg + vector store → LangGraph answer changes accurately without hallucination, verified by a passing MLflow/Ragas score.
* [ ] **Permissioned Retrieval:** Query with a restricted user/department ACL tag and verify unauthorized chunks are excluded.
