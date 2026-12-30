# Metadata-Driven Self-Service Ingestion & Optimization Framework (Spark)

A declarative, config-driven Apache Spark platform framework (Java/Scala) that enables internal teams to onboard datasets via YAML/JSON—complete with automated schema validation, data quality checks, skew mitigation, and small-file compaction.

## Why This Project?
Demonstrates platform-as-a-product engineering and deep Spark/JVM performance tuning: solving real-world production bottlenecks like data skew, shuffle explosion, GC pauses, and the small-files problem.

## Required Skills
* **Scala or Java:** Writing clean, modular code and parsing YAML/JSON configs (Jackson or SnakeYAML).
* **Apache Spark DataFrame API:** Reading/writing Parquet/JSON, transformations (`select`, `filter`, `join`, `groupBy`), and lazy evaluation.
* **Spark Execution Internals:** Understanding Driver vs. Executors, Jobs, Stages, Tasks, shuffles, and reading the Spark UI.
* **SQL & Data Modeling:** Joins, aggregations, null handling, and columnar file formats (Parquet).
* **Build Tools & CLI:** Running local Spark jobs via SBT or Maven.

## Architecture Overview
`pipeline.yaml -> Config Parser & Validator -> Spark Engine (DQ Checks + Skew/File Optimization) -> Target Parquet/Lakehouse + Audit/Lineage Log`

## Tech Stack
* **Language:** Scala / Java
* **Compute Engine:** Apache Spark 3.5+ (Spark SQL & DataFrame API)
* **Config Parsing:** Jackson / SnakeYAML
* **Build Tool:** SBT / Maven

## Implementation Roadmap
- [ ] **Milestone 1: Declarative Pipeline Runner**
  - [ ] Define `pipeline.yaml` schema (source, target, schema contract, DQ rules)
  - [ ] Build generic Spark runner that executes pipelines without custom code per dataset
  - [ ] Fail-fast schema validation and null/uniqueness quality gates
- [ ] **Milestone 2: Synthetic Pain-Point Generator**
  - [ ] Generate a 5–10GB heavily skewed dataset (80% of records on a single join key)
  - [ ] Generate a "small files" dataset (10,000+ tiny Parquet/JSON files)
- [ ] **Milestone 3: Performance Tuning & Optimization**
  - [ ] Implement automated key salting / Adaptive Query Execution (AQE) skew join tuning
  - [ ] Implement dynamic output coalescing to target optimal file sizes (128MB–256MB)
  - [ ] Write execution metrics (row counts, rejected rows, duration) to an audit table
- [ ] **Milestone 4: Spark UI Benchmarking**
  - [ ] Capture Spark UI DAGs, stage timelines, shuffle read/write, and GC time before and after optimizations

## Example Pipeline Config (`pipeline.yaml`)
```yaml
pipeline_name: orders_daily_ingestion
source:
  format: parquet
  path: data/raw/orders/
target:
  format: parquet
  path: data/curated/orders/
  target_file_size_mb: 128
quality_checks:
  not_null: [order_id, customer_id]
  unique: [order_id]
optimizations:
  handle_skew: true
  skew_join_key: customer_id
```

## Getting Started
```bash
git clone https://github.com/<your-username>/spark-metadata-ingestion-framework.git
cd spark-metadata-ingestion-framework

# Run locally with Spark UI available at http://localhost:4040
sbt "run --config configs/orders_pipeline.yaml"
```

## Optimization Benchmarks (To Be Updated)
| Scenario | Baseline Runtime | Optimized Runtime | Shuffle Read/Write | Output File Count |
| :--- | :--- | :--- | :--- | :--- |
| 10GB Skewed Join | TBD | TBD | TBD | TBD |
| 10,000 Small Files Ingestion | TBD | TBD | TBD | TBD |
