# Big Data Project - IL11

This repository contains the infrastructure for a big data pipeline involving event generation and data ingestion.

## Project Structure

### event-generator/
A module for generating synthetic events and publishing them to Kafka.

- `src/generators/event_generator.py` - Event generation logic
- `src/kafka/producer.py` - Kafka producer for publishing events
- `src/main.py` - Main entry point

### data-engineering/
A module for consuming and processing events from Kafka.

- `src/streaming/kafka_to_bronze.py` - Spark Structured Streaming ingestion into Bronze
- `src/streaming/bronze_to_silver.py` - Bronze parsing and Silver Hudi upserts
- `src/streaming/silver_to_gold.py` - Daily analytical metrics in Gold Hudi

## Prerequisites

- Podman with `podman compose` (or Docker with `docker compose`)
- Python 3.8+

## Running the Project

### Start Kafka and MinIO with Podman

Copy the local environment template first. The real `.env` file is ignored by Git:

```powershell
Copy-Item .env.example .env
```

Kafka runs in KRaft mode, so a separate Zookeeper service is not needed. Start Kafka and MinIO:

```powershell
podman compose up -d kafka minio-init
```

Kafka is available at `localhost:9092` from Windows and at `kafka:19092` from other
Compose services. MinIO's S3 API is available at `localhost:9000`, and its console at
`http://localhost:9001`. The `minio-init` service creates the `datalake` bucket if it
does not already exist.

Create the Kafka topic used by the project:

```powershell
podman compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic evenements_app
podman compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

To stop Kafka:

```powershell
podman compose down
```

With Docker, replace `podman` with `docker` in these commands.

The upstream MinIO Community repository is archived. This local development setup uses
Chainguard's packaged MinIO image; keep it limited to synthetic project data and review
the image source/version before using it outside this coursework.

### Running the Event Generator

To print one sample event (this does not publish to Kafka yet):

```powershell
cd event-generator
python src\generators\event_generator.py
```

### Running Bronze, Silver, and Gold

Build and start the Spark streaming jobs after copying `.env.example` to `.env`:

```powershell
podman compose up --build data-engineering silver-gold
```

The Bronze service reads `evenements_app` and stores the original Kafka payload and
broker coordinates as partitioned Parquet at `s3a://datalake/bronze/events`. Silver
reads Bronze Parquet incrementally, parses and normalizes event fields, and upserts
records into the Hudi table at
`s3a://datalake/silver/events`.
Malformed or unsupported events are retained in Silver with `is_valid=false` for
inspection. After each Silver commit, Gold is rebuilt from the valid Silver snapshot
and written to `s3a://datalake/gold/daily-event-metrics`. Metrics include event counts,
unique users and sessions, purchase counts and amounts, and average view duration,
grouped by event date, event type, and currency. Separate checkpoints under
`s3a://datalake/checkpoints/` allow Bronze and the Silver/Gold processor to resume
independently.

Both jobs run Spark in local mode on one machine. Spark downloads the pinned connector
JARs from Maven Central on startup, so the first launch needs internet access. Stop
each foreground job with `Ctrl+C`.

## Development

### Target stack versions

The initial data-engineering runtime targets the following pinned versions:

| Component | Version / artifact |
| --- | --- |
| Kafka broker | `apache/kafka:4.4.0` |
| Apache Spark image | `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` |
| Scala binary version | `2.12` |
| Spark Structured Streaming Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10` |
| Hadoop S3A connector | `org.apache.hadoop:hadoop-aws:3.3.4` |
| Apache Hudi | `1.2.1` |
| Hudi Spark bundle | `org.apache.hudi:hudi-spark3.5-bundle_2.12:1.2.1` |

Spark 3.5.x uses Hadoop 3.3.4 in this runtime; keep `hadoop-aws` on the same version as
the Hadoop libraries bundled with Spark.

### Generating Events

The event generator can produce synthetic events of various types:
- `click` - User clicking on a page element
- `view` - Page view event
- `purchase` - Purchase transaction
- `signup` - User signup
- `login` - User login

### Bronze and Silver consistency

Silver uses the event ID as its Hudi key for valid events and the Kafka topic/partition/
offset for invalid events. This makes Kafka replays idempotent while preserving malformed
records. The Bronze layer retains raw payloads and Kafka coordinates so Silver records
can be traced back to their source messages.
