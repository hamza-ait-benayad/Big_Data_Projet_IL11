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

- `src/ingestion/kafka_consumer.py` - Kafka consumer for event ingestion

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

### Running Spark ingestion to Bronze

Build and start the Spark streaming job after copying `.env.example` to `.env`:

```powershell
podman compose up --build data-engineering
```

The service waits for Kafka and the MinIO bucket, reads `evenements_app`, and writes raw
records to `s3a://datalake/bronze/events`. Spark downloads the pinned connector JARs from
Maven Central on startup, so the first launch needs internet access. This first version
runs Spark in local mode on one machine. Stop the foreground job with `Ctrl+C`.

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

### Consuming Events

The consumer implementation is still pending. Likewise, the event generator currently
creates events locally; connecting it to Kafka is future work.
