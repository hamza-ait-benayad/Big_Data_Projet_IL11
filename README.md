# Mobile Analytics Platform

This project generates synthetic mobile app events, publishes them to Kafka, and processes them with Spark Structured Streaming. MinIO stores raw Bronze events, normalized Silver events, and daily Gold metrics.

## Repository Structure

| Path | Contents |
| --- | --- |
| `event-generator/src/` | Synthetic users and events, event models, Kafka producer, and the `src.main` entry point |
| `event-generator/schemas/` | JSON schema for the generator's Kafka payload |
| `event-generator/tests/` | Python unit tests for the generator, models, producer, and entry point |
| `data-engineering/src/streaming/` | Kafka-to-Bronze, Bronze-to-Silver, and Silver-to-Gold processing |
| `data-engineering/src/ingestion/` | Kafka consumer stub |
| `data-engineering/conf/` | Spark connector and Hudi settings |
| `docker-compose.yml` | Local Kafka, MinIO, generator, and Spark services |
| `.github/workflows/` | Ruff, Bandit, CodeQL, Gitleaks, and Trivy checks |

## Run Locally

Use Docker with Docker Compose, or substitute `podman compose` if you use Podman. Run the Compose commands from the repository root. The first Spark launch needs access to Maven Central to download its configured connectors.

### Start Kafka and the Pipeline

If you do not already have a local `.env`, create it with PowerShell:

```powershell
Copy-Item .env.example .env
```

Set local MinIO credentials in `.env` and keep it out of Git. Start Kafka and initialize the MinIO bucket. Once `docker compose ps` shows that Kafka is healthy, create the shared topic and start the Spark jobs.

```powershell
docker compose up -d kafka minio-init
docker compose ps
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --create --if-not-exists --topic evenements_app
docker compose up -d --build data-engineering silver-gold
```

Kafka uses KRaft and is reachable at `localhost:9092` from the host by default, or at `kafka:19092` from other Compose services. The MinIO API is at `http://localhost:9000` and its console is at `http://localhost:9001`.

### Generate Events

Build the generator and publish a finite batch. The override uses Kafka's internal listener because the current generator service sets `kafka:9092`, which advertises a host address.

```powershell
docker compose build event-generator
docker compose run --rm --no-deps -e KAFKA_BOOTSTRAP_SERVERS=kafka:19092 -e TOTAL_EVENTS=25 event-generator
```

The generator defaults to 100 users and 5 events per second. Set `NUM_USERS` and `EVENTS_PER_SECOND` to change those settings, or set an integer `SEED` to reproduce random choices. `TOTAL_EVENTS=0` runs continuously.

For a host run, use Python 3.11 to match the generator container. Run these commands from the repository root and substitute your configured port if you changed `KAFKA_EXTERNAL_PORT`:

```powershell
Push-Location event-generator
python -m pip install -r requirements.txt
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
$env:TOTAL_EVENTS = "25"
python -m src.main
Pop-Location
```

### Check the Pipeline

The [generator schema](event-generator/schemas/event_schema.json) defines a flat payload with `event_id`, `user_id`, `event_type`, `timestamp`, `device`, and optional `screen`. Silver accepts `click`, `view`, `purchase`, `signup`, and `login` and reads user IDs, session IDs, and metrics from nested `properties`. A generated `screen_view` becomes an invalid Silver record. Generated purchases also fail Silver validation because they lack `properties.amount` and `properties.currency`. A generated click can contribute an event count, but its top-level user ID does not contribute to the distinct user count.

To exercise the Gold purchase metrics, publish a Silver-compatible example with a fresh event ID:

```powershell
$event = '{"event_id":"smoke-' + [guid]::NewGuid() + '","event_type":"purchase","timestamp":"' + [DateTime]::UtcNow.ToString('o') + '","properties":{"user_id":"smoke-user","session_id":"smoke-session","amount":12.50,"currency":"USD"}}'
$event | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:19092 --topic evenements_app
docker compose logs --tail=100 data-engineering silver-gold
```

Use the MinIO console to check the output under the default `datalake` bucket. Allow the streaming jobs time to process the event.

| Layer | Location | Contents |
| --- | --- | --- |
| Bronze | `bronze/events` | Kafka payload and broker coordinates in Parquet, partitioned by ingestion date |
| Silver | `silver/events` | Normalized Hudi events keyed by event ID. Invalid events retain `is_valid=false` and are keyed by Kafka topic, partition, and offset |
| Gold | `gold/daily-event-metrics` | Hudi aggregates for valid events by event date, type, and currency, including event counts, distinct users and sessions, purchase counts and amounts, and average view duration |

Gold is rebuilt from the committed Silver snapshot after each Silver batch. Bronze and Silver keep separate streaming checkpoints under `checkpoints/`. Stop the stack with `docker compose down`.

## Development Checks

Run the generator's unit tests from the repository root:

```powershell
Push-Location event-generator
python -m pip install -r requirements.txt
python -m unittest discover -s tests
Pop-Location
```

With Ruff installed, run `ruff check .` and `ruff format --check .` from the repository root to match CI.

The runtime uses Kafka 4.4.0 and Spark 3.5.10 with Scala 2.12 and Java 17. The [Spark configuration](data-engineering/conf/spark-defaults.conf) pins the Kafka connector to 3.5.10, Hadoop S3A to 3.3.4, and the Hudi Spark bundle to 1.2.1.
