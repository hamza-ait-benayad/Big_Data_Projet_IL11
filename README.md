# Mobile Analytics Platform

This project generates synthetic mobile app events, publishes them to Kafka, and processes them with Spark Structured Streaming. MinIO stores raw Bronze events, normalized Silver events, and daily Gold metrics.

## Repository Structure

| Path | Contents |
| --- | --- |
| `event-generator/src/` | Synthetic users and events, event models, Kafka producer, and the `src.main` entry point |
| `event-generator/schemas/` | Shared JSON Schema and event validation used by the producer and Silver |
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

Set local MinIO credentials in `.env` and keep it out of Git. Start the Spark jobs and their dependencies. Compose waits for Kafka to be healthy, creates `evenements_app`, and initializes the MinIO bucket. Bronze creates its output path. Silver waits up to 300 seconds for that path before starting its file stream.

```powershell
docker compose up -d --build data-engineering silver-gold
docker compose ps -a
```

Kafka uses KRaft and is reachable at `localhost:9092` from the host by default, or at `kafka:19092` from other Compose services. The MinIO API is at `http://localhost:9000` and its console is at `http://localhost:9001`.

### Generate Events

Build the generator and publish a finite batch. The service uses Kafka's internal listener and waits for the topic.

```powershell
docker compose build event-generator
docker compose run --rm -e TOTAL_EVENTS=25 event-generator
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

The [shared event schema](event-generator/schemas/event_schema.json) validates Kafka payloads before publishing and again in Silver. Events carry a top-level `user_id` and an optional top-level `session_id`. Screen views require a screen and may include `properties.duration` in seconds. Purchases require a nonnegative `properties.amount` and a three-letter uppercase `properties.currency`. Silver reads nested IDs as a fallback for older payloads and maps `screen_view` to `view` for Gold.

To exercise the Gold purchase metrics, publish a Silver-compatible example with a fresh event ID:

```powershell
$event = '{"event_id":"smoke-' + [guid]::NewGuid() + '","user_id":"smoke-user","session_id":"smoke-session","event_type":"purchase","device":"Android","timestamp":"' + [DateTime]::UtcNow.ToString('o') + '","properties":{"amount":12.50,"currency":"USD"}}'
$event | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:19092 --topic evenements_app
docker compose logs --tail=100 data-engineering silver-gold
```

Use the MinIO console to check the output under the default `datalake` bucket. Allow the streaming jobs time to process the event.

| Layer | Location | Contents |
| --- | --- | --- |
| Bronze | `bronze/events` | Kafka payload and broker coordinates in Parquet, partitioned by ingestion date |
| Silver | `silver/events` | Normalized Hudi events keyed by event ID. Invalid events retain `is_valid=false` and are keyed by Kafka topic, partition, and offset |
| Gold | `gold/daily-event-metrics` | Hudi aggregates for valid events by event date, type, and currency, including event counts, distinct users and sessions, purchase counts and amounts, and average view duration |

Gold is rebuilt from the committed Silver snapshot after each Silver batch. Bronze and Silver keep separate streaming checkpoints under `checkpoints/`. Stop the stack with `docker compose down`. The named Kafka and MinIO volumes persist across normal stops.

When upgrading an existing stack, the new Kafka volume starts empty unless you migrate the previous broker data. Preserve that data before recreating Kafka if you need to resume an existing Bronze checkpoint. The updated parser applies to incoming Bronze batches. Existing Silver rows are retained as written.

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
