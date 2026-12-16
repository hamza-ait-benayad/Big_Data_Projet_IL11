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

Set local MinIO credentials in `.env` and keep it out of Git. Start the streaming jobs and their dependencies. Compose waits for Kafka to be healthy, creates `evenements_app`, and initializes the MinIO bucket. Bronze creates its output path. Silver waits up to 300 seconds for that path before starting its file stream. Gold is refreshed separately from the latest committed Silver snapshot.

```powershell
docker compose up -d --build data-engineering silver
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

For a capped local scale check, publish at most 1,000 events:

```powershell
docker compose run --rm -e TOTAL_EVENTS=1000 event-generator
```

At the default rate, generating 1,000 events takes about 3 minutes and 20 seconds.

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
docker compose logs --tail=100 data-engineering silver
```

Allow Bronze and Silver time to process the event. Then refresh Gold once from the committed Silver snapshot:

```powershell
docker compose --profile gold run --rm --build gold-refresh
```

On a memory-limited machine, stop the streaming consumers after they have caught up before running the Gold refresh:

```powershell
docker compose stop --timeout 90 data-engineering kafka silver
docker compose --profile gold run --rm --build gold-refresh
```

Use the MinIO console to check the output under the default `datalake` bucket.

| Layer | Location | Contents |
| --- | --- | --- |
| Bronze | `bronze/events` | Kafka payload and broker coordinates in Parquet, partitioned by ingestion date |
| Silver | `silver/events` | Normalized Hudi events keyed by event ID. Invalid events retain `is_valid=false` and are keyed by Kafka topic, partition, and offset |
| Gold | `gold/daily-event-metrics` | Hudi aggregates for valid events by event date, type, and currency, including event counts, distinct users and sessions, purchase counts and amounts, and average view duration |

To display the schema and a few recent rows from each layer, first build and start the streaming services, publish events, and wait for Silver to commit them. Refresh Gold as described above if it should include those events. Keep the Silver container running for the preview; on a memory-limited machine, stop Kafka and Bronze first:

```powershell
docker compose up -d --build data-engineering silver
docker compose stop --timeout 90 data-engineering kafka
docker compose exec -T silver /opt/spark/bin/spark-submit `
  --driver-memory 1g `
  --master "local[1]" `
  --conf spark.sql.shuffle.partitions=2 `
  --conf spark.jars.ivy=/tmp/.ivy2 `
  /opt/spark/work-dir/src/streaming/preview_layer.py `
  --layer all --limit 5
```

The preview reads Bronze as Parquet and Silver/Gold through Hudi, so it displays the current table snapshots rather than manually combining old Parquet versions. If Silver was stopped for a Gold refresh, restart it with `docker compose start silver` before running the preview. Restart Kafka and Bronze with `docker compose up -d data-engineering` if the streams should continue afterward.

Gold is rebuilt from the committed Silver snapshot when `gold-refresh` runs; it is no longer recomputed for every Silver microbatch. Bronze and Silver keep separate streaming checkpoints under `checkpoints/`. Stop the stack with `docker compose down`. The named Kafka and MinIO volumes persist across normal stops.

When upgrading an existing stack, the new Kafka volume starts empty unless you migrate the previous broker data. Preserve that data before recreating Kafka if you need to resume an existing Bronze checkpoint. The updated parser applies to incoming Bronze batches. Existing Silver rows are retained as written.

## Product analytics, churn, and Superset

Start Kafka, Bronze, and Silver using the commands above. Set `ANALYTICS_DB_PASSWORD`,
`SUPERSET_SECRET_KEY`, and `SUPERSET_ADMIN_PASSWORD` in your local `.env`. Generate a random
Superset secret of at least 32 characters, and keep it stable across restarts so Superset
can decrypt its saved database credentials.

For a churn and retention demo, publish an optional historical dataset through Kafka.
It generates 96 days of activity ending yesterday in UTC by default. Reusing the same
`HISTORY_END_DATE`, `HISTORY_DAYS`, `NUM_USERS`, and `SEED` generates the same event IDs.
Set an explicit end date to replay a demo across multiple days.

```powershell
docker compose build event-generator
docker compose run --rm event-generator python -m src.history
docker compose logs --tail=50 data-engineering silver
```

Once Silver has processed the events, build the Gold snapshots, start Superset, and
provision the dashboard:

```powershell
docker compose --profile analytics run --rm --build product-analytics
docker compose --profile analytics up -d --build --wait superset
docker compose --profile analytics exec superset python /app/il11/provision.py
```

Sign in as `admin` with `SUPERSET_ADMIN_PASSWORD` and open
[IL-11 Mobile App Analytics](http://localhost:8088/superset/dashboard/il11-mobile-analytics/).
The dashboard uses a PostgreSQL copy of the Gold outputs. The Spark job refreshes all
dashboard tables in a single database transaction, and the Superset datasets keep their
IDs on refresh. Run `product-analytics` again when new Silver data is ready.

| Output under `gold/product-analytics/` | Definition |
| --- | --- |
| `daily_activity`, `monthly_activity` | Distinct active users by UTC day and calendar month. Daily activity also includes event and session counts. |
| `cohort_retention` | First observed activity defines the cohort. Day 1, 7, and 30 retention use exact-day returns and include only cohorts old enough to qualify. |
| `screen_views`, `device_activity`, `event_categories` | Daily screen views, active users by device, and event counts by type. For older Silver rows, the job can recover screen and device from the raw event. |
| `churn_risk` | Estimated probability of 30 days of inactivity for each user active in the preceding 30 days. Scores below one third are low, scores from one third to below two thirds are medium, and scores from two thirds are high. |
| `churn_evaluation` | Holdout ROC AUC, PR AUC, observed churn rate, cohort sizes, and the saved MLlib model location. |

The churn model uses a chronological split. The latest observed event date anchors
scoring, the evaluation cutoff is 30 days earlier, and the training cutoff is 60 days
earlier. Each labeled snapshot uses 30 days of activity for features and the following
30 days for labels. Churn dashboard tables are empty if Silver has under 90 days of
history or either labeled split contains a single class. The job still publishes the
product KPIs. Hudi snapshots are written for outputs with rows. Use complete activity days
for the churn demo and read the `as_of` date before interpreting a score.

To inspect the published data directly:

```powershell
docker compose --profile analytics exec analytics-db psql -U analytics -d mobile_analytics -c "SELECT * FROM daily_activity ORDER BY event_date DESC LIMIT 5"
docker compose --profile analytics exec analytics-db psql -U analytics -d mobile_analytics -c "SELECT * FROM churn_evaluation"
```

## Scheduled analytics with Airflow

Start Kafka, Bronze and Silver first and load data as above. Start the local Airflow
service with the same `.env` and Compose project:

```powershell
docker compose --profile analytics up -d --build --wait airflow
docker compose --profile analytics exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Open [Airflow](http://127.0.0.1:8080) and sign in as `admin` with the generated password.
Set `AIRFLOW_PORT` in `.env` if the host port is already in use. The local service uses
Airflow Standalone and persists its metadata, password and logs in the `airflow_home`
volume. Spark connector downloads are cached separately for Airflow.

The `il11_product_analytics` DAG runs daily at **03:00 UTC**, without backfilling missed
dates. It checks the Silver Hudi table in MinIO, runs the existing Spark batch, and
verifies the eight PostgreSQL tables and the published daily activity date. The Spark batch
also checks that Silver has valid events. A transient task failure gets one retry. Bronze
and Silver continue streaming independently.

Use **Trigger DAG** in the Airflow UI or trigger it from the repository root:

```powershell
docker compose --profile analytics exec airflow /opt/airflow-venv/bin/airflow dags trigger il11_product_analytics
```

After the DAG succeeds, reload the existing Superset dashboard to query the refreshed
tables. The manual `product-analytics` command remains available. A database lock prevents
a manual and a scheduled refresh from writing at the same time.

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
