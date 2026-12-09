# Repository Guidelines

## Project Structure

- `event-generator/src/` contains synthetic mobile event and user generators, models, and the Kafka producer. The entry point is `src/main.py`, the event contract is in `event-generator/schemas/event_schema.json`, and unit tests live in `event-generator/tests/`.
- `data-engineering/src/streaming/` contains the Spark jobs. Bronze writes raw Kafka records to Parquet, Silver normalizes events into Hudi, and Gold aggregates valid events. Spark settings live in `data-engineering/conf/`.
- `docker-compose.yml` defines the local stack. GitHub Actions checks live in `.github/workflows/`.

## Build and Run Locally

- From the repository root, run `Copy-Item .env.example .env` for initial setup and set local MinIO credentials. Keep `.env` out of Git.
- Run `docker compose up -d kafka minio-init` to start Kafka and initialize the MinIO bucket. Create the shared topic with `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --create --if-not-exists --topic evenements_app`.
- Run `docker compose up --build data-engineering silver-gold` to build and start the Spark pipeline. The first Spark launch downloads connector JARs. Use `docker compose down` to stop the stack. Podman users can substitute `podman compose`.
- To publish sample events from the host, run `python -m src.main` from `event-generator/` after installing its requirements and setting `KAFKA_BOOTSTRAP_SERVERS` to `localhost:9092` (or your configured external port). Within Compose, use `kafka:19092`.

## Coding Style and Checks

Use four-space Python indentation, `snake_case` for modules and functions, and `PascalCase` for classes. Follow the 100-character Ruff line length. From the root, run `ruff check .` and `ruff format --check .` to match CI. Update the event schema, producer models, and Silver parsing together when the event contract changes.

## Testing

From `event-generator/`, run `python -m pip install -r requirements.txt` and `python -m unittest discover -s tests`. Use `test_*.py` modules and `test_*` methods with `unittest.TestCase`. Mock Kafka in unit tests. For pipeline changes, publish synthetic events and verify Bronze records, Silver validity flags, and Gold aggregates.

## Commits and Pull Requests

Use concise, imperative subjects. History includes scoped prefixes such as `feat(compose): add MinIO and internal Kafka access` and plain subjects such as `Add Silver Hudi processing layer`. Describe the affected components, list verification commands and results, and link related issues when available.
