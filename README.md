# Ecommerce Outbox

Study project for the `Transactional Outbox` pattern using `Go`, `PostgreSQL`, `Kinesis` via `LocalStack`, `Terraform`, and an idempotent consumer with `Prometheus` and `Grafana`.

## Overview

The current flow is:

1. `app-api` receives `POST /orders`.
2. The API validates the `Idempotency-Key` header.
3. In a single database transaction, the API writes the order to `orders` and the integration event to `outbox_events`.
4. `app-relay` claims unpublished outbox records in batches using `FOR UPDATE SKIP LOCKED`.
5. The relay publishes events to the `orders-events` Kinesis stream.
6. After a successful publish, the relay marks the event as published.
7. `app-consumer` reads the stream, guarantees idempotency, and writes the projection to `billing_orders`.

This avoids losing messages when the order is already committed to the database but the broker publish has not happened yet.

## Components

- `app-api`: creates orders, enforces request idempotency, and persists the outbox event in the same transaction.
- `app-relay`: polls the outbox, claims pending rows safely, publishes concurrently to Kinesis, and updates publish state.
- `app-consumer`: consumes records concurrently, ignores duplicates, and persists the billing projection.
- `internal/observability`: shared Prometheus metrics bootstrap.
- `infra/terraform`: provisions the Kinesis stream in LocalStack.
- `observability/prometheus`: Prometheus scrape configuration.
- `observability/grafana`: provisioned datasource and dashboard setup.
- `scripts/sql/create.sql`: bootstrap schema and indexes.
- `scripts/requests/request.sh`: sample request to create an order.
- `scripts/requests/load-test.sh`: simple concurrent load test for the API.

## Idempotency

### API

The API requires the `Idempotency-Key` header on `POST /orders`.

- If the header is missing, the request returns `400 Bad Request`.
- If the key already exists in `orders.request_idempotency_key`, the API returns the previously created order instead of creating a new one.
- If the key is new, the order and outbox event are created normally.

### Consumer

The consumer protects against duplicate delivery from the stream.

- Each consumed event tries to insert its key into `processed_events`.
- If the insert affects `0` rows, the event is considered a duplicate and ignored.
- If the key is new, the consumer writes the projection to `billing_orders`.

## Infrastructure

`docker-compose.yml` starts:

- `postgres` on `localhost:5432`
- `localstack` on `localhost:4566`
- `prometheus` on `localhost:9090`
- `grafana` on `localhost:3000`

`Terraform` creates the Kinesis stream:

- Stream name: `orders-events`
- Region: `us-east-1`

## How To Run

Start the containers:

```bash
make deploy-infra
```

Provision the Kinesis stream in LocalStack:

```bash
make run-tf
```

Or run both steps together:

```bash
make run-infra
```

Run the applications in separate terminals:

```bash
make api
make relay
make consumer
```

Send a sample request:

```bash
make create-req
```

Run a concurrent load test:

```bash
make stress
```

## Endpoints

### Business endpoint

- `POST /orders` on `localhost:8080`

Example:

```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 9ac4d649-6a77-4ddb-9761-bd06888c4cf" \
  -d '{"customer_id":"c1","amount":99.90}'
```

### Metrics endpoints

- `app-api`: `http://localhost:2112/metrics`
- `app-relay`: `http://localhost:2113/metrics`
- `app-consumer`: `http://localhost:2114/metrics`

### Observability UI

- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`
- Default Grafana credentials: `admin` / `admin`

## Main Runtime Settings

The applications use sensible defaults, but these environment variables are supported:

- API: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `DB_MIN_CONNS`, `DB_MAX_CONNS`, `METRICS_ADDR`
- Relay: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `RELAY_DB_MIN_CONNS`, `RELAY_DB_MAX_CONNS`, `RELAY_BATCH_SIZE`, `RELAY_PUBLISH_WORKERS`, `KINESIS_STREAM`, `AWS_REGION`, `AWS_ENDPOINT`, `METRICS_ADDR`
- Consumer: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `CONSUMER_WORKERS`, `KINESIS_STREAM`, `AWS_REGION`, `METRICS_ADDR`

## Database Tables

- `orders`: order write model with request idempotency key.
- `outbox_events`: integration events waiting for publish, in progress, or already published.
- `billing_orders`: projection written by the consumer.
- `processed_events`: idempotency control for consumed events.

## Notes About the Current Implementation

- The relay processes the outbox in batches and publishes records concurrently.
- The consumer also processes stream records concurrently.
- The outbox schema includes a `processing` flag to avoid double-claiming rows while the relay is working.
- Prometheus metrics are exposed by all three Go applications and Grafana is provisioned from the repository.
