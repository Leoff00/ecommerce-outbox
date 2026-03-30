# Ecommerce Outbox

Study project for the `Transactional Outbox` pattern using `Go`, `PostgreSQL`, `Kinesis` through `LocalStack`, and an idempotent consumer.

## Overview

The main flow is:

1. The API receives `POST /orders`.
2. The API saves the order in `orders`.
3. In the same transaction, the API saves an event in `outbox_events`.
4. `app-relay` reads pending events and publishes them to Kinesis.
5. `app-consumer` consumes the event and writes to `billing_orders`.

This prevents losing events when the order is already stored in the database but the message has not been published yet.

## Components

- `app-api`: creates orders and stores events in the outbox.
- `app-relay`: publishes pending outbox events to Kinesis.
- `app-consumer`: processes published events.
- `scripts/sql/create.sql`: creates the project tables.
- `docker-compose.yml`: starts PostgreSQL and LocalStack.

## Idempotency

In the API, idempotency uses the `Idempotency-Key` header.

- If the key is missing, the API returns an error.
- If the key already exists in `orders`, the API does not create a new order.
- If the key does not exist, the API creates the order normally.

In the consumer, idempotency is required because the relay may publish the same event more than once.

- The consumer tries to insert the event key into `processed_events`.
- If the key already exists, the event is ignored.
- If it does not exist, the event is processed and persisted.

## How To Run

Start the infrastructure:

```bash
make deploy-infra
```

Run the apps in separate terminals:

```bash
make api
make relay
make consumer
```

Send a sample request:

```bash
make create-req
```

## Database Tables

- `orders`: orders created by the API.
- `outbox_events`: pending and published events.
- `billing_orders`: projection created by the consumer.
- `processed_events`: consumer idempotency control.
