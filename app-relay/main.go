package main

import (
	"context"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type OutboxEvent struct {
	ID             uuid.UUID
	IdempotencyKey string
	EventType      string
	Payload        []byte
}

const (
	POLL_INTERVAL = 5 * time.Second
	BATCH_SIZE    = 200
)

func main() {
	ctx := context.Background()
	db := mustOpenDB(ctx)
	defer db.Close()

	kinesisClient := mustNewKinesisClient(ctx)
	streamName := getEnv("KINESIS_STREAM", "orders-events")

	log.Println("relay started")

	for {
		processed, err := processBatch(ctx, db, kinesisClient, streamName, BATCH_SIZE)
		if err != nil {
			log.Printf("process batch error: %v", err)
			time.Sleep(POLL_INTERVAL)
			continue
		}

		if processed == 0 {
			time.Sleep(POLL_INTERVAL)
		}
	}
}

func processBatch(
	ctx context.Context,
	db *pgxpool.Pool,
	kinesisClient *kinesis.Client,
	streamName string,
	batchSize int,
) (int, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, idempotency_key, event_type, payload
		FROM outbox_events
		WHERE published = false
		ORDER BY created_at, id
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, batchSize)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	events := make([]OutboxEvent, 0, batchSize)

	for rows.Next() {
		var e OutboxEvent
		if err := rows.Scan(&e.ID, &e.IdempotencyKey, &e.EventType, &e.Payload); err != nil {
			return 0, err
		}
		events = append(events, e)
	}

	if err := rows.Err(); err != nil {
		return 0, err
	}

	if len(events) == 0 {
		if err := tx.Commit(ctx); err != nil {
			return 0, err
		}
		return 0, nil
	}

	for _, event := range events {

		_, err := kinesisClient.PutRecord(ctx, &kinesis.PutRecordInput{
			StreamName:   aws.String(streamName),
			Data:         event.Payload,
			PartitionKey: aws.String(event.ID.String()),
		})
		if err != nil {
			log.Printf(
				"failed to publish event_id=%s idempotency_key=%s error=%v",
				event.ID, event.IdempotencyKey, err)
			continue
		}
		_, err = tx.Exec(ctx, `
			UPDATE outbox_events
			SET published = true,
			    published_at = NOW()
			WHERE id = $1
		`, event.ID)

		if err != nil {
			log.Printf(
				"failed to mark published event_id=%s idempotency_key=%s error=%v",
				event.ID, event.IdempotencyKey, err)
			continue
		}

		log.Printf("published event_id=%s idempotency_key=%s type=%s",
			event.ID, event.IdempotencyKey, event.EventType)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}

	return len(events), nil
}

func mustOpenDB(ctx context.Context) *pgxpool.Pool {
	host := getEnv("DB_HOST", "localhost")
	port, _ := strconv.Atoi(getEnv("DB_PORT", "5432"))
	user := getEnv("DB_USER", "appuser")
	password := getEnv("DB_PASSWORD", "apppassword")
	dbname := getEnv("DB_NAME", "appdb")

	dsn := "postgres://" + user + ":" + password + "@" + host + ":" + strconv.Itoa(port) + "/" + dbname + "?sslmode=disable"

	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatalf("db connection error: %v", err)
	}

	if err := db.Ping(ctx); err != nil {
		log.Fatalf("db ping error: %v", err)
	}

	return db
}

func mustNewKinesisClient(ctx context.Context) *kinesis.Client {
	cfg, err := awsconfig.LoadDefaultConfig(
		ctx,
		awsconfig.WithRegion(getEnv("AWS_REGION", "us-east-1")),
		awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider("test", "test", ""),
		),
		awsconfig.WithBaseEndpoint(getEnv("AWS_ENDPOINT", "http://localhost:4566")),
	)
	if err != nil {
		log.Fatalf("aws config error: %v", err)
	}

	return kinesis.NewFromConfig(cfg)
}

func getEnv(key, fallback string) string {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	return v
}
