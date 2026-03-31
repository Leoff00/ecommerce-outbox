package main

import (
	"context"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/leoff00/ecommerce-outbox/internal/observability"
	"github.com/prometheus/client_golang/prometheus"
)

type OutboxEvent struct {
	ID             uuid.UUID
	IdempotencyKey string
	EventType      string
	Payload        []byte
}

const (
	idlePollInterval            = 5 * time.Second
	pendingMetricsRefreshWindow = 30 * time.Second
	defaultBatchSize            = 500
	defaultPublishWorkers       = 20
	defaultRelayMinConns        = 10
	defaultRelayMaxConns        = 50

	stmtClaimBatch         = "relay_claim_batch"
	stmtMarkPublished      = "relay_mark_published"
	stmtReleaseClaims      = "relay_release_claims"
	stmtCountPendingEvents = "relay_count_pending_events"
)

var (
	relayPublishedEventsTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "relay_published_events_total",
			Help: "Total de eventos publicados pelo relay.",
		},
	)
	relayPublishFailuresTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "relay_publish_failures_total",
			Help: "Total de falhas ao publicar eventos no stream.",
		},
	)
	relayOutboxPendingEvents = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "relay_outbox_pending_events",
			Help: "Quantidade de eventos pendentes no outbox.",
		},
	)
	relayBatchProcessingDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "relay_batch_processing_seconds",
			Help:    "Tempo de processamento de cada lote do relay.",
			Buckets: prometheus.DefBuckets,
		},
	)
)

func main() {
	ctx := context.Background()
	observability.MustRegister(
		relayPublishedEventsTotal,
		relayPublishFailuresTotal,
		relayOutboxPendingEvents,
		relayBatchProcessingDuration,
	)
	observability.StartMetricsServer(getEnv("METRICS_ADDR", ":2113"))
	db := mustOpenDB(ctx)
	defer db.Close()
	ensureRelaySchema(ctx, db)

	kinesisClient := mustNewKinesisClient(ctx)
	streamName := getEnv("KINESIS_STREAM", "orders-events")
	batchSize := getEnvAsInt("RELAY_BATCH_SIZE", defaultBatchSize)
	publishWorkers := getEnvAsInt("RELAY_PUBLISH_WORKERS", defaultPublishWorkers)

	log.Println("relay started")
	lastPendingMetricsUpdate := time.Time{}

	for {
		if time.Since(lastPendingMetricsUpdate) >= pendingMetricsRefreshWindow {
			updatePendingEventsMetric(ctx, db)
			lastPendingMetricsUpdate = time.Now()
		}

		processed, err := processBatch(ctx, db, kinesisClient, streamName, batchSize, publishWorkers)
		if err != nil {
			log.Printf("ERROR: relay batch processing failed: %v", err)
			time.Sleep(idlePollInterval)
			continue
		}

		if processed == 0 {
			time.Sleep(idlePollInterval)
		}
	}
}

func processBatch(
	ctx context.Context,
	db *pgxpool.Pool,
	kinesisClient *kinesis.Client,
	streamName string,
	batchSize int,
	publishWorkers int,
) (int, error) {
	startedAt := time.Now()
	events, err := claimBatch(ctx, db, batchSize)
	if err != nil {
		return 0, err
	}

	if len(events) == 0 {
		return 0, nil
	}

	successIDs, failedIDs := publishEventsConcurrently(ctx, kinesisClient, streamName, events, publishWorkers)

	if err := markPublished(ctx, db, successIDs); err != nil {
		return 0, err
	}

	if err := releaseClaims(ctx, db, failedIDs); err != nil {
		return 0, err
	}

	relayPublishedEventsTotal.Add(float64(len(successIDs)))
	relayPublishFailuresTotal.Add(float64(len(failedIDs)))
	relayBatchProcessingDuration.Observe(time.Since(startedAt).Seconds())
	log.Printf(
		"INFO: relay batch processed claimed=%d published=%d failed=%d duration_ms=%d",
		len(events),
		len(successIDs),
		len(failedIDs),
		time.Since(startedAt).Milliseconds(),
	)

	return len(events), nil
}

func claimBatch(ctx context.Context, db *pgxpool.Pool, batchSize int) ([]OutboxEvent, error) {
	rows, err := db.Query(ctx, stmtClaimBatch, batchSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events := make([]OutboxEvent, 0, batchSize)
	for rows.Next() {
		var event OutboxEvent
		if err := rows.Scan(&event.ID, &event.IdempotencyKey, &event.EventType, &event.Payload); err != nil {
			return nil, err
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return events, nil
}

func claimBatchSQL() string {
	return `
		WITH claimable AS (
			SELECT id
			FROM outbox_events
			WHERE published = false
			  AND processing = false
			ORDER BY created_at, id
			LIMIT $1
			FOR UPDATE SKIP LOCKED
			)
			UPDATE outbox_events AS o
			SET processing = true
			FROM claimable
			WHERE o.id = claimable.id
			RETURNING o.id, o.idempotency_key, o.event_type, o.payload
	`
}

type publishResult struct {
	eventID        uuid.UUID
	idempotencyKey string
	err            error
}

func publishEventsConcurrently(
	ctx context.Context,
	kinesisClient *kinesis.Client,
	streamName string,
	events []OutboxEvent,
	workers int,
) ([]uuid.UUID, []uuid.UUID) {
	if len(events) == 0 {
		return nil, nil
	}

	if workers <= 0 {
		workers = 1
	}

	if workers > len(events) {
		workers = len(events)
	}

	jobs := make(chan OutboxEvent, len(events))
	results := make(chan publishResult, len(events))
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for event := range jobs {
				_, err := kinesisClient.PutRecord(ctx, &kinesis.PutRecordInput{
					StreamName:   aws.String(streamName),
					Data:         event.Payload,
					PartitionKey: aws.String(event.ID.String()),
				})
				results <- publishResult{
					eventID:        event.ID,
					idempotencyKey: event.IdempotencyKey,
					err:            err,
				}
			}
		}()
	}

	for _, event := range events {
		jobs <- event
	}
	close(jobs)

	wg.Wait()
	close(results)

	successIDs := make([]uuid.UUID, 0, len(events))
	failedIDs := make([]uuid.UUID, 0)

	for result := range results {
		if result.err != nil {
			failedIDs = append(failedIDs, result.eventID)
			log.Printf(
				"ERROR: failed to publish event_id=%s idempotency_key=%s error=%v",
				result.eventID,
				result.idempotencyKey,
				result.err,
			)
			continue
		}

		successIDs = append(successIDs, result.eventID)
	}

	return successIDs, failedIDs
}

func markPublished(ctx context.Context, db *pgxpool.Pool, eventIDs []uuid.UUID) error {
	if len(eventIDs) == 0 {
		return nil
	}

	_, err := db.Exec(ctx, stmtMarkPublished, uuidStrings(eventIDs))
	if err != nil {
		log.Printf("ERROR: failed to mark published events count=%d error=%v", len(eventIDs), err)
	}

	return err
}

func releaseClaims(ctx context.Context, db *pgxpool.Pool, eventIDs []uuid.UUID) error {
	if len(eventIDs) == 0 {
		return nil
	}

	_, err := db.Exec(ctx, stmtReleaseClaims, uuidStrings(eventIDs))
	if err != nil {
		log.Printf("ERROR: failed to release event claims count=%d error=%v", len(eventIDs), err)
	}

	return err
}

func uuidStrings(ids []uuid.UUID) []string {
	values := make([]string, 0, len(ids))
	for _, id := range ids {
		values = append(values, id.String())
	}

	return values
}

func updatePendingEventsMetric(ctx context.Context, db *pgxpool.Pool) {
	var pendingCount int
	if err := db.QueryRow(ctx, stmtCountPendingEvents).Scan(&pendingCount); err != nil {
		log.Printf("ERROR: failed to refresh pending outbox metric: %v", err)
		return
	}

	relayOutboxPendingEvents.Set(float64(pendingCount))
}

func ensureRelaySchema(ctx context.Context, db *pgxpool.Pool) {
	statements := []string{
		`ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS processing BOOLEAN NOT NULL DEFAULT FALSE`,
		`CREATE INDEX IF NOT EXISTS idx_outbox_claimable ON outbox_events (published, processing, created_at)`,
		`UPDATE outbox_events SET processing = false WHERE published = false AND processing = true`,
	}

	for _, stmt := range statements {
		if _, err := db.Exec(ctx, stmt); err != nil {
			log.Fatalf("relay schema setup error: %v", err)
		}
	}
}

func mustOpenDB(ctx context.Context) *pgxpool.Pool {
	host := getEnv("DB_HOST", "localhost")
	port, _ := strconv.Atoi(getEnv("DB_PORT", "5432"))
	user := getEnv("DB_USER", "appuser")
	password := getEnv("DB_PASSWORD", "apppassword")
	dbname := getEnv("DB_NAME", "appdb")

	dsn := "postgres://" + user + ":" + password + "@" + host + ":" + strconv.Itoa(port) + "/" + dbname + "?sslmode=disable"

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		log.Fatalf("db connection error: %v", err)
	}

	config.MinConns = int32(getEnvAsInt("RELAY_DB_MIN_CONNS", defaultRelayMinConns))
	config.MaxConns = int32(getEnvAsInt("RELAY_DB_MAX_CONNS", defaultRelayMaxConns))
	config.MaxConnIdleTime = 5 * time.Minute
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		statements := map[string]string{
			stmtClaimBatch: claimBatchSQL(),
			stmtMarkPublished: `
				UPDATE outbox_events
				SET published = true,
				    published_at = NOW(),
				    processing = false
				WHERE id = ANY($1::uuid[])
			`,
			stmtReleaseClaims: `
				UPDATE outbox_events
				SET processing = false
				WHERE id = ANY($1::uuid[])
			`,
			stmtCountPendingEvents: `
				SELECT COUNT(*)
				FROM outbox_events
				WHERE published = false
			`,
		}

		for name, sql := range statements {
			if _, err := conn.Prepare(ctx, name, sql); err != nil {
				return err
			}
		}

		return nil
	}

	db, err := pgxpool.NewWithConfig(ctx, config)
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

func getEnvAsInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}

	value, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}

	return value
}
