package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/leoff00/ecommerce-outbox/internal/observability"
	"github.com/prometheus/client_golang/prometheus"
)

type OrderCreatedEvent struct {
	EventID        string  `json:"event_id"`
	IdempotencyKey string  `json:"idempotency_key"`
	OrderID        string  `json:"order_id"`
	CustomerID     string  `json:"customer_id"`
	Amount         float64 `json:"amount"`
}

const (
	defaultConsumerWorkers = 10

	stmtInsertProcessedEvent = "consumer_insert_processed_event"
	stmtInsertBillingOrder   = "consumer_insert_billing_order"
)

var (
	consumerSuccessCount uint64
	consumerErrorCount   uint64

	consumerEventsProcessedSuccessTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "consumer_events_processed_success_total",
			Help: "Quantidade de eventos consumidos com sucesso.",
		},
	)
	consumerEventsProcessedErrorTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "consumer_events_processed_error_total",
			Help: "Quantidade de erros ao consumir um evento.",
		},
	)
	consumerEventErrorPercentage = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "consumer_event_error_percentage",
			Help: "Percentual acumulado de erro ao consumir eventos.",
		},
	)
	consumerDuplicateEventsTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "consumer_duplicate_events_total",
			Help: "Total de eventos duplicados ignorados pelo consumidor.",
		},
	)
	consumerRecordProcessingDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "consumer_record_processing_seconds",
			Help:    "Tempo para processar um registro consumido.",
			Buckets: prometheus.DefBuckets,
		},
	)
)

func main() {
	ctx := context.Background()
	observability.MustRegister(
		consumerEventsProcessedSuccessTotal,
		consumerEventsProcessedErrorTotal,
		consumerEventErrorPercentage,
		consumerDuplicateEventsTotal,
		consumerRecordProcessingDuration,
	)
	observability.StartMetricsServer(getEnv("METRICS_ADDR", ":2114"))

	db := mustOpenDB(ctx)
	defer db.Close()

	kinesisClient := mustNewKinesisClient(ctx)
	streamName := getEnv("KINESIS_STREAM", "orders-events")
	workerCount := getEnvAsInt("CONSUMER_WORKERS", defaultConsumerWorkers)

	shardID, err := getFirstShard(ctx, kinesisClient, streamName)
	if err != nil {
		log.Fatal(err)
	}

	iterator, err := getShardIterator(ctx, kinesisClient, streamName, shardID)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("consumer started")

	for {
		out, err := kinesisClient.GetRecords(ctx, &kinesis.GetRecordsInput{
			ShardIterator: aws.String(iterator),
			Limit:         aws.Int32(1000),
		})
		if err != nil {
			log.Printf("ERROR: failed to fetch records: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}

		successCount, duplicateCount, errorCount := processRecordsConcurrently(ctx, db, out.Records, workerCount)
		if len(out.Records) > 0 {
			log.Printf(
				"INFO: consumer batch processed fetched=%d success=%d duplicates=%d errors=%d",
				len(out.Records),
				successCount,
				duplicateCount,
				errorCount,
			)
		}

		if out.NextShardIterator != nil {
			iterator = *out.NextShardIterator
		}

		if len(out.Records) == 0 {
			time.Sleep(2 * time.Second)
		}
	}
}

type recordResult struct {
	err       error
	duplicate bool
	processed bool
}

func processRecordsConcurrently(
	ctx context.Context,
	db *pgxpool.Pool,
	records []types.Record,
	workers int,
) (int, int, int) {
	if len(records) == 0 {
		return 0, 0, 0
	}

	if workers <= 0 {
		workers = 1
	}

	if workers > len(records) {
		workers = len(records)
	}

	jobs := make(chan []byte, len(records))
	results := make(chan recordResult, len(records))
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for raw := range jobs {
				results <- handleRecord(ctx, db, raw)
			}
		}()
	}

	for _, record := range records {
		jobs <- record.Data
	}
	close(jobs)

	wg.Wait()
	close(results)

	successCount := 0
	duplicateCount := 0
	errorCount := 0

	for result := range results {
		switch {
		case result.err != nil:
			errorCount++
			consumerEventsProcessedErrorTotal.Inc()
			atomic.AddUint64(&consumerErrorCount, 1)
			log.Printf("ERROR: failed to process event: %v", result.err)
		case result.duplicate:
			duplicateCount++
			consumerDuplicateEventsTotal.Inc()
		case result.processed:
			successCount++
			consumerEventsProcessedSuccessTotal.Inc()
			atomic.AddUint64(&consumerSuccessCount, 1)
		}
	}

	updateConsumerErrorPercentage()

	return successCount, duplicateCount, errorCount
}

func handleRecord(ctx context.Context, db *pgxpool.Pool, raw []byte) recordResult {
	startedAt := time.Now()
	var event OrderCreatedEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return recordResult{err: err}
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		return recordResult{err: err}
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		_ = tx.Rollback(ctx)
	}()

	cmd, err := tx.Exec(ctx, stmtInsertProcessedEvent, event.EventID, event.IdempotencyKey)
	if err != nil {
		return recordResult{err: err}
	}

	if cmd.RowsAffected() == 0 {
		consumerRecordProcessingDuration.Observe(time.Since(startedAt).Seconds())
		if err := tx.Commit(ctx); err != nil {
			return recordResult{err: err}
		}
		committed = true
		return recordResult{duplicate: true}
	}

	_, err = tx.Exec(ctx, stmtInsertBillingOrder, event.OrderID, event.CustomerID, event.Amount, "CREATED")
	if err != nil {
		return recordResult{err: err}
	}

	if err := tx.Commit(ctx); err != nil {
		return recordResult{err: err}
	}
	committed = true

	consumerRecordProcessingDuration.Observe(time.Since(startedAt).Seconds())

	return recordResult{processed: true}
}

func updateConsumerErrorPercentage() {
	success := atomic.LoadUint64(&consumerSuccessCount)
	errors := atomic.LoadUint64(&consumerErrorCount)
	total := success + errors

	if total == 0 {
		consumerEventErrorPercentage.Set(0)
		return
	}

	consumerEventErrorPercentage.Set((float64(errors) / float64(total)) * 100)
}

func getFirstShard(ctx context.Context, client *kinesis.Client, streamName string) (string, error) {
	out, err := client.DescribeStream(ctx, &kinesis.DescribeStreamInput{
		StreamName: aws.String(streamName),
	})
	if err != nil {
		return "", err
	}

	return *out.StreamDescription.Shards[0].ShardId, nil
}

func getShardIterator(ctx context.Context, client *kinesis.Client, streamName, shardID string) (string, error) {
	out, err := client.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{
		StreamName:        aws.String(streamName),
		ShardId:           aws.String(shardID),
		ShardIteratorType: "TRIM_HORIZON",
	})
	if err != nil {
		return "", err
	}

	return *out.ShardIterator, nil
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

	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if _, err := conn.Prepare(ctx, stmtInsertProcessedEvent, `
			INSERT INTO processed_events (event_id, idempotency_key)
			VALUES ($1, $2)
			ON CONFLICT DO NOTHING
		`); err != nil {
			return err
		}

		if _, err := conn.Prepare(ctx, stmtInsertBillingOrder, `
			INSERT INTO billing_orders (order_id, customer_id, amount, status)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (order_id) DO NOTHING
		`); err != nil {
			return err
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
	)

	kinesisClient := kinesis.NewFromConfig(cfg, func(o *kinesis.Options) {
		o.BaseEndpoint = aws.String("http://localhost:4566")
	})

	if err != nil {
		log.Fatalf("aws config error: %v", err)
	}

	return kinesisClient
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
