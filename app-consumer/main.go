package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/jackc/pgx/v5/pgxpool"
)

type OrderCreatedEvent struct {
	EventID        string  `json:"event_id"`
	IdempotencyKey string  `json:"idempotency_key"`
	EventType      string  `json:"event_type"`
	OrderID        string  `json:"order_id"`
	CustomerID     string  `json:"customer_id"`
	Amount         float64 `json:"amount"`
}

func main() {
	ctx := context.Background()

	db := mustOpenDB(ctx)
	defer db.Close()

	kinesisClient := mustNewKinesisClient(ctx)
	streamName := getEnv("KINESIS_STREAM", "orders-events")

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
			Limit:         aws.Int32(100),
		})
		if err != nil {
			log.Printf("get records error: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}

		for _, record := range out.Records {

			if err := handleRecord(ctx, db, record.Data); err != nil {
				log.Printf("handle record error: %v", err)
			}
		}

		if out.NextShardIterator != nil {
			iterator = *out.NextShardIterator
		}

		if len(out.Records) == 0 {
			time.Sleep(2 * time.Second)
		}
	}
}

func handleRecord(ctx context.Context, db *pgxpool.Pool, raw []byte) error {
	var event OrderCreatedEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return err
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	cmd, err := tx.Exec(ctx, `
		INSERT INTO processed_events (event_id, idempotency_key)
		VALUES ($1, $2)
		ON CONFLICT DO NOTHING
	`, event.EventID, event.IdempotencyKey)
	if err != nil {
		return err
	}

	if cmd.RowsAffected() == 0 {
		log.Printf("duplicate event ignored: %s", event.IdempotencyKey)
		return tx.Commit(ctx)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO billing_orders (order_id, customer_id, amount, status)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (order_id) DO NOTHING
	`, event.OrderID, event.CustomerID, event.Amount, "CREATED")
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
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
