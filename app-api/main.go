package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/leoff00/ecommerce-outbox/internal/observability"
	"github.com/prometheus/client_golang/prometheus"
)

type CreateOrderRequest struct {
	CustomerID string  `json:"customer_id"`
	Amount     float64 `json:"amount"`
}

type DBOrderRequest struct {
	Key string `json:"request_idempotency_key"`
	Id  string `json:"id"`
}

const (
	ORDER_CREATED_EVENT = "order-created"

	stmtInsertOrder          = "insert_order"
	stmtInsertOutboxEvent    = "insert_outbox_event"
	stmtSelectOrderByIdemKey = "select_order_by_idempotency_key"
)

var (
	apiOrdersRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "api_orders_requests_total",
			Help: "Total de requisicoes recebidas pela API de pedidos.",
		},
		[]string{"status"},
	)
	apiOrderProcessingDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "api_order_processing_seconds",
			Help:    "Tempo de processamento das requisicoes de criacao de pedido.",
			Buckets: prometheus.DefBuckets,
		},
	)
	apiOrdersCreatedTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "api_orders_created_total",
			Help: "Total de pedidos criados com sucesso.",
		},
	)
)

func main() {
	ctx := context.Background()
	observability.MustRegister(
		apiOrdersRequestsTotal,
		apiOrderProcessingDuration,
		apiOrdersCreatedTotal,
	)
	observability.StartMetricsServer(getEnv("METRICS_ADDR", ":2112"))

	dbPort, _ := strconv.Atoi(getEnv("DB_PORT", "5432"))
	db, err := newDB(
		ctx,
		getEnv("DB_HOST", "localhost"),
		dbPort,
		getEnv("DB_USER", "appuser"),
		getEnv("DB_PASSWORD", "apppassword"),
		getEnv("DB_NAME", "appdb"),
	)

	if err != nil {
		log.Fatal(err)
	}

	defer db.Close()

	createOrderHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		startedAt := time.Now()
		log.Printf("INFO: request received method:=%s route=%s", r.Method, r.URL.Path)

		if r.Method != http.MethodPost {
			apiOrdersRequestsTotal.WithLabelValues("method_not_allowed").Inc()
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		headerIdempotencyKey := r.Header.Get("Idempotency-Key")

		var req CreateOrderRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			apiOrdersRequestsTotal.WithLabelValues("bad_request").Inc()
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		orderID := uuid.New()
		eventID := uuid.New()

		idempotencyKey := "order-created:" + orderID.String()

		payload, _ := json.Marshal(map[string]any{
			"event_id":        eventID.String(),
			"order_id":        orderID.String(),
			"idempotency_key": idempotencyKey,
			"customer_id":     req.CustomerID,
			"amount":          req.Amount,
			"status":          "CREATED",
		})

		tx, err := db.Begin(ctx)
		if err != nil {
			apiOrdersRequestsTotal.WithLabelValues("db_error").Inc()
			log.Printf("ERROR: failed to initiate transaction: %v", err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		committed := false

		defer func() {
			if committed {
				return
			}

			if rollbackErr := tx.Rollback(ctx); rollbackErr != nil && rollbackErr != pgx.ErrTxClosed {
				log.Printf("ERROR: failed to rollback transaction order_id=%s: %v", orderID, rollbackErr)
			}
		}()

		_, err = tx.Exec(
			ctx,
			stmtInsertOrder,
			orderID,
			req.CustomerID,
			req.Amount,
			"CREATED",
			headerIdempotencyKey,
		)
		if err != nil {
			apiOrdersRequestsTotal.WithLabelValues("db_error").Inc()
			log.Printf("ERROR: failed to insert order order_id=%s: %v", orderID, err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		_, err = tx.Exec(
			ctx,
			stmtInsertOutboxEvent,
			eventID,
			"order",
			orderID,
			"OrderCreated",
			idempotencyKey,
			payload,
		)
		if err != nil {
			apiOrdersRequestsTotal.WithLabelValues("db_error").Inc()
			log.Printf("ERROR: failed to insert event into outbox event_id=%s: %v", eventID, err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		if err := tx.Commit(ctx); err != nil {
			apiOrdersRequestsTotal.WithLabelValues("db_error").Inc()
			log.Printf("ERROR: failed to commit transaction order_id=%s: %v", orderID, err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		committed = true

		apiOrdersCreatedTotal.Inc()
		apiOrdersRequestsTotal.WithLabelValues("success").Inc()
		apiOrderProcessingDuration.Observe(time.Since(startedAt).Seconds())
		log.Printf("INFO: transaction committed successfully order_id=%s event_id=%s", orderID, eventID)
		log.Printf("INFO: request processed successfully order_id=%s event_id=%s", orderID, eventID)

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"order_id": orderID.String(),
			"status":   "created",
		})
	})

	http.Handle("/orders", hasIdempotencyKey(db, createOrderHandler))

	log.Println("api listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func getEnv(k, def string) string {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	return v
}

func newDB(ctx context.Context, host string, port int, user, password, dbname string) (*pgxpool.Pool, error) {
	dsn := fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable",
		user, password, host, port, dbname,
	)

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}

	config.MinConns = int32(getEnvAsInt("DB_MIN_CONNS", "20"))
	config.MaxConns = int32(getEnvAsInt("DB_MAX_CONNS", "50"))
	config.MaxConnIdleTime = 5 * time.Minute
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if _, err := conn.Prepare(ctx, stmtInsertOrder, `
			INSERT INTO orders (id, customer_id, amount, status, request_idempotency_key)
			VALUES ($1, $2, $3, $4, $5)
		`); err != nil {
			return err
		}

		if _, err := conn.Prepare(ctx, stmtInsertOutboxEvent, `
			INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, idempotency_key, payload, published)
			VALUES ($1, $2, $3, $4, $5, $6, false)
		`); err != nil {
			return err
		}

		if _, err := conn.Prepare(ctx, stmtSelectOrderByIdemKey, `
			SELECT id, request_idempotency_key
			FROM orders
			WHERE request_idempotency_key = $1
		`); err != nil {
			return err
		}

		return nil
	}

	return pgxpool.NewWithConfig(ctx, config)
}

func getEnvAsInt(k, def string) int {
	v, err := strconv.Atoi(getEnv(k, def))
	if err != nil {
		return mustAtoi(def)
	}

	return v
}

func mustAtoi(v string) int {
	n, err := strconv.Atoi(v)
	if err != nil {
		panic(err)
	}

	return n
}

func hasIdempotencyKey(db *pgxpool.Pool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		headerIdempotencyKey := r.Header.Get("Idempotency-Key")

		if headerIdempotencyKey == "" {
			apiOrdersRequestsTotal.WithLabelValues("missing_idempotency_key").Inc()
			log.Printf("INFO: request rejected without idempotency key rota=%s", r.URL.Path)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			msg, _ := json.Marshal(map[string]any{
				"message": "Idempotency key required",
			})
			_, _ = w.Write(msg)
			return
		}

		var existingOrder DBOrderRequest
		err := db.QueryRow(ctx, stmtSelectOrderByIdemKey, headerIdempotencyKey).Scan(&existingOrder.Id, &existingOrder.Key)
		if err == nil {
			apiOrdersRequestsTotal.WithLabelValues("idempotent_replay").Inc()
			log.Printf("INFO: idempotent request reused order_id=%s", existingOrder.Id)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			msg, _ := json.Marshal(map[string]any{
				"message":  "Order already created",
				"order_id": existingOrder.Id,
				"status":   "created",
			})
			w.Write(msg)
			return
		}

		if err != pgx.ErrNoRows {
			apiOrdersRequestsTotal.WithLabelValues("db_error").Inc()
			log.Printf("ERROR: failed to query idempotency: %v", err)
			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		}

		next.ServeHTTP(w, r)
	})
}
