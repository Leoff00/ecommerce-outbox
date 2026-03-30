package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
)

func main() {
	ctx := context.Background()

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
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		headerIdempotencyKey := r.Header.Get("Idempotency-Key")

		var req CreateOrderRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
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
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer tx.Rollback(ctx)

		_, err = tx.Exec(ctx, `
			INSERT INTO orders (id, customer_id, amount, status, request_idempotency_key)
			VALUES ($1, $2, $3, $4, $5)
		`, orderID, req.CustomerID, req.Amount, "CREATED", headerIdempotencyKey)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, idempotency_key, payload, published)
			VALUES ($1, $2, $3, $4, $5, $6, false)
		`, eventID, "order", orderID, "OrderCreated", idempotencyKey, payload)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		log.Printf("Sending payload: %s to relay...", string(payload))

		if err := tx.Commit(ctx); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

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

	return pgxpool.New(ctx, dsn)
}

func hasIdempotencyKey(db *pgxpool.Pool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		headerIdempotencyKey := r.Header.Get("Idempotency-Key")

		if headerIdempotencyKey == "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			msg, _ := json.Marshal(map[string]any{
				"message": "Idempotency key required",
			})
			_, _ = w.Write(msg)
			return
		}

		var existingOrder DBOrderRequest
		err := db.QueryRow(ctx, `
			SELECT id, request_idempotency_key
			FROM orders
			WHERE request_idempotency_key = $1
		`, headerIdempotencyKey).Scan(&existingOrder.Id, &existingOrder.Key)
		if err == nil {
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
			log.Printf("error during exec query: %s", err)
			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		}

		next.ServeHTTP(w, r)
	})
}
