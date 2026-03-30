curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 9ac4d649-6a77-4ddb-9761-bd06888c4cf" \
  -d '{"customer_id":"c1","amount":99.90}'