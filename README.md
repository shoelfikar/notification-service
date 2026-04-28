# notification-service

Tells a merchant that a payment is paid. The service reads the Kafka topic `payment.events.v1`, signs a notification, and repeats it until the merchant accepts it. To run the whole system, start at [payment-platform](https://github.com/shoelfikar/payment-platform).

The only notification is `payment.paid`. The service does not report refunds. Read them with `GET /v1/payments/{id}`.

## Notification format

The format and the signature follow [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md), which has libraries for many languages.

```http
POST /notifications
content-type: application/json
webhook-id: 0197a3c2-5b1e-7c40-9d2f-6a1b8e4c7d10.paid
webhook-timestamp: 1798443000
webhook-signature: v1,<signature in base64>

{"type":"payment.paid","timestamp":"2026-12-28T07:30:00Z","data":{"payment_id":"0197a3c2-5b1e-7c40-9d2f-6a1b8e4c7d10","order_reference":"INV-3001","amount_idr":48500}}
```

- `timestamp` in the body is the time when the payment became paid.
- `webhook-timestamp` is the time of this delivery. It changes with each repeat.
- `webhook-id` stays the same with each repeat.
- `webhook-signature` has the HMAC-SHA256 of `<webhook-id>.<webhook-timestamp>.<body>`. The key is the part of the secret after `whsec_`, decoded from base64.

## What a receiver must do

1. Check the signature on the bytes that arrived, before you read the JSON.
2. Refuse a `webhook-timestamp` that is more than 5 minutes old. The libraries of Standard Webhooks do it for you.
3. Store the `webhook-id` in the same transaction that marks the order as paid. If the ID is already there, change nothing.
4. Answer with a 2xx status within 15 seconds. Every other answer counts as a failure, also a redirect.

A notification can arrive after the payment expired, because money can arrive late. [cmd/merchant-example](https://github.com/shoelfikar/payment-platform/tree/main/cmd/merchant-example) is a receiver in Go.

## Repeats

The service makes up to ten deliveries. The waits between them are 5 seconds, 5 minutes, 30 minutes, 2 hours, 5 hours, 10 hours, 14 hours, 20 hours, and 24 hours.

- Each wait is up to 10% longer, by chance.
- If the answer has a longer `Retry-After` in seconds, the service waits that long, but at most one day.
- After the tenth failure, the service writes an error to its log and stops.

The service stores each notification in the table `notifications` before it sends it. A merchant that is down does not hold up the Kafka topic.

## Configuration

| Variable | Content |
|---|---|
| `MERCHANT_ID` | The merchant that gets the notifications. It is the name that you used for the API key |
| `MERCHANT_WEBHOOK_URL` | The address of the receiver. Use HTTPS outside the Docker network, because the signature does not hide the content |
| `MERCHANT_WEBHOOK_SECRET` | `whsec_` and 24 to 64 random bytes in base64 |
| `KAFKA_BROKERS` | The address of Kafka, such as `kafka:9092` |
| `DATABASE_URL` | The address of the database `payment_notification`, with the user of the same name |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | The receiver of the traces, such as `http://jaeger:4317`. If it is empty, no trace is sent |

Set all three `MERCHANT_*` variables, or none of them. Without them, payments still work, but nobody gets a notification. The service does not send those notifications later.

The service applies new files in `migrations/` when it starts. `make databases` in payment-platform creates the database and the user.

## Develop

Some tests start Postgres in a container. Without Docker, those tests are skipped.

```bash
make test
make lint
make vuln
docker build -t notification-service .
```
