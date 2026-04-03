package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	"github.com/shoelfikar/payment-shared/kit/events"
	"github.com/shoelfikar/payment-shared/kit/telemetry"
)

const (
	maxSending   = 16 // at the same time
	idle         = 250 * time.Millisecond
	sendTimeout  = 15 * time.Second
	storeTimeout = 5 * time.Second
	// lease is how long one instance has to send a notification. If it dies,
	// the notification is due again after this time.
	lease   = time.Minute
	maxWait = 24 * time.Hour
)

// waits are the times between tries, as in the example of Standard Webhooks.
// The last try comes three days after the first one.
var waits = []time.Duration{
	5 * time.Second, 5 * time.Minute, 30 * time.Minute, 2 * time.Hour, 5 * time.Hour,
	10 * time.Hour, 14 * time.Hour, 20 * time.Hour, maxWait,
}

// merchant is where notifications go. An empty URL means that nobody wants them.
type merchant struct {
	id, url string
	secret  []byte
}

// merchantFromEnv never puts the address or the secret in an error.
func merchantFromEnv() (merchant, error) {
	m := merchant{id: os.Getenv("MERCHANT_ID"), url: os.Getenv("MERCHANT_WEBHOOK_URL")}
	secret := os.Getenv("MERCHANT_WEBHOOK_SECRET")
	if m.id == "" && m.url == "" && secret == "" {
		return m, nil
	}
	if m.id == "" {
		return m, errors.New("MERCHANT_ID is empty")
	}
	if u, err := url.Parse(m.url); err != nil || u.Host == "" || u.Scheme != "https" && u.Scheme != "http" {
		return m, errors.New("MERCHANT_WEBHOOK_URL must start with https:// or http://")
	}
	encoded, ok := strings.CutPrefix(secret, "whsec_")
	var err error
	m.secret, err = base64.StdEncoding.DecodeString(encoded)
	if !ok || err != nil || len(m.secret) < 24 || len(m.secret) > 64 {
		return m, errors.New("MERCHANT_WEBHOOK_SECRET must be whsec_ and 24 to 64 bytes in base64")
	}
	return m, nil
}

type notifier struct {
	db       *pgxpool.Pool
	merchant merchant
	http     *http.Client
}

func newNotifier(db *pgxpool.Pool, m merchant) *notifier {
	return &notifier{db: db, merchant: m, http: &http.Client{
		Timeout: sendTimeout,
		// The merchant must change the address instead.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

type message struct {
	Type      string    `json:"type"`
	Timestamp time.Time `json:"timestamp"`
	Data      any       `json:"data"`
}

type paidData struct {
	PaymentID      string `json:"payment_id"`
	OrderReference string `json:"order_reference"`
	AmountIDR      int64  `json:"amount_idr"`
}

// paymentEvent stores the notification for an event. deliver sends it, so a
// merchant that is down does not hold up the queue.
func (n *notifier) paymentEvent(ctx context.Context, e events.Event) (func(pgx.Tx) error, error) {
	var in paymentv1.PaymentEvent
	if err := proto.Unmarshal(e.Value, &in); err != nil {
		return nil, err
	}
	ctx = telemetry.With(ctx, "payment_id", in.GetPaymentId())
	m := message{Timestamp: in.GetOccurredAt().AsTime()}
	switch kind := in.GetKind().(type) {
	case *paymentv1.PaymentEvent_Paid:
		m.Type = "payment.paid"
		m.Data = paidData{in.GetPaymentId(), kind.Paid.GetOrderReference(), kind.Paid.GetAmountIdr()}
	default:
		slog.WarnContext(ctx, "skipped a kind of event that this version does not know")
		return nil, nil
	}
	if n.merchant.url == "" || in.GetMerchantId() != n.merchant.id {
		slog.WarnContext(ctx, "the merchant has no address for notifications", "merchant_id", in.GetMerchantId())
		return nil, nil
	}
	body, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	header := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, header)
	return func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO notifications (event_id, payment_id, body, traceparent) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
			e.ID, in.GetPaymentId(), body, header["traceparent"])
		return err
	}, nil
}

type notification struct {
	eventID, paymentID, traceparent string
	body                            []byte
	tries                           int
}

// claim returns the notification that waits longest, or nil if none is due.
func (n *notifier) claim(ctx context.Context) (*notification, error) {
	c := &notification{}
	err := n.db.QueryRow(ctx, `UPDATE notifications SET next_try_at = clock_timestamp() + $1::interval
		WHERE event_id = (SELECT event_id FROM notifications WHERE next_try_at <= clock_timestamp() ORDER BY next_try_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING event_id, payment_id, traceparent, body, tries`, lease).Scan(&c.eventID, &c.paymentID, &c.traceparent, &c.body, &c.tries)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return c, err
}

// deliver sends the notifications until ctx ends. Every instance may run it.
func (n *notifier) deliver(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, maxSending)
	for {
		wait := time.Duration(0)
		slots <- struct{}{}
		c, err := n.claim(ctx)
		if err == nil && c != nil {
			wg.Go(func() {
				defer func() { <-slots }()
				n.try(ctx, c)
			})
		} else {
			<-slots
			wait = idle
			if err != nil && ctx.Err() == nil {
				slog.ErrorContext(ctx, "cannot read the notifications", "err", err)
				wait = time.Second
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

// try sends a notification once and stores the result.
func (n *notifier) try(ctx context.Context, c *notification) {
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": c.traceparent})
	ctx, span := otel.Tracer("notification-service").Start(ctx, "notify merchant", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	ctx = telemetry.With(telemetry.With(ctx, "payment_id", c.paymentID), "event_id", c.eventID)
	// A shutdown must not cut off a request that the merchant may have handled.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendTimeout+storeTimeout)
	defer cancel()

	asked, err := n.send(ctx, c)
	log := slog.With("try", c.tries+1)
	var next *time.Duration
	reason := ""
	switch {
	case err == nil:
		log.InfoContext(ctx, "merchant notified")
	case c.tries < len(waits):
		span.RecordError(err)
		reason = err.Error()
		// Some time is added, so that waiting notifications do not all come at once.
		wait := max(waits[c.tries], asked)
		next = new(wait + rand.N(wait/10))
		log.WarnContext(ctx, "the merchant did not take a notification", "err", err, "next_try_in", next.Round(time.Second).String())
	default:
		span.RecordError(err)
		reason = err.Error()
		log.ErrorContext(ctx, "gave up on a notification, the merchant does not know about it", "err", err)
	}
	// If this fails, the notification is sent again. The merchant knows its ID.
	if _, err := n.db.Exec(ctx, `UPDATE notifications SET tries = tries + 1, last_error = $2, next_try_at = clock_timestamp() + $3::interval,
			delivered_at = CASE WHEN $4 THEN clock_timestamp() END WHERE event_id = $1 AND delivered_at IS NULL`,
		c.eventID, reason, next, err == nil); err != nil {
		slog.ErrorContext(ctx, "cannot store the result of a notification", "err", err)
	}
}

// send returns nil only if the merchant answered 2xx. asked is the time that
// the merchant wants us to wait, or zero.
func (n *notifier) send(ctx context.Context, c *notification) (asked time.Duration, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.merchant.url, bytes.NewReader(c.body))
	if err != nil {
		return 0, errors.New("the address is broken")
	}
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "payment-platform")
	req.Header.Set("Webhook-Id", c.eventID)
	req.Header.Set("Webhook-Timestamp", timestamp)
	req.Header.Set("Webhook-Signature", sign(n.merchant.secret, c.eventID, timestamp, c.body))
	res, err := n.http.Do(req)
	if err != nil {
		// The address may hold a secret, so it must not get into the log.
		if e, ok := errors.AsType[*url.Error](err); ok {
			err = e.Err
		}
		return 0, err
	}
	defer res.Body.Close()
	// Reading a little lets the connection be used again.
	_, _ = io.CopyN(io.Discard, res.Body, 64<<10)
	if res.StatusCode/100 == 2 {
		return 0, nil
	}
	if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
		asked = time.Duration(min(s, int(maxWait/time.Second))) * time.Second
	}
	return asked, fmt.Errorf("the merchant answered %d", res.StatusCode)
}

// sign follows https://github.com/standard-webhooks/standard-webhooks.
func sign(secret []byte, id, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	fmt.Fprintf(mac, "%s.%s.%s", id, timestamp, body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}
