package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	"github.com/shoelfikar/payment-shared/kit/db"
	"github.com/shoelfikar/payment-shared/kit/events"
)

// The secret and the signature come from the tests of the Go library of
// Standard Webhooks, so this checks us against code that is not ours.
const exampleSecret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"

func key(t *testing.T) []byte {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(exampleSecret, "whsec_"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSign(t *testing.T) {
	got := sign(key(t), "msg_p5jXN8AQM9LWM0D4loKWxJek", "1614265330", []byte(`{"test": 2432232314}`))
	if want := "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestMerchantFromEnv(t *testing.T) {
	long := "whsec_" + base64.StdEncoding.EncodeToString(make([]byte, 65))
	for name, c := range map[string]struct {
		id, url, secret string
		ok              bool
	}{
		"nothing is set":     {"", "", "", true},
		"complete":           {"demo", "https://shop.example/hook", exampleSecret, true},
		"no merchant":        {"", "https://shop.example/hook", exampleSecret, false},
		"no address":         {"demo", "", exampleSecret, false},
		"no secret":          {"demo", "https://shop.example/hook", "", false},
		"wrong scheme":       {"demo", "ftp://shop.example/hook", exampleSecret, false},
		"no host":            {"demo", "https:///hook", exampleSecret, false},
		"no prefix":          {"demo", "https://shop.example/hook", exampleSecret[6:], false},
		"not base64":         {"demo", "https://shop.example/hook", "whsec_!", false},
		"secret is short":    {"demo", "https://shop.example/hook", "whsec_c2hvcnQ=", false},
		"secret is too long": {"demo", "https://shop.example/hook", long, false},
	} {
		t.Setenv("MERCHANT_ID", c.id)
		t.Setenv("MERCHANT_WEBHOOK_URL", c.url)
		t.Setenv("MERCHANT_WEBHOOK_SECRET", c.secret)
		m, err := merchantFromEnv()
		if (err == nil) != c.ok {
			t.Errorf("%s: err = %v", name, err)
		}
		if err != nil && (c.secret != "" && strings.Contains(err.Error(), c.secret) || strings.Contains(err.Error(), "shop.example")) {
			t.Errorf("%s: the error shows a setting: %v", name, err)
		}
		if err == nil && m.url != c.url {
			t.Errorf("%s: url = %q", name, m.url)
		}
	}
}

// paid has the shape of the event that payment-service writes.
func paid(t *testing.T, id, merchantID string) events.Event {
	t.Helper()
	value, err := proto.Marshal(&paymentv1.PaymentEvent{
		EventId: id + ".paid", PaymentId: id, MerchantId: merchantID, OccurredAt: timestamppb.New(time.Date(2026, 12, 28, 7, 30, 0, 0, time.UTC)),
		Kind: &paymentv1.PaymentEvent_Paid{Paid: &paymentv1.PaymentPaid{OrderReference: "INV-" + id, AmountIdr: 48500}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return events.Event{ID: id + ".paid", Topic: events.PaymentEvents, Key: id, Value: value}
}

type received struct {
	header http.Header
	body   string
}

// shop is a merchant that answers what a test tells it to.
type shop struct {
	*httptest.Server
	mu     sync.Mutex
	got    []received
	answer func(w http.ResponseWriter, r *http.Request)
}

func openShop(t *testing.T) *shop {
	s := &shop{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.got = append(s.got, received{r.Header, string(body)})
		answer := s.answer
		s.mu.Unlock()
		if answer != nil {
			answer(w, r)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *shop) requests() []received {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.got
}

func status(code int) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }
}

// TestNotifications needs Docker. It is skipped only if there is none and
// DOCKER_HOST does not ask for one.
func TestNotifications(t *testing.T) {
	if os.Getenv("DOCKER_HOST") == "" {
		testcontainers.SkipIfProviderIsNotHealthy(t)
	}
	c, err := postgres.Run(t.Context(), "postgres:17.5-alpine", postgres.BasicWaitStrategies(), testcontainers.WithCmdArgs("-c", "fsync=off"))
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	address, err := c.ConnectionString(t.Context(), "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DATABASE_URL", address)
	pool, err := db.Open(t.Context(), migrations)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	setup := func(t *testing.T, s *shop) *notifier {
		t.Helper()
		if _, err := pool.Exec(t.Context(), `TRUNCATE notifications`); err != nil {
			t.Fatal(err)
		}
		return newNotifier(pool, merchant{id: "demo", url: s.URL + "/hook?token=in-the-address", secret: key(t)})
	}
	apply := func(t *testing.T, n *notifier, e events.Event) {
		t.Helper()
		do, err := n.paymentEvent(t.Context(), e)
		if err != nil {
			t.Fatal(err)
		}
		if do == nil {
			return
		}
		if err := pgx.BeginFunc(t.Context(), pool, do); err != nil {
			t.Fatal(err)
		}
	}
	// next claims and sends the notification that is due, if there is one.
	next := func(t *testing.T, n *notifier) bool {
		t.Helper()
		c, err := n.claim(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if c != nil {
			n.try(t.Context(), c)
		}
		return c != nil
	}
	skipWait := func(t *testing.T) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), `UPDATE notifications SET next_try_at = now() WHERE next_try_at IS NOT NULL`); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("a paid payment becomes one signed request", func(t *testing.T) {
		s := openShop(t)
		n := setup(t, s)
		apply(t, n, paid(t, "p1", "demo"))
		if !next(t, n) || next(t, n) {
			t.Fatal("want exactly one notification")
		}
		got := s.requests()
		if len(got) != 1 {
			t.Fatalf("%d requests", len(got))
		}
		// payment-platform compares this file with openapi.yaml of gateway-service.
		want, err := os.ReadFile("testdata/payment-paid.json")
		if err != nil || got[0].body != strings.TrimSpace(string(want)) {
			t.Errorf("body = %s, %v", got[0].body, err)
		}
		h := got[0].header
		at, err := strconv.ParseInt(h.Get("webhook-timestamp"), 10, 64)
		if err != nil || time.Since(time.Unix(at, 0)) > time.Minute {
			t.Errorf("timestamp = %q", h.Get("webhook-timestamp"))
		}
		if h.Get("webhook-id") != "p1.paid" || h.Get("content-type") != "application/json" ||
			h.Get("webhook-signature") != sign(key(t), "p1.paid", h.Get("webhook-timestamp"), []byte(got[0].body)) {
			t.Errorf("header = %v", h)
		}
	})

	t.Run("an event that comes again adds nothing", func(t *testing.T) {
		s := openShop(t)
		n := setup(t, s)
		for range 3 {
			apply(t, n, paid(t, "p1", "demo"))
			next(t, n)
		}
		if got := s.requests(); len(got) != 1 {
			t.Errorf("%d requests", len(got))
		}
	})

	t.Run("events for nobody are skipped", func(t *testing.T) {
		s := openShop(t)
		n := setup(t, s)
		apply(t, n, paid(t, "p1", "someone-else"))
		unknown, err := proto.Marshal(&paymentv1.PaymentEvent{EventId: "p2.new", PaymentId: "p2", MerchantId: "demo"})
		if err != nil {
			t.Fatal(err)
		}
		apply(t, n, events.Event{ID: "p2.new", Value: unknown})
		apply(t, newNotifier(pool, merchant{}), paid(t, "p3", ""))
		if next(t, n) {
			t.Error("a notification was stored")
		}
		if _, err := n.paymentEvent(t.Context(), events.Event{ID: "p4", Value: []byte("not an event")}); err == nil {
			t.Error("a broken event gave no error")
		}
	})

	t.Run("E65 a merchant that fails gets the same notification later", func(t *testing.T) {
		s := openShop(t)
		n := setup(t, s)
		n.http.Timeout = 200 * time.Millisecond
		apply(t, n, paid(t, "p1", "demo"))
		answers := map[string]func(http.ResponseWriter, *http.Request){
			"error": status(500),
			"gone":  status(410),
			"redirect": func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
			},
			"timeout": func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
			"hang up": func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
		}
		for name, answer := range answers {
			s.mu.Lock()
			s.answer = answer
			s.mu.Unlock()
			if !next(t, n) {
				t.Fatalf("%s: nothing was due", name)
			}
			if next(t, n) {
				t.Errorf("%s: it was sent again without a wait", name)
			}
			skipWait(t)
		}
		s.mu.Lock()
		s.answer = nil
		s.mu.Unlock()
		if !next(t, n) {
			t.Fatal("it was not sent again")
		}
		skipWait(t)
		if next(t, n) {
			t.Error("it was sent again after it was delivered")
		}
		got := s.requests()
		if len(got) != len(answers)+1 {
			t.Errorf("%d requests", len(got))
		}
		for _, r := range got {
			if r.body != got[0].body || r.header.Get("webhook-id") != "p1.paid" {
				t.Errorf("another request: %v %s", r.header, r.body)
			}
		}
		var tries int
		var delivered bool
		var reason string
		if err := pool.QueryRow(t.Context(), `SELECT tries, delivered_at IS NOT NULL, last_error FROM notifications`).Scan(&tries, &delivered, &reason); err != nil {
			t.Fatal(err)
		}
		if tries != len(answers)+1 || !delivered || reason != "" {
			t.Errorf("tries = %d, delivered = %t, error = %q", tries, delivered, reason)
		}
	})

	t.Run("the waits get longer, then we give up", func(t *testing.T) {
		s := openShop(t)
		s.answer = status(503)
		n := setup(t, s)
		apply(t, n, paid(t, "p1", "demo"))
		for i, want := range waits {
			if !next(t, n) {
				t.Fatalf("try %d did not happen", i+1)
			}
			wait := untilNext(t, pool)
			if wait < want-5*time.Second || wait > want+want/10 {
				t.Errorf("after try %d we wait %s, want about %s", i+1, wait, want)
			}
			skipWait(t)
		}
		if !next(t, n) {
			t.Fatal("the last try did not happen")
		}
		skipWait(t)
		if next(t, n) {
			t.Error("we did not give up")
		}
		var reason string
		if err := pool.QueryRow(t.Context(), `SELECT last_error FROM notifications WHERE delivered_at IS NULL AND next_try_at IS NULL`).Scan(&reason); err != nil || reason != "the merchant answered 503" {
			t.Errorf("reason = %q, %v", reason, err)
		}
	})

	t.Run("Retry-After makes the wait longer, up to a day", func(t *testing.T) {
		for header, want := range map[string]time.Duration{"1": 5 * time.Second, "3600": time.Hour, "99999999999": maxWait, "-5": 5 * time.Second, "soon": 5 * time.Second} {
			s := openShop(t)
			s.answer = func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", header)
				w.WriteHeader(429)
			}
			n := setup(t, s)
			apply(t, n, paid(t, "p1", "demo"))
			next(t, n)
			if wait := untilNext(t, pool); wait < want-5*time.Second || wait > want+want/10 {
				t.Errorf("Retry-After %s: we wait %s, want about %s", header, wait, want)
			}
		}
	})

	t.Run("a notification of a dead instance is sent again", func(t *testing.T) {
		s := openShop(t)
		n := setup(t, s)
		apply(t, n, paid(t, "p1", "demo"))
		if c, err := n.claim(t.Context()); c == nil || err != nil {
			t.Fatal(c, err)
		}
		if next(t, n) {
			t.Fatal("two instances have the same notification")
		}
		if wait := untilNext(t, pool); wait <= sendTimeout+storeTimeout {
			t.Errorf("another instance takes over after %s, but sending may take %s", wait, sendTimeout+storeTimeout)
		}
		skipWait(t)
		if !next(t, n) || len(s.requests()) != 1 {
			t.Error("it was lost")
		}
	})

	t.Run("two instances send each notification once", func(t *testing.T) {
		s := openShop(t)
		n := setup(t, s)
		const count = 100
		for i := range count {
			apply(t, n, paid(t, "p"+strconv.Itoa(i), "demo"))
		}
		ctx, stop := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() { _ = n.deliver(ctx) })
		}
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			var left int
			if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM notifications WHERE delivered_at IS NULL`).Scan(&left); err != nil {
				t.Fatal(err)
			}
			if left == 0 || time.Now().After(deadline) {
				break
			}
		}
		stop()
		wg.Wait()
		ids := map[string]int{}
		for _, r := range s.requests() {
			ids[r.header.Get("webhook-id")]++
		}
		if len(ids) != count || len(s.requests()) != count {
			t.Errorf("%d requests for %d notifications", len(s.requests()), len(ids))
		}
	})

	t.Run("stopping lets a request finish", func(t *testing.T) {
		s := openShop(t)
		arrived := make(chan struct{})
		s.answer = func(http.ResponseWriter, *http.Request) { close(arrived); time.Sleep(300 * time.Millisecond) }
		n := setup(t, s)
		apply(t, n, paid(t, "p1", "demo"))
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- n.deliver(ctx) }()
		<-arrived
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
		var delivered bool
		if err := pool.QueryRow(t.Context(), `SELECT delivered_at IS NOT NULL FROM notifications`).Scan(&delivered); err != nil || !delivered {
			t.Errorf("delivered = %t, %v", delivered, err)
		}
	})

	t.Run("the address and the secret stay out of the log", func(t *testing.T) {
		var log bytes.Buffer
		before := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
		defer slog.SetDefault(before)
		s := openShop(t)
		n := setup(t, s)
		apply(t, n, paid(t, "p1", "demo"))
		s.Close() // the connection is refused
		next(t, n)
		var reason string
		if err := pool.QueryRow(t.Context(), `SELECT last_error FROM notifications`).Scan(&reason); err != nil || reason == "" {
			t.Fatalf("reason = %q, %v", reason, err)
		}
		if log.Len() == 0 {
			t.Error("nothing was logged")
		}
		for _, secret := range []string{"in-the-address", "MfKQ9r8", "v1,"} {
			if strings.Contains(log.String()+reason, secret) {
				t.Errorf("%q is in the log or the table: %s %s", secret, log.String(), reason)
			}
		}
	})
}

func untilNext(t *testing.T, pool *pgxpool.Pool) (wait time.Duration) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), `SELECT next_try_at - clock_timestamp() FROM notifications`).Scan(&wait); err != nil {
		t.Fatal(err)
	}
	return wait
}
