-- +goose Up
-- One row for each event that the merchant must hear about.
CREATE TABLE notifications (
    event_id text PRIMARY KEY,
    payment_id text NOT NULL,
    -- Every try sends exactly these bytes.
    body bytea NOT NULL,
    -- Ties the delivery to the trace of the event.
    traceparent text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    tries int NOT NULL DEFAULT 0,
    -- Empty when it is delivered, and when we gave up.
    next_try_at timestamptz DEFAULT now(),
    delivered_at timestamptz,
    last_error text NOT NULL DEFAULT ''
);
CREATE INDEX ON notifications (next_try_at) WHERE next_try_at IS NOT NULL;
