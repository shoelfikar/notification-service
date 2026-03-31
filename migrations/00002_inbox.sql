-- +goose Up
-- Used by kit/events in payment-shared.
CREATE TABLE inbox (
    event_id text PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now()
);
