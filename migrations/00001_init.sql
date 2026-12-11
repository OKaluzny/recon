-- +goose Up
CREATE TABLE events (
    id          text        PRIMARY KEY,               -- "<source>:<external_id>", the idempotency key
    version     integer     NOT NULL,
    source      text        NOT NULL CHECK (source IN ('chain', 'ledger', 'bank')),
    external_id text        NOT NULL,
    account     text        NOT NULL DEFAULT '',
    asset       text        NOT NULL,
    network     text        NOT NULL DEFAULT '',       -- empty for fiat
    amount      numeric(78, 0) NOT NULL CHECK (amount > 0), -- minor units; 78 digits hold a uint256
    direction   text        NOT NULL CHECK (direction IN ('in', 'out')),
    ref         text        NOT NULL DEFAULT '',
    occurred_at timestamptz NOT NULL,
    status      text        NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'matched', 'mismatched')),
    received_at timestamptz NOT NULL DEFAULT now()
);

-- Only open events are searched for candidates, so the indexes are partial
-- and stay small however many matched events accumulate.
CREATE INDEX events_open_ref_idx    ON events (asset, ref, direction)                          WHERE status = 'open' AND ref <> '';
CREATE INDEX events_open_amount_idx ON events (asset, network, direction, amount, occurred_at) WHERE status = 'open';
CREATE INDEX events_open_age_idx    ON events (occurred_at)                                    WHERE status = 'open';

CREATE TABLE matches (
    id                text        PRIMARY KEY,
    ledger_event_id   text        NOT NULL UNIQUE REFERENCES events (id),
    external_event_id text        NOT NULL UNIQUE REFERENCES events (id),
    rule              text        NOT NULL,
    diff              numeric(78, 0) NOT NULL DEFAULT 0,
    matched_at        timestamptz NOT NULL
);

CREATE TABLE breaks (
    id          text        PRIMARY KEY,
    kind        text        NOT NULL CHECK (kind IN ('amount_mismatch', 'missing_counterpart')),
    event_ids   text[]      NOT NULL,
    asset       text        NOT NULL,
    diff        numeric(78, 0) NOT NULL DEFAULT 0,
    detail      text        NOT NULL DEFAULT '',
    detected_at timestamptz NOT NULL,
    resolved_at timestamptz
);

CREATE INDEX breaks_event_ids_idx ON breaks USING gin (event_ids);
CREATE INDEX breaks_open_idx      ON breaks (detected_at) WHERE resolved_at IS NULL;

-- +goose Down
DROP TABLE breaks;
DROP TABLE matches;
DROP TABLE events;
