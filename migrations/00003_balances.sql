-- +goose Up
-- Balance reconciliation (docs/adr/0007). Both tables are written once
-- and never updated.
CREATE TABLE balance_snapshots (
    id          text        PRIMARY KEY,               -- "<asset>:<YYYY-MM-DD>" of the cut-off, UTC
    asset       text        NOT NULL,
    as_of       timestamptz NOT NULL,
    holdings    numeric(78, 0) NOT NULL CHECK (holdings >= 0),
    liabilities numeric(78, 0) NOT NULL CHECK (liabilities >= 0),
    diff        numeric(78, 0) NOT NULL CHECK (diff = holdings - liabilities), -- negative is a shortfall
    in_transit  numeric(78, 0) NOT NULL DEFAULT 0,      -- signed; information only
    status      text        NOT NULL CHECK (status IN ('balanced', 'mismatch', 'incomplete')),
    detail      text        NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL
);

CREATE INDEX balance_snapshots_asset_idx ON balance_snapshots (asset, as_of DESC);

CREATE TABLE balance_components (
    snapshot_id text        NOT NULL REFERENCES balance_snapshots (id),
    side        text        NOT NULL CHECK (side IN ('holdings', 'liabilities')),
    source      text        NOT NULL CHECK (source IN ('chain', 'ledger', 'bank')),
    network     text        NOT NULL DEFAULT '',
    account     text        NOT NULL DEFAULT '',
    amount      numeric(78, 0) NOT NULL CHECK (amount >= 0),
    observed_at timestamptz NOT NULL,
    ref         text        NOT NULL DEFAULT '',
    PRIMARY KEY (snapshot_id, side, source, network, account)
);

ALTER TABLE breaks DROP CONSTRAINT breaks_kind_check;
ALTER TABLE breaks ADD CONSTRAINT breaks_kind_check
    CHECK (kind IN ('amount_mismatch', 'missing_counterpart', 'balance_mismatch'));

-- +goose Down
DELETE FROM breaks WHERE kind = 'balance_mismatch';
ALTER TABLE breaks DROP CONSTRAINT breaks_kind_check;
ALTER TABLE breaks ADD CONSTRAINT breaks_kind_check
    CHECK (kind IN ('amount_mismatch', 'missing_counterpart'));
DROP TABLE balance_components;
DROP TABLE balance_snapshots;
