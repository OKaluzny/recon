-- +goose Up
-- Where a continuous reader (a chain adapter) resumes after a restart.
-- position is the next unit to read: for a blockchain, a block number.
CREATE TABLE ingest_cursors (
    name       text        PRIMARY KEY,
    position   bigint      NOT NULL CHECK (position >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE ingest_cursors;
