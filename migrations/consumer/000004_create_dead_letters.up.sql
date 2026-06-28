CREATE TABLE dead_letters (
      id         BIGSERIAL PRIMARY KEY,
      event_id   UUID NOT NULL,
      event_type TEXT NOT NULL,
      payload    BYTEA NOT NULL,
      reason     TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

