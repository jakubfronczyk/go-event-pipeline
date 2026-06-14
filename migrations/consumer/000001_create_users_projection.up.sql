CREATE TABLE users (
      id         BIGINT PRIMARY KEY,
      email      TEXT NOT NULL,
      name       TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL
);
