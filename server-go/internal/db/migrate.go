package db

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS docs_snapshots (
  workspace_id TEXT NOT NULL,
  doc_id TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL,
  data BYTEA NOT NULL,
  PRIMARY KEY (workspace_id, doc_id)
);

CREATE TABLE IF NOT EXISTS docs_updates (
  workspace_id TEXT NOT NULL,
  doc_id TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  data BYTEA NOT NULL,
  PRIMARY KEY (workspace_id, doc_id, created_at)
);

CREATE TABLE IF NOT EXISTS blobs_meta (
  workspace_id TEXT NOT NULL,
  key TEXT NOT NULL,
  mime TEXT,
  size BIGINT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  deleted_at TIMESTAMPTZ,
  PRIMARY KEY (workspace_id, key)
);

CREATE INDEX IF NOT EXISTS idx_docs_updates_doc_time ON docs_updates(workspace_id, doc_id, created_at);
CREATE INDEX IF NOT EXISTS idx_blobs_meta_active ON blobs_meta(workspace_id, key) WHERE deleted_at IS NULL;
`

func ApplyMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, schemaSQL)
	return err
}


