# AFFiNE Backup Server (Go/Gin + Postgres + MinIO)

Minimal backup/restore service for single-user AFFiNE usage. Stores document snapshots and updates in PostgreSQL, and large blobs in MinIO.

## Requirements

- Go 1.22+
- PostgreSQL (e.g., 127.0.0.1:5432)
- MinIO (e.g., 127.0.0.1:9000)

## Configuration (env)

- PORT (default: 8080)
- AUTH_TOKEN (required)
- PG_DSN (e.g., postgres://user:pass@127.0.0.1:5432/affine?sslmode=disable)
- MINIO_ENDPOINT (default: 127.0.0.1:9000)
- MINIO_ACCESS_KEY (default: minioadmin)
- MINIO_SECRET_KEY (default: minioadmin)
- MINIO_BUCKET (default: affine-backup)
- MINIO_USE_SSL (default: false)

## Database schema

Apply `migrations/001_init.sql` to your PostgreSQL database.

## Run

```bash
cd server-go
# fetch deps
go mod tidy
# run server
AUTH_TOKEN=changeme PG_DSN="postgres://user:pass@127.0.0.1:5432/affine?sslmode=disable" go run ./cmd/server
```

## API

- Auth: `Authorization: Bearer <AUTH_TOKEN>` header is required

Backup

- POST /v1/backup/docs/snapshots
- POST /v1/backup/docs/updates
- POST /v1/backup/blobs/meta
- POST /v1/backup/blobs/data

Restore

- GET /v1/restore/manifest?workspaceId=...
- GET /v1/restore/doc/snapshot/:docId?workspaceId=...
- GET /v1/restore/doc/updates?workspaceId=...&docId=...&since=ISO8601
- GET /v1/restore/blob/:key?workspaceId=...

## Notes

- Blobs are stored in MinIO under `/<bucket>/<workspaceId>/<key>`.
- Use base64 in JSON for binary payloads for simplicity. Consider multipart for large uploads.
