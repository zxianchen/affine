package server

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"affine-backup-server/internal/config"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
)

type Server struct {
	cfg   *config.Config
	db    *pgxpool.Pool
	minio *minio.Client
}

func NewServer(cfg *config.Config, db *pgxpool.Pool, minioClient *minio.Client) *Server {
	return &Server{cfg: cfg, db: db, minio: minioClient}
}

// AuthMiddleware simple bearer token
func (s *Server) AuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if s.cfg.AuthToken == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "server not configured with AUTH_TOKEN"})
			return
		}
		auth := c.GetHeader("Authorization")
		const prefix = "Bearer "
		if len(auth) <= len(prefix) || auth[:len(prefix)] != prefix || auth[len(prefix):] != s.cfg.AuthToken {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		c.Next()
	}
}

// Models for JSON payloads
type SnapshotPayload struct {
	WorkspaceID string    `json:"workspaceId" binding:"required"`
	DocID       string    `json:"docId" binding:"required"`
	UpdatedAt   time.Time `json:"updatedAt" binding:"required"`
	DataB64     string    `json:"data" binding:"required"`
}

type UpdatePayload struct {
	WorkspaceID string    `json:"workspaceId" binding:"required"`
	DocID       string    `json:"docId" binding:"required"`
	CreatedAt   time.Time `json:"createdAt" binding:"required"`
	DataB64     string    `json:"data" binding:"required"`
}

type BlobMetaPayload struct {
	WorkspaceID string     `json:"workspaceId" binding:"required"`
	Key         string     `json:"key" binding:"required"`
	Mime        string     `json:"mime"`
	Size        int64      `json:"size"`
	CreatedAt   *time.Time `json:"createdAt"`
	DeletedAt   *time.Time `json:"deletedAt"`
}

type BlobDataPayload struct {
	WorkspaceID string `json:"workspaceId" binding:"required"`
	Key         string `json:"key" binding:"required"`
	DataB64     string `json:"data" binding:"required"`
}

// Handlers
func (s *Server) PostSnapshots(c *gin.Context) {
	var req []SnapshotPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ctx := c.Request.Context()
	batch := &pgx.Batch{}
	for _, it := range req {
		data, err := base64.StdEncoding.DecodeString(it.DataB64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("decode data: %v", err)})
			return
		}
		batch.Queue(`
			INSERT INTO docs_snapshots(workspace_id, doc_id, updated_at, data)
			VALUES ($1,$2,$3,$4)
			ON CONFLICT (workspace_id, doc_id) DO UPDATE SET updated_at=EXCLUDED.updated_at, data=EXCLUDED.data
		`, it.WorkspaceID, it.DocID, it.UpdatedAt, data)
	}
	br := s.db.SendBatch(ctx, batch)
	defer br.Close()
	for range req {
		if _, err := br.Exec(); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) PostUpdates(c *gin.Context) {
	var req []UpdatePayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ctx := c.Request.Context()
	batch := &pgx.Batch{}
	for _, it := range req {
		data, err := base64.StdEncoding.DecodeString(it.DataB64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("decode data: %v", err)})
			return
		}
		batch.Queue(`
			INSERT INTO docs_updates(workspace_id, doc_id, created_at, data)
			VALUES ($1,$2,$3,$4)
			ON CONFLICT DO NOTHING
		`, it.WorkspaceID, it.DocID, it.CreatedAt, data)
	}
	br := s.db.SendBatch(ctx, batch)
	defer br.Close()
	for range req {
		if _, err := br.Exec(); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) PostBlobsMeta(c *gin.Context) {
	var req []BlobMetaPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ctx := c.Request.Context()
	batch := &pgx.Batch{}
	for _, it := range req {
		batch.Queue(`
			INSERT INTO blobs_meta(workspace_id, key, mime, size, created_at, deleted_at)
			VALUES ($1,$2,$3,$4,COALESCE($5, NOW()), $6)
			ON CONFLICT (workspace_id, key) DO UPDATE SET mime=EXCLUDED.mime, size=EXCLUDED.size, deleted_at=EXCLUDED.deleted_at
		`, it.WorkspaceID, it.Key, it.Mime, it.Size, it.CreatedAt, it.DeletedAt)
	}
	br := s.db.SendBatch(ctx, batch)
	defer br.Close()
	for range req {
		if _, err := br.Exec(); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) PostBlobsData(c *gin.Context) {
	var req []BlobDataPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ctx := c.Request.Context()
	for _, it := range req {
		data, err := base64.StdEncoding.DecodeString(it.DataB64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("decode data: %v", err)})
			return
		}
		objectName := fmt.Sprintf("%s/%s", it.WorkspaceID, it.Key)
		_, err = s.minio.PutObject(ctx, s.cfg.MinioBucket, objectName, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// Manifest & restore
type Manifest struct {
	LatestSnapshots map[string]time.Time `json:"latestSnapshots"`
	Blobs           []string             `json:"blobs"`
}

func (s *Server) GetManifest(c *gin.Context) {
	workspaceID := c.Query("workspaceId")
	if workspaceID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "workspaceId required"})
		return
	}
	ctx := c.Request.Context()
	rows, err := s.db.Query(ctx, `
		SELECT doc_id, updated_at FROM docs_snapshots WHERE workspace_id=$1
	`, workspaceID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	defer rows.Close()
	latest := map[string]time.Time{}
	for rows.Next() {
		var docID string
		var ts time.Time
		if err := rows.Scan(&docID, &ts); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		latest[docID] = ts
	}
	blobs := []string{}
	rows2, err := s.db.Query(ctx, `SELECT key FROM blobs_meta WHERE workspace_id=$1 AND deleted_at IS NULL`, workspaceID)
	if err == nil {
		defer rows2.Close()
		for rows2.Next() {
			var key string
			if err := rows2.Scan(&key); err == nil {
				blobs = append(blobs, key)
			}
		}
	}
	c.JSON(http.StatusOK, Manifest{LatestSnapshots: latest, Blobs: blobs})
}

func (s *Server) GetDocSnapshot(c *gin.Context) {
	workspaceID := c.Query("workspaceId")
	docID := c.Param("docId")
	if workspaceID == "" || docID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "workspaceId and docId required"})
		return
	}
	var data []byte
	err := s.db.QueryRow(c.Request.Context(), `
		SELECT data FROM docs_snapshots WHERE workspace_id=$1 AND doc_id=$2
	`, workspaceID, docID).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		c.Status(http.StatusNotFound)
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Data(http.StatusOK, "application/octet-stream", data)
}

func (s *Server) GetDocUpdates(c *gin.Context) {
	workspaceID := c.Query("workspaceId")
	docID := c.Query("docId")
	sinceStr := c.Query("since")
	if workspaceID == "" || docID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "workspaceId and docId required"})
		return
	}
	var since time.Time
	if sinceStr != "" {
		var err error
		since, err = time.Parse(time.RFC3339, sinceStr)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid since"})
			return
		}
	} else {
		since = time.Time{}
	}
	rows, err := s.db.Query(c.Request.Context(), `
		SELECT created_at, data FROM docs_updates
		WHERE workspace_id=$1 AND doc_id=$2 AND created_at > $3
		ORDER BY created_at ASC
	`, workspaceID, docID, since)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	defer rows.Close()
	buf := make([][]byte, 0, 64)
	for rows.Next() {
		var ts time.Time
		var d []byte
		if err := rows.Scan(&ts, &d); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		buf = append(buf, d)
	}
	// Return as concatenated stream; client can parse per message framing if needed
	c.Data(http.StatusOK, "application/octet-stream", bytesJoin(buf))
}

func (s *Server) GetBlob(c *gin.Context) {
	workspaceID := c.Query("workspaceId")
	key := c.Param("key")
	if workspaceID == "" || key == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "workspaceId and key required"})
		return
	}
	objectName := fmt.Sprintf("%s/%s", workspaceID, key)
	obj, err := s.minio.GetObject(c.Request.Context(), s.cfg.MinioBucket, objectName, minio.GetObjectOptions{})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	defer obj.Close()
	// stream
	buf := make([]byte, 32*1024)
	for {
		n, rerr := obj.Read(buf)
		if n > 0 {
			_, _ = c.Writer.Write(buf[:n])
			c.Writer.Flush()
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			c.Status(http.StatusInternalServerError)
			return
		}
	}
}

// =============== SOLO ENDPOINTS ===============
type soloDocItem struct {
	ID        string    `json:"id"`
	UpdatedAt time.Time `json:"updatedAt"`
}

func (s *Server) ListSoloDocs(c *gin.Context) {
	ws := c.Param("id")
	rows, err := s.db.Query(c.Request.Context(), `SELECT doc_id, updated_at FROM docs_snapshots WHERE workspace_id=$1`, ws)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	defer rows.Close()
	list := make([]soloDocItem, 0)
	for rows.Next() {
		var it soloDocItem
		if err := rows.Scan(&it.ID, &it.UpdatedAt); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		list = append(list, it)
	}
	c.JSON(http.StatusOK, list)
}

func (s *Server) GetSoloDoc(c *gin.Context) {
	ws := c.Param("id")
	doc := c.Param("docId")
	var data []byte
	err := s.db.QueryRow(c.Request.Context(), `SELECT data FROM docs_snapshots WHERE workspace_id=$1 AND doc_id=$2`, ws, doc).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		c.Status(http.StatusNotFound)
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Data(http.StatusOK, "application/octet-stream", data)
}

func (s *Server) PutSoloDoc(c *gin.Context) {
	ws := c.Param("id")
	doc := c.Param("docId")
	bin, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	_, err = s.db.Exec(c.Request.Context(), `
        INSERT INTO docs_snapshots (workspace_id, doc_id, updated_at, data)
        VALUES ($1,$2,NOW(),$3)
        ON CONFLICT (workspace_id, doc_id) DO UPDATE SET updated_at=NOW(), data=EXCLUDED.data
    `, ws, doc, bin)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

type soloBlobItem struct {
	Key       string    `json:"key"`
	Size      int64     `json:"size"`
	UpdatedAt time.Time `json:"updatedAt"`
}

func (s *Server) ListSoloBlobs(c *gin.Context) {
	ws := c.Param("id")
	prefix := ws + "/"
	ch := s.minio.ListObjects(c.Request.Context(), s.cfg.MinioBucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true})
	out := make([]soloBlobItem, 0)
	for obj := range ch {
		if obj.Err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": obj.Err.Error()})
			return
		}
		key := strings.TrimPrefix(obj.Key, prefix)
		out = append(out, soloBlobItem{Key: key, Size: obj.Size, UpdatedAt: obj.LastModified})
	}
	c.JSON(http.StatusOK, out)
}

func (s *Server) GetSoloBlob(c *gin.Context) {
	ws := c.Param("id")
	key := strings.TrimPrefix(c.Param("key"), "/")
	obj, err := s.minio.GetObject(c.Request.Context(), s.cfg.MinioBucket, ws+"/"+key, minio.GetObjectOptions{})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	defer obj.Close()
	// stream
	buf := make([]byte, 32*1024)
	for {
		n, rerr := obj.Read(buf)
		if n > 0 {
			_, _ = c.Writer.Write(buf[:n])
			c.Writer.Flush()
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			c.Status(http.StatusInternalServerError)
			return
		}
	}
}

func (s *Server) PutSoloBlob(c *gin.Context) {
	ws := c.Param("id")
	key := strings.TrimPrefix(c.Param("key"), "/")
	ct := c.GetHeader("Content-Type")
	if ct == "" {
		ct = "application/octet-stream"
	}
	data, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	info, err := s.minio.PutObject(c.Request.Context(), s.cfg.MinioBucket, ws+"/"+key, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{ContentType: ct})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	// upsert blob metadata into database (best-effort)
	size := info.Size
	if size == 0 {
		size = int64(len(data))
	}
	_, _ = s.db.Exec(c.Request.Context(), `
		INSERT INTO blobs_meta (workspace_id, key, mime, size, created_at, deleted_at)
		VALUES ($1,$2,$3,$4, NOW(), NULL)
		ON CONFLICT (workspace_id, key)
		DO UPDATE SET mime=EXCLUDED.mime, size=EXCLUDED.size, deleted_at=NULL
	`, ws, key, ct, size)
	c.Status(http.StatusNoContent)
}

func (s *Server) DeleteSoloBlob(c *gin.Context) {
	ws := c.Param("id")
	key := strings.TrimPrefix(c.Param("key"), "/")
	err := s.minio.RemoveObject(c.Request.Context(), s.cfg.MinioBucket, ws+"/"+key, minio.RemoveObjectOptions{})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	// mark metadata as deleted (best-effort)
	_, _ = s.db.Exec(c.Request.Context(), `
		UPDATE blobs_meta SET deleted_at = NOW() WHERE workspace_id=$1 AND key=$2
	`, ws, key)
	c.Status(http.StatusNoContent)
}

// helpers
func bytesJoin(chunks [][]byte) []byte {
	var total int
	for _, c := range chunks {
		total += len(c)
	}
	out := make([]byte, 0, total)
	for _, c := range chunks {
		out = append(out, c...)
	}
	return out
}
