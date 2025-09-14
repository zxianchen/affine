package router

import (
	"net/http"

	"affine-backup-server/internal/config"
	"affine-backup-server/internal/http/server"

	"time"

	corsmw "github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
)

func NewRouter(cfg *config.Config, db *pgxpool.Pool, minioClient *minio.Client) http.Handler {
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(gin.Logger())
	r.Use(corsmw.New(corsmw.Config{
		AllowAllOrigins:  true,
		AllowMethods:     []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowHeaders:     []string{"*"},
		ExposeHeaders:    []string{"Content-Type", "Last-Modified"},
		AllowCredentials: false,
		MaxAge:           12 * time.Hour,
	}))

	s := server.NewServer(cfg, db, minioClient)

	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"ok": true}) })

	// Backup endpoints for local-first backup without auth
	backup := r.Group("/api/backup")
	{
		backup.GET("/workspaces/:id/docs", s.ListSoloDocs)
		backup.GET("/workspaces/:id/docs/:docId", s.GetSoloDoc)
		backup.PUT("/workspaces/:id/docs/:docId", s.PutSoloDoc)

		backup.GET("/workspaces/:id/blobs", s.ListSoloBlobs)
		backup.GET("/workspaces/:id/blobs/*key", s.GetSoloBlob)
		backup.PUT("/workspaces/:id/blobs/*key", s.PutSoloBlob)
		backup.DELETE("/workspaces/:id/blobs/*key", s.DeleteSoloBlob)
	}

	api := r.Group("/v1", s.AuthMiddleware())
	{
		backup := api.Group("/backup")
		{
			backup.POST("/docs/snapshots", s.PostSnapshots)
			backup.POST("/docs/updates", s.PostUpdates)
			backup.POST("/blobs/meta", s.PostBlobsMeta)
			backup.POST("/blobs/data", s.PostBlobsData)
		}

		restore := api.Group("/restore")
		{
			restore.GET("/manifest", s.GetManifest)
			restore.GET("/doc/snapshot/:docId", s.GetDocSnapshot)
			restore.GET("/doc/updates", s.GetDocUpdates)
			restore.GET("/blob/:key", s.GetBlob)
		}
	}

	return r
}
