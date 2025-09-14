package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"affine-backup-server/internal/config"
	"affine-backup-server/internal/db"
	"affine-backup-server/internal/http/router"
	"affine-backup-server/internal/storage"
)

func main() {
	cfg := config.Load()

	pg, err := db.NewPool(context.Background(), cfg.PGDSN)
	if err != nil {
		log.Fatalf("failed to connect postgres: %v", err)
	}
	defer pg.Close()

	// apply migrations to ensure tables exist
	if err := db.ApplyMigrations(context.Background(), pg); err != nil {
		log.Fatalf("failed to run migrations: %v", err)
	}

	minioClient, err := storage.NewMinioClient(cfg)
	if err != nil {
		log.Fatalf("failed to init minio: %v", err)
	}

	r := router.NewRouter(cfg, pg, minioClient)

	s := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           r,
		ReadHeaderTimeout: 15 * time.Second,
	}

	go func() {
		log.Printf("server listening on :%s", cfg.Port)
		if err := s.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	// graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = s.Shutdown(ctx)
}


