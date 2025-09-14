package config

import (
	"os"
)

type Config struct {
	Port           string
	AuthToken      string
	PGDSN          string
	MinioEndpoint  string
	MinioAccessKey string
	MinioSecretKey string
	MinioBucket    string
	MinioUseSSL    bool
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func Load() *Config {
	c := &Config{}
	c.Port = getenv("PORT", "8888")
	c.AuthToken = getenv("AUTH_TOKEN", "chrd5hdhxt")
	c.PGDSN = getenv("PG_DSN", "postgres://czx:chrd5hdhxt@127.0.0.1:5432/mydb?sslmode=disable")
	c.MinioEndpoint = getenv("MINIO_ENDPOINT", "127.0.0.1:9000")
	c.MinioAccessKey = getenv("MINIO_ACCESS_KEY", "minioadmin")
	c.MinioSecretKey = getenv("MINIO_SECRET_KEY", "minioadmin")
	c.MinioBucket = getenv("MINIO_BUCKET", "affine-blobs")
	useSSL := getenv("MINIO_USE_SSL", "false")
	c.MinioUseSSL = useSSL == "true" || useSSL == "1"
	return c
}


