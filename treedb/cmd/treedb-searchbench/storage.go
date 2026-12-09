package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/objstore"
)

type StorageConfig struct {
	LocalDir   string
	S3Bucket   string
	S3Prefix   string
	S3Region   string
	S3Endpoint string
}

func openStorageBackend(cfg StorageConfig) (objstore.Backend, string, error) {
	if strings.TrimSpace(cfg.S3Bucket) != "" {
		region := strings.TrimSpace(cfg.S3Region)
		if region == "" {
			region = os.Getenv("AWS_REGION")
		}
		if region == "" {
			region = os.Getenv("AWS_DEFAULT_REGION")
		}
		if region == "" {
			region = "us-east-1"
		}
		endpoint := strings.TrimSpace(cfg.S3Endpoint)
		var baseURL string
		if endpoint != "" {
			baseURL = strings.TrimRight(endpoint, "/") + "/" + strings.Trim(cfg.S3Bucket, "/")
		} else {
			baseURL = fmt.Sprintf("https://%s.s3.%s.amazonaws.com", strings.Trim(cfg.S3Bucket, "/"), region)
		}
		sigCfg := objstore.SigV4Config{
			AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
			SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
			SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
			Region:          region,
		}
		client := &http.Client{
			Timeout: 120 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        256,
				MaxIdleConnsPerHost: 256,
				IdleConnTimeout:     90 * time.Second,
			},
		}
		b, err := objstore.NewS3SigV4Backend(baseURL, sigCfg, client, nil)
		if err != nil {
			return nil, "", fmt.Errorf("init s3 backend: %w", err)
		}
		prefix := strings.Trim(cfg.S3Prefix, "/")
		return b, prefix, nil
	}
	if strings.TrimSpace(cfg.LocalDir) == "" {
		return nil, "", fmt.Errorf("either --data-dir or --s3-bucket must be set")
	}
	if err := os.MkdirAll(cfg.LocalDir, 0o755); err != nil {
		return nil, "", fmt.Errorf("mkdir %s: %w", cfg.LocalDir, err)
	}
	b, err := objstore.NewFSBackend(cfg.LocalDir)
	if err != nil {
		return nil, "", fmt.Errorf("init fs backend: %w", err)
	}
	return b, strings.Trim(cfg.S3Prefix, "/"), nil
}

func putAsset(ctx context.Context, backend objstore.Backend, splitPrefix, relPath string, data []byte) (objstore.RemoteObjectRef, error) {
	sum := sha256.Sum256(data)
	hexSum := hex.EncodeToString(sum[:])
	objKey := relPath
	if splitPrefix != "" {
		objKey = strings.TrimRight(splitPrefix, "/") + "/" + relPath
	}
	if err := backend.Put(ctx, objKey, data, "application/octet-stream"); err != nil {
		return objstore.RemoteObjectRef{}, fmt.Errorf("put %s: %w", objKey, err)
	}
	return objstore.RemoteObjectRef{
		Path:      relPath,
		ObjectKey: relPath,
		Bytes:     int64(len(data)),
		SHA256:    hexSum,
	}, nil
}
