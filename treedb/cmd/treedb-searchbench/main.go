package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
)

const appVersion = "0.1.0-textv3"

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envIntOrDefault(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBoolOrDefault(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: treedb-searchbench <load|serve|version> [flags]\n")
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
	case "version":
		fmt.Println(appVersion)
	case "load":
		fs := flag.NewFlagSet("load", flag.ExitOnError)
		inputDir := fs.String("input-dir", os.Getenv("SEARCHBENCH_DATA_DIR"), "Directory containing part_*.parquet")
		dataDir := fs.String("data-dir", envOrDefault("TREEDB_DATA_DIR", ""), "Local storage directory (FSBackend)")
		s3Bucket := fs.String("s3-bucket", os.Getenv("TREEDB_S3_BUCKET"), "S3 bucket name (optional; enables S3SigV4Backend)")
		s3Prefix := fs.String("s3-prefix", os.Getenv("TREEDB_S3_PREFIX"), "Storage prefix")
		s3Region := fs.String("s3-region", os.Getenv("TREEDB_S3_REGION"), "S3 region")
		s3Endpoint := fs.String("s3-endpoint", os.Getenv("TREEDB_S3_ENDPOINT"), "Custom S3 endpoint URL")
		splits := fs.Int("splits", envIntOrDefault("TREEDB_SPLITS", 0), "Number of splits (0=auto)")
		workers := fs.Int("workers", envIntOrDefault("TREEDB_LOAD_WORKERS", 0), "Parallel split build workers (0=GOMAXPROCS)")
		noIndex := fs.Bool("no-index", envBoolOrDefault("TREEDB_NO_INDEX", false), "Build cols.tcs + extra.tcs only (skip text_v3.tca)")
		_ = fs.Parse(args)

		err := runLoad(context.Background(), LoadConfig{
			InputDir: *inputDir,
			Splits:   *splits,
			Workers:  *workers,
			NoIndex:  *noIndex,
			Storage: StorageConfig{
				LocalDir:   *dataDir,
				S3Bucket:   *s3Bucket,
				S3Prefix:   *s3Prefix,
				S3Region:   *s3Region,
				S3Endpoint: *s3Endpoint,
			},
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "load error: %v\n", err)
			os.Exit(1)
		}

	case "serve":
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		listen := fs.String("listen", envOrDefault("TREEDB_LISTEN", "127.0.0.1:7380"), "HTTP listen address")
		dataDir := fs.String("data-dir", envOrDefault("TREEDB_DATA_DIR", ""), "Local storage directory (FSBackend)")
		s3Bucket := fs.String("s3-bucket", os.Getenv("TREEDB_S3_BUCKET"), "S3 bucket name")
		s3Prefix := fs.String("s3-prefix", os.Getenv("TREEDB_S3_PREFIX"), "Storage prefix")
		s3Region := fs.String("s3-region", os.Getenv("TREEDB_S3_REGION"), "S3 region")
		s3Endpoint := fs.String("s3-endpoint", os.Getenv("TREEDB_S3_ENDPOINT"), "Custom S3 endpoint URL")
		concurrency := fs.Int("concurrency", envIntOrDefault("TREEDB_QUERY_CONCURRENCY", 0), "Split fan-out concurrency (0=GOMAXPROCS)")
		noIndex := fs.Bool("no-index", envBoolOrDefault("TREEDB_NO_INDEX", false), "Force streaming cols.tcs scan mode (also auto-detected)")
		_ = fs.Parse(args)

		err := runServe(context.Background(), *listen, StorageConfig{
			LocalDir:   *dataDir,
			S3Bucket:   *s3Bucket,
			S3Prefix:   *s3Prefix,
			S3Region:   *s3Region,
			S3Endpoint: *s3Endpoint,
		}, *concurrency, *noIndex)
		if err != nil {
			fmt.Fprintf(os.Stderr, "serve error: %v\n", err)
			os.Exit(1)
		}

	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", cmd)
		os.Exit(2)
	}
}
