package config

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Config is the W-02 skeleton configuration. Every field can be set through
// the fleet-standard PLTN_ environment prefix.
type Config struct {
	Mode        string
	Addr        string
	DataDir     string
	TraceDir    string
	Token       string
	Version     string
	ReadTimeout time.Duration
}

func Load() Config {
	dataDir := env("PLTN_DATA_DIR", "./data")
	return Config{
		Mode:        env("PLTN_MODE", "all"),
		Addr:        env("PLTN_ADDR", "127.0.0.1:8090"),
		DataDir:     dataDir,
		TraceDir:    env("PLTN_TRACE_DIR", filepath.Join(dataDir, "trace")),
		Token:       os.Getenv("PLTN_TOKEN"),
		Version:     env("PLTN_VERSION", "0.2.0-skeleton"),
		ReadTimeout: envDuration("PLTN_READ_TIMEOUT", 10*time.Second),
	}
}

// ParseDuration is exported for tests and future flag overrides.
func ParseDuration(raw string, def time.Duration) time.Duration {
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || d <= 0 {
		return def
	}
	return d
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	return ParseDuration(os.Getenv(key), def)
}

// IntEnv is a small helper shared by later modules.
func IntEnv(key string, def int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return n
}
