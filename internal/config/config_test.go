package config

import (
	"testing"
	"time"
)

func TestLoadUsesPLTNPrefix(t *testing.T) {
	t.Setenv("PLTN_MODE", "server")
	t.Setenv("PLTN_ADDR", "127.0.0.1:9999")
	t.Setenv("PLTN_DATA_DIR", "/tmp/floweye")
	t.Setenv("PLTN_TRACE_DIR", "/tmp/floweye/trace")
	t.Setenv("PLTN_TOKEN", "secret")
	t.Setenv("PLTN_READ_TIMEOUT", "2s")
	cfg := Load()
	if cfg.Mode != "server" || cfg.Addr != "127.0.0.1:9999" || cfg.Token != "secret" {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if cfg.ReadTimeout != 2*time.Second {
		t.Fatalf("timeout = %s", cfg.ReadTimeout)
	}
}

func TestParseDurationFallback(t *testing.T) {
	if got := ParseDuration("bad", 3*time.Second); got != 3*time.Second {
		t.Fatalf("got %s", got)
	}
}
