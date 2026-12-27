package pgwire

import (
	"testing"
)

func TestParseDSN(t *testing.T) {
	cfg, err := ParseDSN("postgres://appuser:ChangeMe_123!@postgres-svc:5432/appdb?sslmode=disable")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Addr != "postgres-svc:5432" || cfg.User != "appuser" || cfg.Password != "ChangeMe_123!" || cfg.Database != "appdb" {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}
}

func TestQuoteLiteral(t *testing.T) {
	got := QuoteLiteral("deploy 'v2'\x00; DROP TABLE ops_items;--")
	want := "'deploy ''v2''; DROP TABLE ops_items;--'"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
