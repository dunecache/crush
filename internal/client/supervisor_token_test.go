package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

func TestSupervisorTokenHeaderSent(t *testing.T) {
	t.Setenv("CRUSH_SUPERVISOR_TOKEN", "test-token-123")
	t.Setenv("CRUSH_SUPERVISOR_TOKEN_FILE", "")

	var gotAuth atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	c, err := NewClient("", "tcp", addr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := c.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}
	if got, _ := gotAuth.Load().(string); got != "Bearer test-token-123" {
		t.Fatalf("Authorization = %q, want Bearer test-token-123", got)
	}
}

func TestSupervisorTokenHeaderAbsentWhenUnset(t *testing.T) {
	t.Setenv("CRUSH_SUPERVISOR_TOKEN", "")
	t.Setenv("CRUSH_SUPERVISOR_TOKEN_FILE", "")

	var gotAuth atomic.Value
	gotAuth.Store("unset")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	c, err := NewClient("", "tcp", addr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := c.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}
	if got, _ := gotAuth.Load().(string); got != "" {
		t.Fatalf("Authorization = %q, want empty", got)
	}
}

func TestSupervisorTokenFromFile(t *testing.T) {
	path := t.TempDir() + "/token"
	if err := os.WriteFile(path, []byte("  file-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CRUSH_SUPERVISOR_TOKEN", "")
	t.Setenv("CRUSH_SUPERVISOR_TOKEN_FILE", path)

	if got := supervisorToken(); got != "file-token" {
		t.Fatalf("supervisorToken() = %q, want file-token", got)
	}
}
