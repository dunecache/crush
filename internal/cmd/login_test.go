package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/charmbracelet/crush/internal/client"
	"github.com/stretchr/testify/require"
)

func TestLoginCmd_Aliases(t *testing.T) {
	t.Parallel()

	require.Equal(t, "auth", loginCmd.Aliases[0])
}

func TestLoginCmd_ForceFlag(t *testing.T) {
	t.Parallel()

	flag := loginCmd.Flags().Lookup("force")
	require.NotNil(t, flag)
	require.Equal(t, "f", flag.Shorthand)
}

func TestLoginCmd_ValidArgs(t *testing.T) {
	t.Parallel()

	validPlatforms := map[string]bool{}
	for _, p := range loginCmd.ValidArgs {
		validPlatforms[p] = true
	}
	require.True(t, validPlatforms["hyper"])
	require.True(t, validPlatforms["copilot"])
	require.True(t, validPlatforms["openai"])
	require.True(t, validPlatforms["chatgpt"])
}

// TestLoginViaRustDecision pins the thin-client branching: only a
// client/server workspace against the Rust supervisor goes thin;
// CRUSH_SUPERVISOR=go and local mode keep the in-process flows.
func TestLoginViaRustDecision(t *testing.T) {
	t.Parallel()

	require.True(t, loginViaRust(true, "rust"))
	require.False(t, loginViaRust(true, "go"))
	require.False(t, loginViaRust(false, "rust"))
	require.False(t, loginViaRust(false, "go"))
	require.False(t, loginViaRust(true, ""))
}

func thinTestClient(t *testing.T, srv *httptest.Server) *client.Client {
	t.Helper()
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	c, err := client.NewClient(t.TempDir(), "tcp", u.Host)
	require.NoError(t, err)
	return c
}

// TestThinLoginDeviceFlowMirrorsPlainOutput drives thinLogin
// against a scripted supervisor: pending device payload, one
// pending poll, then complete. Asserts the printed user-action
// lines and the browser open.
func TestThinLoginDeviceFlowMirrorsPlainOutput(t *testing.T) {
	t.Parallel()

	var polls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workspaces/ws1/login/copilot":
			_, _ = w.Write([]byte(`{"status":"pending","provider":"copilot","flow_id":"f1","url":"https://github.com/login/device","user_code":"ABCD-1234"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/workspaces/ws1/login/copilot":
			if polls.Add(1) == 1 {
				_, _ = w.Write([]byte(`{"status":"pending","provider":"copilot","flow_id":"f1"}`))
			} else {
				_, _ = w.Write([]byte(`{"status":"complete","provider":"copilot","flow_id":"f1"}`))
			}
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"unexpected"}`))
		}
	}))
	defer srv.Close()

	var out bytes.Buffer
	var opened string
	err := thinLogin(
		context.Background(),
		thinTestClient(t, srv),
		"ws1",
		"copilot",
		false,
		&out,
		func(u string) error { opened = u; return nil },
	)
	require.NoError(t, err)
	text := out.String()
	require.Contains(t, text, "Requesting device code from GitHub...")
	require.Contains(t, text, "Your code: ABCD-1234")
	require.Contains(t, text, "Open this URL and enter the code: https://github.com/login/device")
	require.Contains(t, text, "Waiting for authorization...")
	require.Contains(t, text, "You're now authenticated with GitHub Copilot!")
	require.Equal(t, "https://github.com/login/device", opened)
}

// TestThinLoginAlreadyLoggedIn checks the short-circuit output
// against a scripted already_logged_in payload.
func TestThinLoginAlreadyLoggedIn(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Force bool `json:"force"`
		}
		require.NoError(t, json.Unmarshal(body, &req))
		require.False(t, req.Force)
		_, _ = w.Write([]byte("{\"status\":\"already_logged_in\",\"provider\":\"xai\",\"message\":\"You are already logged in to xAI with a Grok account.\\nUse --force to re-authenticate.\"}"))
	}))
	defer srv.Close()

	var out bytes.Buffer
	err := thinLogin(
		context.Background(),
		thinTestClient(t, srv),
		"ws1",
		"grok",
		false,
		&out,
		func(string) error { return nil },
	)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(out.String(), "You are already logged in to xAI with a Grok account.\nUse --force to re-authenticate.\n"), "output: %q", out.String())
}

// TestThinLoginCancelDuringInitiateCancelsServerSide checks the
// Ctrl-C-during-initiation path: the client abandons the
// possibly-started server flow best-effort and returns the
// context error.
func TestThinLoginCancelDuringInitiateCancelsServerSide(t *testing.T) {
	t.Parallel()

	var cancels atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workspaces/ws1/login/copilot":
			// Slow initiation: the context cancels first.
			time.Sleep(300 * time.Millisecond)
			_, _ = w.Write([]byte(`{"status":"pending","provider":"copilot","flow_id":"f1","url":"https://github.com/login/device","user_code":"ABCD-1234"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workspaces/ws1/login/copilot/cancel":
			cancels.Add(1)
			_, _ = w.Write([]byte(`{"status":"cancelled","provider":"copilot"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"unexpected"}`))
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	var out bytes.Buffer
	err := thinLogin(
		ctx,
		thinTestClient(t, srv),
		"ws1",
		"copilot",
		false,
		&out,
		func(string) error { return nil },
	)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int64(1), cancels.Load(), "server-side flow abandoned")
}

// TestThinLoginCancelledStatus checks the fix-round-2 N3 case:
// a server-settled cancelled status surfaces as the Go
// context-cancelled outcome ("authentication canceled"), not an
// unexpected-status error.
func TestThinLoginCancelledStatus(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			_, _ = w.Write([]byte(`{"status":"pending","provider":"copilot","flow_id":"f1","url":"https://github.com/login/device","user_code":"ABCD-1234"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"cancelled","provider":"copilot","flow_id":"f1"}`))
	}))
	defer srv.Close()

	var out bytes.Buffer
	err := thinLogin(
		context.Background(),
		thinTestClient(t, srv),
		"ws1",
		"copilot",
		false,
		&out,
		func(string) error { return nil },
	)
	require.Error(t, err)
	require.Equal(t, "authentication canceled", err.Error())
	require.Contains(t, out.String(), "Waiting for authorization...")
	require.NotContains(t, out.String(), "authenticated")
}

// TestThinLoginFailedReturnsServerError checks a failed flow
// surfaces the server error text as the command error.
func TestThinLoginFailedReturnsServerError(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			_, _ = w.Write([]byte(`{"status":"pending","provider":"copilot","flow_id":"f1","url":"https://github.com/login/device","user_code":"ABCD-1234"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"failed","provider":"copilot","flow_id":"f1","error":"authorization failed: access_denied"}`))
	}))
	defer srv.Close()

	var out bytes.Buffer
	err := thinLogin(
		context.Background(),
		thinTestClient(t, srv),
		"ws1",
		"copilot",
		false,
		&out,
		func(string) error { return nil },
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "authorization failed: access_denied")
}
