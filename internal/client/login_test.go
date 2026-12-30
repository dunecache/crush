package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoginInitiateSendsForceAndDecodesPending(t *testing.T) {
	t.Parallel()

	var got struct {
		Force bool `json:"force"`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/workspaces/ws1/login/copilot", r.URL.Path)
		require.Equal(t, http.MethodPost, r.Method)
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(body, &got))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"pending","provider":"copilot","flow_id":"f1","url":"https://github.com/login/device","user_code":"ABCD-1234","instructions":"Your code: ABCD-1234","expires_in":900}`))
	}))
	defer srv.Close()

	c := captureClient(t, srv)
	resp, err := c.LoginInitiate(context.Background(), "ws1", "copilot", true)
	require.NoError(t, err)
	require.True(t, got.Force)
	require.Equal(t, "pending", resp.Status)
	require.Equal(t, "copilot", resp.Provider)
	require.Equal(t, "ABCD-1234", resp.UserCode)
	require.Equal(t, "https://github.com/login/device", resp.URL)
	require.Equal(t, int64(900), resp.ExpiresIn)
}

func TestLoginStatusAndCancel(t *testing.T) {
	t.Parallel()

	var statuses atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/workspaces/ws1/login/grok":
			if statuses.Add(1) == 1 {
				_, _ = w.Write([]byte(`{"status":"pending","provider":"xai","flow_id":"f2"}`))
			} else {
				_, _ = w.Write([]byte(`{"status":"complete","provider":"xai","flow_id":"f2"}`))
			}
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workspaces/ws1/login/grok/cancel":
			_, _ = w.Write([]byte(`{"status":"cancelled","provider":"xai"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workspaces/ws1/login/grok/code":
			var body struct {
				Code string `json:"code"`
			}
			data, _ := io.ReadAll(r.Body)
			require.NoError(t, json.Unmarshal(data, &body))
			require.Equal(t, "pasted-code", body.Code)
			_, _ = w.Write([]byte(`{"status":"complete","provider":"xai","flow_id":"f2"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"unexpected path"}`))
		}
	}))
	defer srv.Close()

	c := captureClient(t, srv)
	st, err := c.LoginStatus(context.Background(), "ws1", "grok")
	require.NoError(t, err)
	require.Equal(t, "pending", st.Status)
	st, err = c.LoginStatus(context.Background(), "ws1", "grok")
	require.NoError(t, err)
	require.Equal(t, "complete", st.Status)
	require.NoError(t, c.LoginCancel(context.Background(), "ws1", "grok"))
	st, err = c.LoginCompleteWithCode(context.Background(), "ws1", "grok", "pasted-code")
	require.NoError(t, err)
	require.Equal(t, "complete", st.Status)
}

func TestLoginErrorPropagatesServerMessage(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"message":"login already in progress for provider copilot"}`))
	}))
	defer srv.Close()

	c := captureClient(t, srv)
	_, err := c.LoginInitiate(context.Background(), "ws1", "copilot", false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "login already in progress for provider copilot")
}
