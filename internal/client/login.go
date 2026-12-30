package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/charmbracelet/crush/internal/proto"
)

// LoginInitiateResponse is the immediate payload of a login
// initiation on the Rust supervisor
// (POST /workspaces/{id}/login/{provider}): either a terminal
// already_logged_in / complete outcome, or a pending flow with
// the user-action fields (URL and/or device code + instructions).
type LoginInitiateResponse struct {
	Status       string `json:"status"`
	Provider     string `json:"provider"`
	FlowID       string `json:"flow_id,omitempty"`
	URL          string `json:"url,omitempty"`
	AuthURL      string `json:"auth_url,omitempty"`
	UserCode     string `json:"user_code,omitempty"`
	Instructions string `json:"instructions,omitempty"`
	Message      string `json:"message,omitempty"`
	ExpiresIn    int64  `json:"expires_in,omitempty"`
}

// LoginStatusResponse is the poll payload of a login flow
// (GET /workspaces/{id}/login/{provider}).
type LoginStatusResponse struct {
	Status   string `json:"status"`
	Provider string `json:"provider"`
	FlowID   string `json:"flow_id,omitempty"`
	Error    string `json:"error,omitempty"`
}

// loginError unwraps a supervisor error body (proto.Error) from a
// non-200 response so user-facing texts (unknown platform,
// already-in-progress, ...) reach the terminal verbatim.
func loginError(body io.Reader, status int) error {
	data, _ := io.ReadAll(body)
	var e proto.Error
	if err := json.Unmarshal(data, &e); err == nil && e.Message != "" {
		return fmt.Errorf("%s", e.Message)
	}
	return fmt.Errorf("status code %d", status)
}

// LoginInitiate starts a login flow on the server. The provider
// argument accepts the same aliases as `crush login` (copilot,
// openai/chatgpt, grok/xai); hyper is served in-process by the
// client and never reaches this endpoint.
func (c *Client) LoginInitiate(ctx context.Context, id, provider string, force bool) (*LoginInitiateResponse, error) {
	rsp, err := c.post(ctx, fmt.Sprintf("/workspaces/%s/login/%s", id, provider), nil, jsonBody(struct {
		Force bool `json:"force"`
	}{Force: force}), http.Header{"Content-Type": []string{"application/json"}})
	if err != nil {
		return nil, fmt.Errorf("failed to initiate login: %w", err)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != http.StatusOK {
		return nil, loginError(rsp.Body, rsp.StatusCode)
	}
	var result LoginInitiateResponse
	if err := json.NewDecoder(rsp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode login initiation response: %w", err)
	}
	return &result, nil
}

// LoginStatus polls a login flow's status on the server.
func (c *Client) LoginStatus(ctx context.Context, id, provider string) (*LoginStatusResponse, error) {
	rsp, err := c.get(ctx, fmt.Sprintf("/workspaces/%s/login/%s", id, provider), nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to poll login status: %w", err)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != http.StatusOK {
		return nil, loginError(rsp.Body, rsp.StatusCode)
	}
	var result LoginStatusResponse
	if err := json.NewDecoder(rsp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode login status response: %w", err)
	}
	return &result, nil
}

// LoginCancel abandons a pending login flow on the server.
func (c *Client) LoginCancel(ctx context.Context, id, provider string) error {
	rsp, err := c.post(ctx, fmt.Sprintf("/workspaces/%s/login/%s/cancel", id, provider), nil, nil, nil)
	if err != nil {
		return fmt.Errorf("failed to cancel login: %w", err)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != http.StatusOK {
		return loginError(rsp.Body, rsp.StatusCode)
	}
	return nil
}

// LoginCompleteWithCode submits a pasted authorization code (the
// Grok browser-flow paste fallback) on the server.
func (c *Client) LoginCompleteWithCode(ctx context.Context, id, provider, code string) (*LoginStatusResponse, error) {
	rsp, err := c.post(ctx, fmt.Sprintf("/workspaces/%s/login/%s/code", id, provider), nil, jsonBody(struct {
		Code string `json:"code"`
	}{Code: code}), http.Header{"Content-Type": []string{"application/json"}})
	if err != nil {
		return nil, fmt.Errorf("failed to submit login code: %w", err)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != http.StatusOK {
		return nil, loginError(rsp.Body, rsp.StatusCode)
	}
	var result LoginStatusResponse
	if err := json.NewDecoder(rsp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode login code response: %w", err)
	}
	return &result, nil
}
