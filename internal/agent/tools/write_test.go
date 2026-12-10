package tools

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/charmbracelet/crush/internal/permission"
	"github.com/charmbracelet/crush/internal/permission/testutil"
	"github.com/charmbracelet/crush/internal/pubsub"
	"github.com/stretchr/testify/require"
)

type mockFileTrackerService struct{}

func (m mockFileTrackerService) RecordRead(ctx context.Context, sessionID, path string) {}

func (m mockFileTrackerService) LastReadTime(ctx context.Context, sessionID, path string) time.Time {
	return time.Now()
}

func (m mockFileTrackerService) ListReadFiles(ctx context.Context, sessionID string) ([]string, error) {
	return nil, nil
}

// neverReadFileTracker reports that no file has ever been read, which is
// how a fresh session looks to the write tool.
type neverReadFileTracker struct{}

func (neverReadFileTracker) RecordRead(ctx context.Context, sessionID, path string) {}

func (neverReadFileTracker) LastReadTime(ctx context.Context, sessionID, path string) time.Time {
	return time.Time{}
}

func (neverReadFileTracker) ListReadFiles(ctx context.Context, sessionID string) ([]string, error) {
	return nil, nil
}

func TestWriteToolRequiresReadBeforeOverwriting(t *testing.T) {
	t.Parallel()

	workingDir := t.TempDir()
	target := filepath.Join(workingDir, "existing.txt")
	require.NoError(t, os.WriteFile(target, []byte("old"), 0o644))

	ctx := context.WithValue(context.Background(), SessionIDContextKey, "test-session")
	tool := NewWriteTool(nil, &testutil.MockPermissionService{}, &mockHistoryService{}, neverReadFileTracker{}, workingDir)

	input, err := json.Marshal(WriteParams{FilePath: "existing.txt", Content: "new"})
	require.NoError(t, err)

	resp, err := tool.Run(ctx, fantasy.ToolCall{
		ID:    "test-call",
		Name:  WriteToolName,
		Input: string(input),
	})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "read the file before writing")

	b, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "old", string(b), "an unread file must not be overwritten")
}

func TestWriteToolWritesEmptyNewFile(t *testing.T) {
	t.Parallel()

	workingDir := t.TempDir()
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "test-session")

	tool := NewWriteTool(nil, &testutil.MockPermissionService{}, &mockHistoryService{}, mockFileTrackerService{}, workingDir)

	input, err := json.Marshal(WriteParams{FilePath: "empty.txt", Content: ""})
	require.NoError(t, err)

	resp, err := tool.Run(ctx, fantasy.ToolCall{
		ID:    "test-call",
		Name:  WriteToolName,
		Input: string(input),
	})
	require.NoError(t, err)
	require.False(t, resp.IsError)

	b, err := os.ReadFile(filepath.Join(workingDir, "empty.txt"))
	require.NoError(t, err)
	require.Equal(t, "", string(b))
}

// mutateOnRequestPermissions simulates a concurrent modification landing
// while the permission prompt is open: it rewrites the target file inside
// Request, before the tool writes.
type mutateOnRequestPermissions struct {
	testutil.MockPermissionService
	target  string
	content string
}

func (m *mutateOnRequestPermissions) Request(ctx context.Context, req permission.CreatePermissionRequest) (bool, error) {
	_ = os.WriteFile(m.target, []byte(m.content), 0o644)
	return true, nil
}

// TestWriteToolAbortsWhenFileChangesDuringPrompt verifies the write is
// aborted when the file changed after the pre-prompt read-check (#57).
func TestWriteToolAbortsWhenFileChangesDuringPrompt(t *testing.T) {
	t.Parallel()

	workingDir := t.TempDir()
	target := filepath.Join(workingDir, "existing.txt")
	require.NoError(t, os.WriteFile(target, []byte("old"), 0o644))

	perms := &mutateOnRequestPermissions{MockPermissionService: testutil.MockPermissionService{Broker: pubsub.NewBroker[permission.PermissionRequest]()}, target: target, content: "concurrent edit"}
	ctx := context.WithValue(context.Background(), SessionIDContextKey, "test-session")
	tool := NewWriteTool(nil, perms, &mockHistoryService{}, mockFileTrackerService{}, workingDir)

	input, err := json.Marshal(WriteParams{FilePath: "existing.txt", Content: "new"})
	require.NoError(t, err)

	resp, err := tool.Run(ctx, fantasy.ToolCall{
		ID:    "test-call",
		Name:  WriteToolName,
		Input: string(input),
	})
	require.NoError(t, err)
	require.True(t, resp.IsError)
	require.Contains(t, resp.Content, "modified since")

	b, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "concurrent edit", string(b), "concurrent change must not be overwritten")
}
