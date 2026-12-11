package model

import (
	"os"
	"testing"

	"github.com/charmbracelet/crush/internal/agent"
	agenttools "github.com/charmbracelet/crush/internal/agent/tools"
	"github.com/charmbracelet/crush/internal/message"
	"github.com/charmbracelet/crush/internal/pubsub"
	"github.com/charmbracelet/crush/internal/session"
	"github.com/charmbracelet/crush/internal/ui/chat"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/require"
)

// TestToolProgressScopesToSessionAndDirectItem verifies that live tool
// progress updates ignore events from other sessions, update only the
// item that owns the tool call, and never mutate the parent agent item
// for progress arriving from a child session.
func TestToolProgressScopesToSessionAndDirectItem(t *testing.T) {
	t.Parallel()

	u := newTestUI()
	u.session = &session.Session{ID: "sess-1"}
	sty := u.com.Styles

	shellItem := chat.NewToolMessageItem(sty, "m1", message.ToolCall{
		ID:       "bash-1",
		Name:     agenttools.ShellToolName,
		Input:    `{"command":"echo hi"}`,
		Finished: true,
	}, nil, false, os.TempDir())

	agentItem := chat.NewToolMessageItem(sty, "m1", message.ToolCall{
		ID:       "agent-1",
		Name:     agent.SubagentToolName,
		Input:    `{"prompt":"do work"}`,
		Finished: true,
	}, nil, false, os.TempDir())
	u.chat.AppendMessages(shellItem, agentItem)

	// Different session must be ignored.
	u.Update(pubsub.Event[agenttools.ToolProgress]{
		Type: pubsub.UpdatedEvent,
		Payload: agenttools.ToolProgress{
			SessionID:  "other-session",
			ToolCallID: "bash-1",
			Output:     "wrong-session",
		},
	})
	require.NotContains(t, ansi.Strip(shellItem.Render(100)), "wrong-session")

	// Matching session updates the direct bash item.
	u.Update(pubsub.Event[agenttools.ToolProgress]{
		Type: pubsub.UpdatedEvent,
		Payload: agenttools.ToolProgress{
			SessionID:  "sess-1",
			ToolCallID: "bash-1",
			Output:     "live-line",
		},
	})
	require.Contains(t, ansi.Strip(shellItem.Render(100)), "live-line")

	// Progress for a call the parent transcript does not own — here one
	// from inside the subagent's session — must not mutate or bump the
	// parent agent item.
	vBefore := agentItem.Version()
	u.Update(pubsub.Event[agenttools.ToolProgress]{
		Type: pubsub.UpdatedEvent,
		Payload: agenttools.ToolProgress{
			SessionID:  "sess-1",
			ToolCallID: "nested-bash-1",
			Output:     "subagent-output",
		},
	})
	require.Equal(t, vBefore, agentItem.Version())
}
