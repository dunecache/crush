package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"charm.land/fantasy"
	"github.com/charmbracelet/crush/internal/message"
	"github.com/stretchr/testify/require"
)

// parallelToolStreamModel emits N tool-call parts in one step. Fantasy
// executes them in parallel and invokes OnToolCall/OnToolResult
// concurrently; the agent must not lose or corrupt tool-call parts on
// the assistant message (#17).
type parallelToolStreamModel struct{ calls int }

func (m *parallelToolStreamModel) Provider() string { return "fake" }
func (m *parallelToolStreamModel) Model() string    { return "fake-model" }
func (m *parallelToolStreamModel) Generate(context.Context, fantasy.Call) (*fantasy.Response, error) {
	return &fantasy.Response{FinishReason: fantasy.FinishReasonStop}, nil
}
func (m *parallelToolStreamModel) Stream(ctx context.Context, _ fantasy.Call) (fantasy.StreamResponse, error) {
	calls := m.calls
	return func(yield func(fantasy.StreamPart) bool) {
		for i := range calls {
			id := fmt.Sprintf("call-%d", i)
			if !yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeToolInputStart, ID: id, ToolCallName: "grep"}) {
				return
			}
			if !yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeToolInputDelta, ID: id, Delta: `{"pattern":"x"}`}) {
				return
			}
			if !yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeToolInputEnd, ID: id}) {
				return
			}
		}
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonToolCalls})
	}, nil
}
func (m *parallelToolStreamModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	return nil, errors.New("not implemented")
}
func (m *parallelToolStreamModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	return nil, errors.New("not implemented")
}

// noopGrepTool satisfies AgentTool for parallel execution.
type noopGrepTool struct{}

func (noopGrepTool) Info() fantasy.ToolInfo {
	return fantasy.ToolInfo{
		Name:        "grep",
		Description: "noop",
		Parameters:  map[string]any{"pattern": map[string]any{"type": "string"}},
		Required:    []string{"pattern"},
	}
}
func (noopGrepTool) Run(context.Context, fantasy.ToolCall) (fantasy.ToolResponse, error) {
	return fantasy.NewTextResponse("ok"), nil
}
func (noopGrepTool) ProviderOptions() fantasy.ProviderOptions   { return nil }
func (noopGrepTool) SetProviderOptions(fantasy.ProviderOptions) {}

func TestParallelToolCallsDoNotLoseParts(t *testing.T) {
	t.Parallel()

	env := testEnv(t)
	model := &parallelToolStreamModel{calls: 8}
	sa := testSessionAgent(env, model, model, "system", noopGrepTool{}).(*sessionAgent)

	sess, err := env.sessions.Create(t.Context(), "parallel tools")
	require.NoError(t, err)

	_, err = sa.Run(t.Context(), SessionAgentCall{
		SessionID: sess.ID,
		Prompt:    "grep many things",
	})
	require.NoError(t, err)

	msgs, err := env.messages.List(t.Context(), sess.ID)
	require.NoError(t, err)

	var found int
	for _, msg := range msgs {
		if msg.Role != message.Assistant {
			continue
		}
		found = len(msg.ToolCalls())
	}
	require.Equal(t, 8, found, "all parallel tool calls must be recorded exactly once")

	// Sanity: transcript renders and tool results were created.
	joined := strings.Builder{}
	for _, msg := range msgs {
		joined.WriteString(string(msg.Role))
		joined.WriteString("|")
	}
	require.Contains(t, joined.String(), "tool|")
}
