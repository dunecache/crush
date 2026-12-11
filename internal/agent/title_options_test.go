package agent

import (
	"context"
	"sync/atomic"
	"testing"

	"charm.land/catwalk/v3/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/anthropic"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/openai"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/openaicompat"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/openrouter"
	"github.com/charmbracelet/crush/internal/config"
	"github.com/charmbracelet/crush/internal/csync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testTitleCoordinator(providers map[string]config.ProviderConfig) *coordinator {
	cfg := &config.Config{Options: &config.Options{}, Providers: csync.NewMap[string, config.ProviderConfig]()}
	for id, pc := range providers {
		cfg.Providers.Set(id, pc)
	}
	return &coordinator{cfg: config.NewTestStore(cfg)}
}

func TestTitleMaxTokens(t *testing.T) {
	t.Parallel()

	reasoning := catwalk.Model{
		ID:               "reasoner",
		DefaultMaxTokens: 8192,
		Reasoning:        catwalk.Reasoning{Thinking: catwalk.ThinkingAlways},
	}
	tests := []struct {
		name  string
		model Model
		want  int64
	}{
		{"non-reasoning", Model{CatwalkCfg: catwalk.Model{ID: "plain"}}, 256},
		{"reasoning uses default", Model{CatwalkCfg: reasoning}, 8192},
		{"reasoning zero default floors", Model{CatwalkCfg: catwalk.Model{
			ID:        "reasoner",
			Reasoning: catwalk.Reasoning{Thinking: catwalk.ThinkingAlways},
		}}, 1024},
		{"override wins", Model{
			CatwalkCfg: reasoning,
			ModelCfg:   config.SelectedModel{MaxTokens: 512},
		}, 512},
		{"override floored", Model{
			CatwalkCfg: reasoning,
			ModelCfg:   config.SelectedModel{MaxTokens: 10},
		}, 256},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, titleMaxTokens(tc.model))
		})
	}
}

func TestCleanTitle(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "Hello world", cleanTitle("<think>secret</think>\nHello world"))
	assert.Equal(t, "Hello", cleanTitle("Hello</think>"))
	assert.Equal(t, "", cleanTitle("<think>only thinking</think>"))
}

func TestTitleProviderOptionsOpenAI(t *testing.T) {
	t.Parallel()
	model := Model{
		CatwalkCfg: catwalk.Model{
			ID: "gpt-5-mini",
			Reasoning: catwalk.Reasoning{
				Thinking:     catwalk.ThinkingToggleable,
				EffortLevels: catwalk.NewEffortLevels("minimal", "low", "medium", "high"),
			},
		},
		ModelCfg: config.SelectedModel{Provider: "openai", Model: "gpt-5-mini", ReasoningEffort: "high", Think: true},
	}
	providerCfg := config.ProviderConfig{ID: "openai", Type: catwalk.Type(openai.Name)}
	c := testTitleCoordinator(map[string]config.ProviderConfig{"openai": providerCfg})

	opts := c.titleProviderOptions(model)
	raw, ok := opts[openai.Name]
	require.True(t, ok)
	switch o := raw.(type) {
	case *openai.ProviderOptions:
		require.NotNil(t, o.ReasoningEffort)
		assert.Equal(t, openai.ReasoningEffortMinimal, *o.ReasoningEffort)
	case *openai.ResponsesProviderOptions:
		require.NotNil(t, o.ReasoningEffort)
		assert.Equal(t, openai.ReasoningEffortMinimal, *o.ReasoningEffort)
	default:
		t.Fatalf("unexpected options type %T", raw)
	}
}

func TestTitleProviderOptionsAnthropic(t *testing.T) {
	t.Parallel()
	model := Model{
		CatwalkCfg: catwalk.Model{
			ID: "claude-opus-4-7",
			Reasoning: catwalk.Reasoning{
				Thinking:     catwalk.ThinkingToggleable,
				EffortLevels: catwalk.NewEffortLevels("low", "medium", "high", "max"),
			},
		},
		ModelCfg: config.SelectedModel{Provider: "anthropic", Model: "claude-opus-4-7", Think: true},
	}
	providerCfg := config.ProviderConfig{ID: "anthropic", Type: catwalk.Type(anthropic.Name)}
	c := testTitleCoordinator(map[string]config.ProviderConfig{"anthropic": providerCfg})

	opts := c.titleProviderOptions(model)
	raw, ok := opts[anthropic.Name]
	require.True(t, ok)
	parsed, ok := raw.(*anthropic.ProviderOptions)
	require.True(t, ok)
	assert.Nil(t, parsed.Thinking)
	require.NotNil(t, parsed.Effort)
	assert.Equal(t, anthropic.EffortLow, *parsed.Effort)
}

func TestTitleProviderOptionsOpenAICompatExtras(t *testing.T) {
	t.Parallel()
	// ZAI/DeepSeek-style providers carry thinking in extra_body; the
	// thinking-off clone must produce a disabled thinking block.
	model := Model{
		CatwalkCfg: catwalk.Model{
			ID: "glm-5.2",
			Reasoning: catwalk.Reasoning{
				Thinking:     catwalk.ThinkingToggleable,
				EffortLevels: catwalk.NewEffortLevels("high", "max"),
			},
		},
		ModelCfg: config.SelectedModel{Provider: string(catwalk.InferenceProviderZAI), Model: "glm-5.2", Think: true},
	}
	providerCfg := config.ProviderConfig{
		ID:   string(catwalk.InferenceProviderZAI),
		Type: openaicompat.Name,
	}
	c := testTitleCoordinator(map[string]config.ProviderConfig{string(catwalk.InferenceProviderZAI): providerCfg})

	opts := c.titleProviderOptions(model)
	raw, ok := opts[openaicompat.Name]
	require.True(t, ok)
	parsed, ok := raw.(*openaicompat.ProviderOptions)
	require.True(t, ok)
	require.NotNil(t, parsed.ReasoningEffort)
	assert.Equal(t, "high", string(*parsed.ReasoningEffort))
	thinking, ok := parsed.ExtraBody["thinking"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "disabled", thinking["type"])
}

func TestTitleProviderOptionsUnknownProvider(t *testing.T) {
	t.Parallel()
	c := testTitleCoordinator(nil)
	model := Model{ModelCfg: config.SelectedModel{Provider: "missing"}}
	assert.Empty(t, c.titleProviderOptions(model))
}

func TestTitleProviderOptionsOpenRouterDisablesReasoning(t *testing.T) {
	t.Parallel()
	model := Model{
		CatwalkCfg: catwalk.Model{
			ID: "some/reasoner",
			Reasoning: catwalk.Reasoning{
				Thinking:     catwalk.ThinkingToggleable,
				EffortLevels: catwalk.NewEffortLevels("high"),
			},
		},
		ModelCfg: config.SelectedModel{Provider: "openrouter", Model: "some/reasoner", ReasoningEffort: "high"},
	}
	providerCfg := config.ProviderConfig{ID: string(catwalk.InferenceProviderOpenRouter), Type: openrouter.Name}
	c := testTitleCoordinator(map[string]config.ProviderConfig{"openrouter": providerCfg})

	opts := c.titleProviderOptions(model)
	raw, ok := opts[openrouter.Name]
	require.True(t, ok)
	parsed, ok := raw.(*openrouter.ProviderOptions)
	require.True(t, ok)
	require.NotNil(t, parsed.Reasoning)
	require.NotNil(t, parsed.Reasoning.Enabled)
	assert.False(t, *parsed.Reasoning.Enabled)
}

// lengthLimitedModel always finishes with FinishReasonLength while
// returning fixed text, simulating a reasoning model whose budget
// ran out mid-reply.
type lengthLimitedModel struct {
	text  string
	calls atomic.Int64
	last  atomic.Value // fantasy.Call
}

func (m *lengthLimitedModel) Provider() string { return "fake" }
func (m *lengthLimitedModel) Model() string    { return "fake-length-model" }

func (m *lengthLimitedModel) Generate(_ context.Context, call fantasy.Call) (*fantasy.Response, error) {
	m.calls.Add(1)
	m.last.Store(call)
	return &fantasy.Response{
		Content:      fantasy.ResponseContent{fantasy.TextContent{Text: m.text}},
		FinishReason: fantasy.FinishReasonLength,
	}, nil
}

func (m *lengthLimitedModel) Stream(_ context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	m.calls.Add(1)
	m.last.Store(call)
	text := m.text
	return func(yield func(fantasy.StreamPart) bool) {
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextStart, ID: "1"})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "1", Delta: text})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextEnd, ID: "1"})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonLength})
	}, nil
}

func (m *lengthLimitedModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	return nil, assert.AnError
}

func (m *lengthLimitedModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	return nil, assert.AnError
}

func TestTitle_SalvagesLengthLimitedReply(t *testing.T) {
	t.Parallel()
	env := testEnv(t)
	small := &lengthLimitedModel{text: "Salvaged Title"}
	large := &lengthLimitedModel{text: "Large Title"}
	sa := testSessionAgent(env, large, small, "system").(*sessionAgent)

	sess, err := env.sessions.Create(t.Context(), "Untitled")
	require.NoError(t, err)
	sa.GenerateTitle(t.Context(), sess.ID, "hello there")

	got, err := env.sessions.Get(t.Context(), sess.ID)
	require.NoError(t, err)
	assert.Equal(t, "Salvaged Title", got.Title)
	assert.EqualValues(t, 1, small.calls.Load(), "salvage must not fall through to the large model")
}

func TestTitle_EmptyLengthLimitedFallsThrough(t *testing.T) {
	t.Parallel()
	env := testEnv(t)
	small := &lengthLimitedModel{text: "<think>still thinking</think>"}
	large := &lengthLimitedModel{text: "Large Title"}
	sa := testSessionAgent(env, large, small, "system").(*sessionAgent)

	sess, err := env.sessions.Create(t.Context(), "Untitled")
	require.NoError(t, err)
	sa.GenerateTitle(t.Context(), sess.ID, "hello there")

	got, err := env.sessions.Get(t.Context(), sess.ID)
	require.NoError(t, err)
	assert.Equal(t, "Large Title", got.Title)
}
