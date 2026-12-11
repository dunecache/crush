package agent

import (
	"slices"
	"strings"

	"charm.land/catwalk/v3/pkg/catwalk"
	"charm.land/fantasy"
	"github.com/charmbracelet/crush/internal/agent/hyper"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/anthropic"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/azure"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/openai"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/openaicompat"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/openrouter"
	"github.com/charmbracelet/crush/internal/agent/liteprovider/vercel"
	"github.com/charmbracelet/crush/internal/config"
)

// titleProviderOptions builds provider options for a title call with
// thinking turned off, reusing getProviderOptions so each provider
// gets its own spelling (reasoning_effort, thinking disabled,
// enable_thinking, and so on). The model is cloned with thinking
// off and the lowest supported effort, then the parsed options are
// post-processed where the clone alone is not enough. A model with
// no provider config gets nil options, keeping the bare call.
func (c *coordinator) titleProviderOptions(model Model) fantasy.ProviderOptions {
	if c == nil || c.cfg == nil || c.cfg.Config() == nil {
		return nil
	}
	providerCfg, ok := c.cfg.Config().Providers.Get(model.ModelCfg.Provider)
	if !ok {
		return nil
	}
	clone := model
	clone.ModelCfg.Think = false
	clone.ModelCfg.ReasoningEffort = minimalEffort(model.CatwalkCfg.ReasoningEffortLevels())
	// User-set provider options may force thinking on; the title
	// call must not inherit them.
	clone.ModelCfg.ProviderOptions = nil
	opts := getProviderOptions(clone, providerCfg)
	disableTitleThinking(opts, providerCfg, model)
	return opts
}

// minimalEffort picks the lowest reasoning effort a model lists,
// preferring the conventional no/low spellings.
func minimalEffort(levels []string) string {
	for _, want := range []string{"none", "minimal", "minimum", "low"} {
		if slices.Contains(levels, want) {
			return want
		}
	}
	if len(levels) > 0 {
		return levels[0]
	}
	return ""
}

// disableTitleThinking turns thinking off in already-parsed title
// options. OpenAI-compatible extras are handled by the thinking-off
// clone feeding getProviderOptions, so only typed-option providers
// need work here.
func disableTitleThinking(opts fantasy.ProviderOptions, providerCfg config.ProviderConfig, model Model) {
	if len(opts) == 0 {
		return
	}
	switch servingProvider(providerCfg, model.CatwalkCfg) {
	case openai.Name, azure.Name:
		disableOpenAIThinking(opts, model)
	case anthropic.Name, bedrockProviderName:
		disableAnthropicThinking(opts, model)
	case openrouter.Name:
		if o, ok := opts[openrouter.Name].(*openrouter.ProviderOptions); ok && o != nil {
			disabled := false
			o.Reasoning = &openrouter.ReasoningOptions{Enabled: &disabled}
		}
	case vercel.Name:
		if o, ok := opts[vercel.Name].(*vercel.ProviderOptions); ok && o != nil {
			disabled := false
			o.Reasoning = &vercel.ReasoningOptions{Enabled: &disabled}
		}
	case googleProviderName:
		disableGoogleThinking(opts, model)
	case openaicompat.Name, hyper.Name:
		disableOpenAICompatThinking(opts, providerCfg, model)
	}
}

func disableOpenAIThinking(opts fantasy.ProviderOptions, model Model) {
	// Prefer the lowest effort the model lists. "none" is only
	// valid when listed (or when the model has no effort levels, in
	// which case the provider default applies and "none" is the
	// standard OpenAI spelling).
	effort := openai.ReasoningEffortNone
	if levels := model.CatwalkCfg.ReasoningEffortLevels(); len(levels) > 0 {
		effort = openai.ReasoningEffort(minimalEffort(levels))
	}
	for _, key := range []string{openai.Name, azure.Name} {
		switch o := opts[key].(type) {
		case *openai.ProviderOptions:
			if o != nil {
				o.ReasoningEffort = &effort
			}
		case *openai.ResponsesProviderOptions:
			if o != nil {
				o.ReasoningEffort = &effort
			}
		}
	}
}

func disableAnthropicThinking(opts fantasy.ProviderOptions, model Model) {
	o, ok := opts[anthropic.Name].(*anthropic.ProviderOptions)
	if !ok || o == nil {
		return
	}
	o.Thinking = nil
	if len(model.CatwalkCfg.ReasoningEffortLevels()) > 0 {
		effort := anthropic.EffortLow
		o.Effort = &effort
	} else {
		o.Effort = nil
	}
}

// disableOpenAICompatThinking forces the off-switches the
// thinking-off clone may not reach: Fireworks and ZAI/DeepSeek
// enable thinking whenever any effort is set, MiniMax on
// OpenCode Go/Zen adapts when Think or an effort is set, and Baseten
// enables thinking on any effort. The clone clears Think and picks
// the minimal listed effort, which still reads as "on" to those
// providers, so set their explicit disabled spellings here.
func disableOpenAICompatThinking(opts fantasy.ProviderOptions, providerCfg config.ProviderConfig, model Model) {
	o, ok := opts[openaicompat.Name].(*openaicompat.ProviderOptions)
	if !ok || o == nil {
		return
	}
	if o.ExtraBody == nil {
		o.ExtraBody = make(map[string]any)
	}
	switch providerCfg.ID {
	case hyper.Name:
		o.ExtraBody["thinking"] = false
	case string(catwalk.InferenceProviderZAI), string(catwalk.InferenceProviderDeepSeek):
		o.ExtraBody["thinking"] = map[string]any{"type": "disabled"}
	case string(catwalk.InferenceProviderFireworks):
		o.ExtraBody["thinking"] = map[string]any{"type": "disabled"}
	case string(catwalk.InferenceProviderBaseten):
		o.ExtraBody["chat_template_args"] = map[string]any{"enable_thinking": false}
	case string(catwalk.InferenceProviderOpenCodeGo), string(catwalk.InferenceProviderOpenCodeZen):
		if strings.HasPrefix(strings.ToLower(model.CatwalkCfg.ID), "minimax") {
			o.ExtraBody["thinking"] = map[string]any{"type": "disabled"}
		}
	case string(catwalk.InferenceProviderAlibabaSingapore), string(catwalk.InferenceProviderAlibabaUS):
		o.ExtraBody["enable_thinking"] = false
	}
}

func supportsEffort(model Model, effort string) bool {
	return slices.Contains(model.CatwalkCfg.ReasoningEffortLevels(), effort)
}
