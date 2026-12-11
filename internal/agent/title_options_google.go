//go:build !nogoogle

package agent

import (
	"strings"

	"charm.land/fantasy"
	lpgoogle "github.com/charmbracelet/crush/internal/agent/liteprovider/google"
)

// disableGoogleThinking sets the cheapest valid thinking config for
// a title call. Gemini 2.x models take a thinking budget (zero
// disables thinking; the provider clamps sub-128 budgets); newer
// models take a thinking level. The two are mutually exclusive, so
// only one field is ever set.
func disableGoogleThinking(opts fantasy.ProviderOptions, model Model) {
	o, ok := opts[lpgoogle.Name].(*lpgoogle.ProviderOptions)
	if !ok || o == nil {
		return
	}
	if strings.HasPrefix(model.CatwalkCfg.ID, "gemini-2") {
		budget := int64(0)
		o.ThinkingConfig = &lpgoogle.ThinkingConfig{ThinkingBudget: &budget}
		return
	}
	level := lpgoogle.ThinkingLevelMinimal
	o.ThinkingConfig = &lpgoogle.ThinkingConfig{ThinkingLevel: &level}
}
