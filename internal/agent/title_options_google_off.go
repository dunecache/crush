//go:build nogoogle

package agent

import "charm.land/fantasy"

// disableGoogleThinking is a no-op in nogoogle builds, where the
// Google provider is excluded.
func disableGoogleThinking(fantasy.ProviderOptions, Model) {}
