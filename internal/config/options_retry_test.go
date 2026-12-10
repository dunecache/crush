package config

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOptionsRetryDefaults(t *testing.T) {
	t.Parallel()

	var options Options
	require.Equal(t, 0, options.GetRetryMaxAttempts())
	require.Equal(t, 2*time.Second, options.GetRetryInitialDelay())
	require.Equal(t, 8*time.Second, options.GetRetryMaxDelay())
}

func TestOptionsRetryValues(t *testing.T) {
	t.Parallel()

	attempts, initial, ceiling := 5, 1, 60
	options := Options{
		RetryMaxAttempts:  &attempts,
		RetryInitialDelay: &initial,
		RetryMaxDelay:     &ceiling,
	}
	require.Equal(t, 5, options.GetRetryMaxAttempts())
	require.Equal(t, time.Second, options.GetRetryInitialDelay())
	require.Equal(t, DefaultRetryMaxDelay, options.GetRetryMaxDelay(), "60s clamps to the documented 8s ceiling (#47)")
}

func TestOptionsRetryNonPositive(t *testing.T) {
	t.Parallel()

	attempts, initial, ceiling := -1, 0, -1
	options := Options{
		RetryMaxAttempts:  &attempts,
		RetryInitialDelay: &initial,
		RetryMaxDelay:     &ceiling,
	}
	require.Equal(t, 0, options.GetRetryMaxAttempts(), "negative attempts mean unlimited")
	require.Equal(t, DefaultRetryInitialDelay, options.GetRetryInitialDelay())
	require.Equal(t, DefaultRetryMaxDelay, options.GetRetryMaxDelay())
}

func TestOptionsRetryFromJSON(t *testing.T) {
	t.Parallel()

	var cfg Config
	require.NoError(t, json.Unmarshal([]byte(`{"options":{"retry_max_attempts":4,"retry_initial_delay":3,"retry_max_delay":45}}`), &cfg))
	require.Equal(t, 4, cfg.Options.GetRetryMaxAttempts())
	require.Equal(t, 3*time.Second, cfg.Options.GetRetryInitialDelay())
	require.Equal(t, DefaultRetryMaxDelay, cfg.Options.GetRetryMaxDelay(), "45s clamps to the documented 8s ceiling (#47)")
}

// TestOptionsRetryCeilingEnforced verifies the documented 8s ceiling:
// max delay clamps to DefaultRetryMaxDelay and initial clamps to max (#47).
func TestOptionsRetryCeilingEnforced(t *testing.T) {
	t.Parallel()

	attempts, initial, ceiling := 5, 1, 60
	options := Options{
		RetryMaxAttempts:  &attempts,
		RetryInitialDelay: &initial,
		RetryMaxDelay:     &ceiling,
	}
	require.Equal(t, DefaultRetryMaxDelay, options.GetRetryMaxDelay(),
		"user ceiling above the documented max must clamp")

	bigInitial, smallCeiling := 120, 4
	options2 := Options{RetryInitialDelay: &bigInitial, RetryMaxDelay: &smallCeiling}
	require.Equal(t, 4*time.Second, options2.GetRetryInitialDelay(),
		"initial delay must not exceed max delay")
	require.Equal(t, 4*time.Second, options2.GetRetryMaxDelay())
}
