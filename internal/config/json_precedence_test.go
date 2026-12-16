package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/charmbracelet/crush/internal/config"
	"github.com/stretchr/testify/require"
)

// TestJSONDotCrushJSONTakesPrecedence verifies that a project-local
// .crush.json overrides crush.json in the same directory on conflicting
// settings, mirroring the Rust loader's discovery order.
func TestJSONDotCrushJSONTakesPrecedence(t *testing.T) {
	isolated := t.TempDir()
	t.Setenv("HOME", isolated)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(isolated, ".config"))
	t.Setenv("XDG_DATA_HOME", filepath.Join(isolated, ".local", "share"))
	t.Setenv("CRUSH_GLOBAL_CONFIG", filepath.Join(isolated, ".config", "crush"))
	t.Setenv("CRUSH_GLOBAL_DATA", filepath.Join(isolated, ".local", "share", "crush"))

	workDir := t.TempDir()
	dataDir := t.TempDir()
	require.NoError(t, os.WriteFile(
		filepath.Join(workDir, "crush.json"),
		[]byte(`{"options":{"notifications":"bell"}}`), 0o644,
	))
	require.NoError(t, os.WriteFile(
		filepath.Join(workDir, ".crush.json"),
		[]byte(`{"options":{"notifications":"osc"}}`), 0o644,
	))

	store, err := config.Load(t.Context(), workDir, dataDir, false)
	require.NoError(t, err)
	require.Equal(t, "osc", store.Config().Options.Notifications,
		".crush.json should win over crush.json")
}
