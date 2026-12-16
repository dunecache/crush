package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/charmbracelet/crush/internal/config"
	"github.com/charmbracelet/crush/internal/csync"
	"github.com/stretchr/testify/require"
)

func newAliasConfig(aliases map[string]string) *config.Config {
	providers := csync.NewMap[string, config.ProviderConfig]()
	providers.Set("custom", config.ProviderConfig{ID: "custom", ToolAliases: aliases})
	return &config.Config{Providers: providers}
}

func TestSanitizeProviderToolAliasesKeepsRawPairs(t *testing.T) {
	t.Parallel()

	cfg := newAliasConfig(map[string]string{"peek": "read"})
	cfg.SanitizeProviderToolAliases()
	provider, ok := cfg.Providers.Get("custom")
	require.True(t, ok)
	require.Equal(t, map[string]string{"peek": "read"}, provider.ToolAliases,
		"direction is resolved when the actual tool list is known")
}

func TestSanitizeProviderToolAliasesDropsInvalidEntries(t *testing.T) {
	t.Parallel()

	cfg := newAliasConfig(map[string]string{
		"good":   "read",
		"read":   "grep",  // both names are built-in tools: ambiguous
		"bad!":   "write", // invalid alias name
		"same":   "same",
		"lsp_ls": "ls", // valid alias
	})
	cfg.SanitizeProviderToolAliases()
	provider, _ := cfg.Providers.Get("custom")
	require.Equal(t, map[string]string{
		"good":   "read",
		"lsp_ls": "ls",
	}, provider.ToolAliases)
}

func TestSanitizeProviderParamAliases(t *testing.T) {
	t.Parallel()

	providers := csync.NewMap[string, config.ProviderConfig]()
	providers.Set("custom", config.ProviderConfig{
		ID:          "custom",
		ToolAliases: map[string]string{"peek": "read"},
		ToolParamAliases: map[string]map[string]string{
			"peek":   {"file_path": "path", "bad!": "line"},
			"other":  {"x": "y"}, // no such alias
			"nested": nil,
		},
	})
	cfg := &config.Config{Providers: providers}
	cfg.SanitizeProviderToolAliases()
	provider, _ := cfg.Providers.Get("custom")
	require.Equal(t, map[string]map[string]string{"peek": {"file_path": "path"}}, provider.ToolParamAliases)
}

func TestProviderToolAliasesFromJSON(t *testing.T) {
	t.Setenv("CRUSH_GLOBAL_CONFIG", t.TempDir())
	t.Setenv("CRUSH_GLOBAL_DATA", t.TempDir())
	t.Setenv("CRUSH_DISABLE_PROVIDER_AUTO_UPDATE", "1")

	workDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "crush.json"), []byte(`{
		"providers": {
			"custom": {
				"type": "openai-compat",
				"base_url": "http://localhost:1/v1",
				"api_key": "k",
				"tool_aliases": {"peek": "read", "lookup": "grep"},
				"tool_param_aliases": {"peek": {"file_path": "path", "offset": "line"}},
				"models": [{"id": "m1", "name": "M1"}]
			}
		}
	}`), 0o644))

	store, err := config.Load(t.Context(), workDir, "", false)
	require.NoError(t, err)
	cfg := store.Config()
	cfg.SanitizeProviderToolAliases()

	provider, ok := cfg.Providers.Get("custom")
	require.True(t, ok)
	require.Equal(t, map[string]string{"peek": "read", "lookup": "grep"}, provider.ToolAliases)
	require.Equal(t, map[string]map[string]string{
		"peek": {"file_path": "path", "offset": "line"},
	}, provider.ToolParamAliases)
}
