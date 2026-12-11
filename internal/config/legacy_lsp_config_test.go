package config

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestLegacyLSPConfigKeysAreInert pins that config files written before LSP
// removal — with top-level `lsp` and `options.auto_lsp`/`debug_lsp` keys —
// still load after the fields are deleted: the loader's plain
// encoding/json unmarshal path ignores unknown keys instead of rejecting
// the whole config.
func TestLegacyLSPConfigKeysAreInert(t *testing.T) {
	t.Parallel()

	data := []byte(`{
		"lsp": {"gopls": {"command": "gopls", "filetypes": ["go"]}},
		"options": {"auto_lsp": true, "debug_lsp": true}
	}`)
	var cfg Config
	require.NoError(t, json.Unmarshal(data, &cfg))
}
