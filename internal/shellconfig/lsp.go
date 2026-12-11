package shellconfig

import (
	"context"
	"errors"
	"io"
)

// handleLSP is a tombstone for the removed lsp builtin. Legacy crushrc
// scripts must fail loudly at load instead of silently dropping their
// lsp lines: without a handler, `lsp` falls through to external-command
// lookup, whose exit 127 the embedded shell tolerates mid-script.
func handleLSP(_ context.Context, _ []string, _ io.Reader, _, _ io.Writer) error {
	return errors.New("lsp builtin was removed from Crush: delete lsp lines from crushrc and run your build or tests for diagnostics")
}
