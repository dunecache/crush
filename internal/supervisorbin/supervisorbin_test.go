package supervisorbin

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestExtractTo_WritesHashKeyedExecutable guards the extraction
// layout: bytes land at <cacheRoot>/<sha256[:16]>/crush-supervisor
// with mode 0700, so concurrent extractors key on content.
func TestExtractTo_WritesHashKeyedExecutable(t *testing.T) {
	t.Parallel()
	data := []byte("#!/bin/sh\necho fake-supervisor\n")
	cacheRoot := t.TempDir()

	path, err := extractTo(data, cacheRoot)
	require.NoError(t, err)

	sum := sha256.Sum256(data)
	want := filepath.Join(cacheRoot, hex.EncodeToString(sum[:])[:16], "crush-supervisor")
	require.Equal(t, want, path)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, data, got)

	// POSIX mode bits are meaningless on Windows (extraction is
	// stubbed there in production); only assert them on Unix.
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o700), info.Mode().Perm())

		dirInfo, err := os.Stat(filepath.Dir(path))
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())
	}
}

// TestExtractTo_Idempotent guards the second-call path: an existing
// file with matching content is reused untouched.
func TestExtractTo_Idempotent(t *testing.T) {
	t.Parallel()
	data := []byte("fake-supervisor-bytes")
	cacheRoot := t.TempDir()

	first, err := extractTo(data, cacheRoot)
	require.NoError(t, err)
	before, err := os.Stat(first)
	require.NoError(t, err)

	second, err := extractTo(data, cacheRoot)
	require.NoError(t, err)
	require.Equal(t, first, second)

	after, err := os.Stat(second)
	require.NoError(t, err)
	require.True(t, before.ModTime().Equal(after.ModTime()),
		"idempotent extraction must not rewrite an intact file")

	got, err := os.ReadFile(second)
	require.NoError(t, err)
	require.Equal(t, data, got)
}

// TestExtractTo_ReplacesCorrupt guards against a stale or partial
// file at the hash-keyed path: mismatched content is rewritten via
// the temp+rename path.
func TestExtractTo_ReplacesCorrupt(t *testing.T) {
	t.Parallel()
	data := []byte("correct-bytes")
	cacheRoot := t.TempDir()

	path, err := extractTo(data, cacheRoot)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, []byte("corrupt"), 0o700))

	again, err := extractTo(data, cacheRoot)
	require.NoError(t, err)
	require.Equal(t, path, again)

	got, err := os.ReadFile(again)
	require.NoError(t, err)
	require.Equal(t, data, got)
}

// TestExtractTo_RejectsEmpty guards the stub path: no bytes must
// error rather than writing an empty executable.
func TestExtractTo_RejectsEmpty(t *testing.T) {
	t.Parallel()

	_, err := extractTo(nil, t.TempDir())
	require.Error(t, err)
}

// TestAvailable_ReflectsEmbeddedBytes guards the stub contract:
// without an embedded binary for this platform Available is false
// and Extract errors; with one, Available is true.
func TestAvailable_ReflectsEmbeddedBytes(t *testing.T) {
	t.Parallel()

	if len(embeddedBytes()) == 0 {
		require.False(t, Available())
		_, err := Extract()
		require.Error(t, err)
	} else {
		require.True(t, Available())
	}
}
