package cmd

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// TestResolveCwdReturnsAbsolutePath guards a relative --cwd being sent to
// the server, which resolves it against its own working directory.
func TestResolveCwdReturnsAbsolutePath(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "proj", "sub"), 0o755))
	for flag, want := range map[string]string{"sub": "proj/sub", "..": "."} {
		t.Chdir(filepath.Join(root, "proj"))
		cmd := &cobra.Command{}
		cmd.Flags().String("cwd", "", "")
		require.NoError(t, cmd.Flags().Set("cwd", flag))
		got, err := ResolveCwd(cmd)
		require.NoError(t, err)
		require.Equal(t, filepath.Join(root, filepath.FromSlash(want)), got)

		again, err := ResolveCwd(cmd)
		require.NoError(t, err)
		require.Equal(t, got, again, "a second call must not re-resolve the relative flag")
	}
}

func TestClientServerModeEnvDecides(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("CRUSH_GLOBAL_CONFIG", t.TempDir())
	t.Setenv("CRUSH_GLOBAL_DATA", t.TempDir())
	t.Setenv("CRUSH_SERVER_IDLE_TIMEOUT", "")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "crush.json"),
		[]byte(`{"options":{"experimental":{"client_server":true,"server_idle_timeout":7}}}`), 0o644))

	cmd := &cobra.Command{}
	cmd.Flags().String("cwd", "", "")

	t.Setenv("CRUSH_CLIENT_SERVER", "false")
	on, store, err := clientServerMode(cmd)
	require.NoError(t, err)
	require.False(t, on, "the environment must win over the config")
	require.Nil(t, store)
	require.Empty(t, os.Getenv("CRUSH_SERVER_IDLE_TIMEOUT"))

	t.Setenv("CRUSH_CLIENT_SERVER", "true")
	on, store, err = clientServerMode(cmd)
	require.NoError(t, err)
	require.True(t, on)
	require.Nil(t, store)
	require.Equal(t, "7", os.Getenv("CRUSH_SERVER_IDLE_TIMEOUT"))
}

// TestClientServerMode_DefaultOnUnset guards the step-0 default flip
// at the mode-decision layer: with nothing configured, client/server
// mode is on off Windows (the Windows default is pinned separately
// via the GOOS seam), an explicit false opts out to local mode with
// the loaded store kept, and the environment still wins both ways.
func TestClientServerMode_DefaultOnUnset(t *testing.T) {
	// Not parallel: it sets env vars and chdirs.
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("CRUSH_GLOBAL_CONFIG", t.TempDir())
	t.Setenv("CRUSH_GLOBAL_DATA", t.TempDir())
	t.Setenv("CRUSH_CLIENT_SERVER", "")
	t.Setenv("CRUSH_SERVER_IDLE_TIMEOUT", "")

	cmd := &cobra.Command{}
	cmd.Flags().String("cwd", "", "")
	cmd.Flags().String("data-dir", "", "")
	cmd.Flags().Bool("debug", false, "")
	cmd.SetContext(t.Context())

	// No crush.json at all: the new default applies.
	on, store, err := clientServerMode(cmd)
	require.NoError(t, err)
	if runtime.GOOS == "windows" {
		require.False(t, on, "unset must stay local on Windows")
		require.NotNil(t, store, "local mode keeps the loaded store")
	} else {
		require.True(t, on, "unset must default to client/server mode off Windows")
		require.Nil(t, store)
	}

	// Explicit false opts out to local mode off Windows too.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "crush.json"),
		[]byte(`{"options":{"experimental":{"client_server":false}}}`), 0o644))
	on, store, err = clientServerMode(cmd)
	require.NoError(t, err)
	require.False(t, on, "an explicit false must opt out to local mode")
	require.NotNil(t, store, "local mode keeps the loaded store")

	// The environment wins over the explicit config both ways, and
	// over the new default.
	t.Setenv("CRUSH_CLIENT_SERVER", "true")
	on, _, err = clientServerMode(cmd)
	require.NoError(t, err)
	require.True(t, on, "env true must win over an explicit false")

	t.Setenv("CRUSH_CLIENT_SERVER", "false")
	on, _, err = clientServerMode(cmd)
	require.NoError(t, err)
	require.False(t, on, "env false must win over the default and config")
}

// TestClientServerMode_WindowsDefaultStaysLocal pins the Windows
// half of the flip through the real mode decision on any host: an
// unset config stays local on Windows, while explicit config and
// environment values still win there.
func TestClientServerMode_WindowsDefaultStaysLocal(t *testing.T) {
	// Not parallel: it swaps the GOOS seam and sets env vars.
	origGOOS := clientServerGOOS
	clientServerGOOS = "windows"
	t.Cleanup(func() { clientServerGOOS = origGOOS })

	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("CRUSH_GLOBAL_CONFIG", t.TempDir())
	t.Setenv("CRUSH_GLOBAL_DATA", t.TempDir())
	t.Setenv("CRUSH_CLIENT_SERVER", "")

	cmd := &cobra.Command{}
	cmd.Flags().String("cwd", "", "")
	cmd.Flags().String("data-dir", "", "")
	cmd.Flags().Bool("debug", false, "")
	cmd.SetContext(t.Context())

	on, store, err := clientServerMode(cmd)
	require.NoError(t, err)
	require.False(t, on, "an unset config must stay local on Windows")
	require.NotNil(t, store, "local mode keeps the loaded store")

	// An explicit true still opts in on Windows.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "crush.json"),
		[]byte(`{"options":{"experimental":{"client_server":true}}}`), 0o644))
	on, _, err = clientServerMode(cmd)
	require.NoError(t, err)
	require.True(t, on, "an explicit true must win over the Windows default")

	// And the environment still wins on Windows.
	t.Setenv("CRUSH_CLIENT_SERVER", "true")
	on, _, err = clientServerMode(cmd)
	require.NoError(t, err)
	require.True(t, on, "env true must win on Windows too")
	t.Setenv("CRUSH_CLIENT_SERVER", "false")
	on, _, err = clientServerMode(cmd)
	require.NoError(t, err)
	require.False(t, on, "env false must win on Windows too")
}
