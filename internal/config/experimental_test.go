package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExperimentalExportEnvKeepsEnvPriority(t *testing.T) {
	t.Setenv("CRUSH_CLIENT_SERVER", "false")
	t.Setenv("CRUSH_SERVER_READY_TIMEOUT", "")
	t.Setenv("CRUSH_SERVER_IDLE_TIMEOUT", "")
	t.Setenv("CRUSH_SERVER_DETACH_GRACE", "")

	on, ready, idle := true, 30, 0
	(&ExperimentalOptions{
		ClientServer:       &on,
		ServerReadyTimeout: &ready,
		ServerIdleTimeout:  &idle,
	}).ExportEnv()

	require.Equal(t, "false", os.Getenv("CRUSH_CLIENT_SERVER"))
	require.Equal(t, "30s", os.Getenv("CRUSH_SERVER_READY_TIMEOUT"))
	require.Equal(t, "0", os.Getenv("CRUSH_SERVER_IDLE_TIMEOUT"))
	require.Empty(t, os.Getenv("CRUSH_SERVER_DETACH_GRACE"))
}

// TestGetClientServer_DefaultOnOffWindows guards the step-0 default
// flip: unset client_server defaults on off Windows and stays local
// on Windows, while an explicit value always wins over the default.
func TestGetClientServer_DefaultOnOffWindows(t *testing.T) {
	// Not parallel: runtime.GOOS is fixed per test binary.
	on, off := true, false
	cases := []struct {
		name string
		opts *ExperimentalOptions
	}{
		{"nil options", nil},
		{"unset field", &ExperimentalOptions{}},
		{"explicit true", &ExperimentalOptions{ClientServer: &on}},
		{"explicit false", &ExperimentalOptions{ClientServer: &off}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.opts != nil && tc.opts.ClientServer != nil {
				require.Equal(t, *tc.opts.ClientServer, tc.opts.GetClientServer(),
					"an explicit value must win on every GOOS")
			} else if runtime.GOOS != "windows" {
				require.True(t, tc.opts.GetClientServer(),
					"unset must default on off Windows")
			} else {
				require.False(t, tc.opts.GetClientServer(),
					"unset must stay local on Windows")
			}
		})
	}
}

// TestGetClientServerForGOOS_WindowsStaysLocal pins the pure GOOS
// seam on any host: unset defaults on linux/darwin and local on
// windows, while explicit values win on every GOOS.
func TestGetClientServerForGOOS_WindowsStaysLocal(t *testing.T) {
	t.Parallel()

	on, off := true, false
	cases := []struct {
		name string
		opts *ExperimentalOptions
		// wantOffWindows is the expected result on linux/darwin.
		wantOffWindows bool
	}{
		{"nil options", nil, true},
		{"unset field", &ExperimentalOptions{}, true},
		{"explicit true", &ExperimentalOptions{ClientServer: &on}, true},
		{"explicit false", &ExperimentalOptions{ClientServer: &off}, false},
	}
	for _, tc := range cases {
		for _, goos := range []string{"linux", "darwin", "windows"} {
			want := tc.wantOffWindows
			if goos == "windows" && (tc.opts == nil || tc.opts.ClientServer == nil) {
				want = false
			}
			require.Equal(t, want, tc.opts.GetClientServerForGOOS(goos),
				"%s on %s", tc.name, goos)
		}
		// The runtime wrapper must agree with the pure seam.
		require.Equal(t, tc.opts.GetClientServerForGOOS(runtime.GOOS),
			tc.opts.GetClientServer(), "%s via runtime GOOS", tc.name)
	}
}

func TestLoadExperimental(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CRUSH_GLOBAL_CONFIG", t.TempDir())
	t.Setenv("CRUSH_GLOBAL_DATA", t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(dir, "crush.json"),
		[]byte(`{"options":{"experimental":{"client_server":true,"server_detach_grace":5}}}`), 0o644))

	exp, err := LoadExperimental(t.Context(), dir)
	require.NoError(t, err)
	require.NotNil(t, exp)
	require.True(t, *exp.ClientServer)
	require.Equal(t, 5, *exp.ServerDetachGrace)
}

func TestDelegationTreeFlagDefaultAndRoundTrip(t *testing.T) {
	var unset ExperimentalOptions
	require.False(t, unset.GetDelegationTree())

	var nilOpts *ExperimentalOptions
	require.False(t, nilOpts.GetDelegationTree())

	on := true
	opts := ExperimentalOptions{DelegationTree: &on}
	require.True(t, opts.GetDelegationTree())

	data, err := json.Marshal(opts)
	require.NoError(t, err)
	var roundTripped ExperimentalOptions
	require.NoError(t, json.Unmarshal(data, &roundTripped))
	require.True(t, roundTripped.GetDelegationTree())

	dir := t.TempDir()
	t.Setenv("CRUSH_GLOBAL_CONFIG", t.TempDir())
	t.Setenv("CRUSH_GLOBAL_DATA", t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(dir, "crush.json"),
		[]byte(`{"options":{"experimental":{"delegation_tree":true}}}`), 0o644))

	exp, err := LoadExperimental(t.Context(), dir)
	require.NoError(t, err)
	require.True(t, exp.GetDelegationTree())
}
