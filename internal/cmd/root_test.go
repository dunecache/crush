package cmd

import (
	"bytes"
	"os"
	"testing"

	"github.com/charmbracelet/crush/internal/config"
	"github.com/charmbracelet/crush/internal/proto"
	"github.com/stretchr/testify/require"
)

// TestSupervisorConfigFileMode pins the step-1b cutover switch:
// CRUSH_SUPERVISOR_CONFIG_FILE uses strconv.ParseBool semantics on
// both sides (Go gate here, Rust loader in the supervisor), and
// the default — unset, empty, or unparseable — is now file mode;
// only an explicit false restores snapshot mode.
func TestSupervisorConfigFileMode(t *testing.T) {
	// Not parallel: it sets the env var the helper reads.
	for _, tt := range []struct {
		value string
		want  bool
	}{
		{"", true},
		{"0", false},
		{"false", false},
		{"False", false},
		{"FALSE", false},
		{"f", false},
		{"F", false},
		{"bogus", true},
		{"1", true},
		{"true", true},
		{"True", true},
		{"TRUE", true},
		{"t", true},
		{"T", true},
	} {
		t.Setenv("CRUSH_SUPERVISOR_CONFIG_FILE", tt.value)
		require.Equal(t, tt.want, supervisorConfigFileMode(), "value %q", tt.value)
	}

	// Unset entirely defaults to file mode.
	if old, ok := os.LookupEnv("CRUSH_SUPERVISOR_CONFIG_FILE"); ok {
		t.Cleanup(func() { os.Setenv("CRUSH_SUPERVISOR_CONFIG_FILE", old) })
	}
	os.Unsetenv("CRUSH_SUPERVISOR_CONFIG_FILE")
	defer os.Unsetenv("CRUSH_SUPERVISOR_CONFIG_FILE")
	require.True(t, supervisorConfigFileMode(), "unset must default to file mode")
}

func TestHasTerminal(t *testing.T) {
	t.Parallel()

	const stdin, stdout uintptr = 0, 1
	tests := []struct {
		name      string
		terminals map[uintptr]bool
		want      bool
	}{
		{"both terminals", map[uintptr]bool{stdin: true, stdout: true}, true},
		{"piped stdin", map[uintptr]bool{stdout: true}, true},
		{"redirected stdout", map[uintptr]bool{stdin: true}, true},
		{"no terminal", map[uintptr]bool{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			isTerminal := func(fd uintptr) bool { return tt.terminals[fd] }
			require.Equal(t, tt.want, hasTerminal(isTerminal, stdin, stdout))
		})
	}
}

// TestWarnPermissionMode covers the permission mode warnings in client/server
// mode, where a project the server already has open keeps its mode: -yy must
// not claim sysadmin mode it did not get, and a project an earlier client
// left in sysadmin mode must not run that way without a word.
func TestWarnPermissionMode(t *testing.T) {
	t.Parallel()

	const (
		normal   = proto.WorkspacePermissionModeNormal
		yolo     = proto.WorkspacePermissionModeYolo
		sysadmin = proto.WorkspacePermissionModeSysadmin
	)
	tests := []struct {
		name              string
		requested, actual proto.WorkspacePermissionMode
		wantKept          bool
		wantSysadmin      bool
	}{
		{"normal", normal, normal, false, false},
		{"sysadmin granted", sysadmin, sysadmin, false, true},
		{"sysadmin left by another client", normal, sysadmin, true, true},
		{"sysadmin asked of a normal project", sysadmin, normal, true, false},
		{"yolo asked of a normal project", yolo, normal, true, false},
		{"server too old to report the mode", sysadmin, "", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			warnPermissionMode(&out, tt.requested, tt.actual)
			require.Equal(t, tt.wantKept, bytes.Contains(out.Bytes(), []byte("already open on the server")), out.String())
			require.Equal(t, tt.wantSysadmin, bytes.Contains(out.Bytes(), []byte(sysadminModeWarning)), out.String())
		})
	}
}

// TestShouldEnableMetrics_NilConfigHonorsEnvOptOuts guards the env
// opt-outs applying before the nil-config branch: a nil config must
// not re-enable metrics the user explicitly disabled.
func TestShouldEnableMetrics_NilConfigHonorsEnvOptOuts(t *testing.T) {
	// Not parallel: it sets env vars the helper reads.
	t.Setenv("CRUSH_DISABLE_METRICS", "")
	t.Setenv("DO_NOT_TRACK", "")
	require.True(t, shouldEnableMetrics(nil), "no opt-out means metrics on")

	t.Setenv("CRUSH_DISABLE_METRICS", "1")
	require.False(t, shouldEnableMetrics(nil), "CRUSH_DISABLE_METRICS disables with nil config")
	t.Setenv("CRUSH_DISABLE_METRICS", "")

	t.Setenv("DO_NOT_TRACK", "true")
	require.False(t, shouldEnableMetrics(nil), "DO_NOT_TRACK disables with nil config")
	t.Setenv("DO_NOT_TRACK", "")

	require.False(t, shouldEnableMetrics(&config.Config{Options: &config.Options{DisableMetrics: true}}),
		"config opt-out still applies")
	require.True(t, shouldEnableMetrics(&config.Config{}), "nil Options must not panic")
}
