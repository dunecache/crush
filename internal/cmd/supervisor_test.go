package cmd

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// writeFakeSupervisor drops an executable stub at dir/crush-supervisor.
func writeFakeSupervisor(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, supervisorBinaryName)
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\n"), 0o755))
	return path
}

// TestServerSpawnTarget_DefaultIsRust guards the P5 default flip: with
// no CRUSH_SUPERVISOR selection the spawn targets the Rust supervisor
// sibling on non-Windows. Windows keeps the Go spawn unchanged.
func TestServerSpawnTarget_DefaultIsRust(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Setenv(supervisorEnv, "")

		exe, prefix, err := serverSpawnTarget("crush")
		require.NoError(t, err)
		require.Equal(t, "crush", exe)
		require.Equal(t, []string{"server"}, prefix)
		return
	}
	// Not parallel: it sets env vars the resolver reads.
	dir := t.TempDir()
	sibling := writeFakeSupervisor(t, dir)
	t.Setenv(supervisorEnv, "")
	t.Setenv(supervisorBinEnv, "")

	exe, prefix, err := serverSpawnTarget(filepath.Join(dir, "crush"))
	require.NoError(t, err)
	require.Equal(t, sibling, exe)
	require.Empty(t, prefix, "the default spawn must exec the Rust supervisor")
}

// TestSupervisorMode_UnsetDefaultsRust guards the mode resolver itself:
// unset selects rust off Windows, and the explicit go opt-out still
// selects the Go server.
func TestSupervisorMode_UnsetDefaultsRust(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the Rust default does not apply on Windows")
	}
	// Not parallel: it sets env vars the resolver reads.
	t.Setenv(supervisorEnv, "")
	mode, err := supervisorMode()
	require.NoError(t, err)
	require.Equal(t, "rust", mode)

	t.Setenv(supervisorEnv, "go")
	mode, err = supervisorMode()
	require.NoError(t, err)
	require.Equal(t, "go", mode)
}

// TestServerSpawnTarget_GoExplicit is the same guard for the explicit
// go value.
func TestServerSpawnTarget_GoExplicit(t *testing.T) {
	t.Setenv(supervisorEnv, "go")

	exe, prefix, err := serverSpawnTarget("crush")
	require.NoError(t, err)
	require.Equal(t, "crush", exe)
	require.Equal(t, []string{"server"}, prefix)
}

// TestServerSpawnTarget_RustEnvBin covers CRUSH_SUPERVISOR_BIN: the
// spawn execs that binary with no `server` prefix, matching the Rust
// CLI which takes the server flags directly.
func TestServerSpawnTarget_RustEnvBin(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it sets env vars the resolver reads.
	bin := filepath.Join(t.TempDir(), "fake-supervisor")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\n"), 0o755))
	t.Setenv(supervisorEnv, "rust")
	t.Setenv(supervisorBinEnv, bin)

	exe, prefix, err := serverSpawnTarget("crush")
	require.NoError(t, err)
	require.Equal(t, bin, exe)
	require.Empty(t, prefix, "the supervisor takes server flags directly, no subcommand")
}

// TestServerSpawnTarget_RustSibling covers the fallback when the bin
// override is unset: a crush-supervisor sibling of the crush binary.
func TestServerSpawnTarget_RustSibling(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it sets env vars the resolver reads.
	dir := t.TempDir()
	sibling := writeFakeSupervisor(t, dir)
	t.Setenv(supervisorEnv, "rust")
	t.Setenv(supervisorBinEnv, "")

	exe, prefix, err := serverSpawnTarget(filepath.Join(dir, "crush"))
	require.NoError(t, err)
	require.Equal(t, sibling, exe)
	require.Empty(t, prefix)
}

// TestServerSpawnTarget_RustMissing tells the user to build or install
// the supervisor instead of silently falling back to Go.
func TestServerSpawnTarget_RustMissing(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it sets env vars the resolver reads.
	t.Setenv(supervisorEnv, "rust")
	t.Setenv(supervisorBinEnv, "")

	_, _, err := serverSpawnTarget(filepath.Join(t.TempDir(), "crush"))
	require.ErrorContains(t, err, supervisorBinaryName)
	require.ErrorContains(t, err, supervisorBinEnv)
	require.ErrorContains(t, err, "CRUSH_SUPERVISOR=go")
}

// TestServerSpawnTarget_RustBinMissing reports an unusable override
// rather than exec-ing a path that does not exist.
func TestServerSpawnTarget_RustBinMissing(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it sets env vars the resolver reads.
	t.Setenv(supervisorEnv, "rust")
	t.Setenv(supervisorBinEnv, filepath.Join(t.TempDir(), "nope"))

	_, _, err := serverSpawnTarget("crush")
	require.ErrorContains(t, err, supervisorBinEnv)
}

// TestResolveSupervisorBinary_RelativeEnvBinAbsolutized guards the
// detached-spawn dir change: a relative CRUSH_SUPERVISOR_BIN must be
// resolved against this process's cwd at resolve time, not against
// the spawned server's directory.
func TestResolveSupervisorBinary_RelativeEnvBinAbsolutized(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it chdirs and sets env vars the resolver reads.
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "fake-supervisor"), []byte("#!/bin/sh\n"), 0o755))
	t.Chdir(dir)
	t.Setenv(supervisorEnv, "rust")
	t.Setenv(supervisorBinEnv, "./fake-supervisor")

	want, err := filepath.Abs("./fake-supervisor")
	require.NoError(t, err)
	got, err := resolveSupervisorBinary("crush")
	require.NoError(t, err)
	require.True(t, filepath.IsAbs(got), "resolved bin must be absolute: %s", got)
	require.Equal(t, want, got)
}

// TestServerSpawnTarget_InvalidValue guards misconfiguration: an
// unknown CRUSH_SUPERVISOR value is an error, not a silent Go spawn.
func TestServerSpawnTarget_InvalidValue(t *testing.T) {
	// Not parallel: it sets env vars the resolver reads.
	t.Setenv(supervisorEnv, "bogus")

	_, _, err := serverSpawnTarget("crush")
	require.ErrorContains(t, err, supervisorEnv)
}

// TestResolveSupervisorMode_WindowsIgnoresRust guards the Windows
// rule: rust is ignored (go mode) with a warning flagged for the
// caller, on every platform the pure function can be exercised.
func TestResolveSupervisorMode_WindowsIgnoresRust(t *testing.T) {
	t.Parallel()

	mode, warn, err := resolveSupervisorMode("windows", "rust")
	require.NoError(t, err)
	require.Equal(t, "go", mode)
	require.True(t, warn, "the caller must slog.Warn about ignoring rust on Windows")

	mode, warn, err = resolveSupervisorMode("linux", "rust")
	require.NoError(t, err)
	require.Equal(t, "rust", mode)
	require.False(t, warn)

	// The P5 flip: unset defaults to rust off Windows, while the
	// explicit go opt-out is preserved.
	mode, warn, err = resolveSupervisorMode("darwin", "")
	require.NoError(t, err)
	require.Equal(t, "rust", mode)
	require.False(t, warn)

	mode, warn, err = resolveSupervisorMode("linux", "")
	require.NoError(t, err)
	require.Equal(t, "rust", mode)
	require.False(t, warn)

	mode, warn, err = resolveSupervisorMode("linux", "go")
	require.NoError(t, err)
	require.Equal(t, "go", mode)
	require.False(t, warn)

	// Windows stays on the Go server, silently for the unset default
	// and with a warning only for an explicit rust selection.
	mode, warn, err = resolveSupervisorMode("windows", "")
	require.NoError(t, err)
	require.Equal(t, "go", mode)
	require.False(t, warn)

	mode, warn, err = resolveSupervisorMode("windows", "go")
	require.NoError(t, err)
	require.Equal(t, "go", mode)
	require.False(t, warn)

	_, _, err = resolveSupervisorMode("linux", "bogus")
	require.ErrorContains(t, err, supervisorEnv)
}

// serverFlagCmd builds a `crush server`-shaped command with the
// flags supervisorExecArgs reads, so the pure argv builder can be
// exercised without the exec path.
func serverFlagCmd(t *testing.T) *cobra.Command {
	t.Helper()
	cmd := &cobra.Command{Use: "server"}
	cmd.Flags().String("host", "", "")
	cmd.Flags().String("data-dir", "", "")
	cmd.Flags().Bool("debug", false, "")
	return cmd
}

func setServerFlag(t *testing.T, cmd *cobra.Command, name, value string) {
	t.Helper()
	require.NoError(t, cmd.Flags().Set(name, value))
}

// TestSupervisorExecArgs_ForwardsSetFlags guards the flag forwarding
// maybeExecSupervisor performs before exec: only flags the user
// actually set reach the supervisor, in host, data-dir, debug order.
func TestSupervisorExecArgs_ForwardsSetFlags(t *testing.T) {
	t.Parallel()

	cmd := serverFlagCmd(t)
	setServerFlag(t, cmd, "host", "tcp://127.0.0.1:9")
	setServerFlag(t, cmd, "data-dir", "/tmp/data")
	setServerFlag(t, cmd, "debug", "true")

	require.Equal(t, []string{
		"/bin/crush-supervisor",
		"--host", "tcp://127.0.0.1:9",
		"--data-dir", "/tmp/data",
		"--debug",
	}, supervisorExecArgs(cmd, "/bin/crush-supervisor"))
}

// TestSupervisorExecArgs_OmitsUnsetFlags guards the defaults: an
// untouched `crush server` forwards nothing, so the supervisor's
// own host/data-dir defaults (which mirror Go's) apply.
func TestSupervisorExecArgs_OmitsUnsetFlags(t *testing.T) {
	t.Parallel()

	cmd := serverFlagCmd(t)
	require.Equal(t, []string{"/bin/crush-supervisor"},
		supervisorExecArgs(cmd, "/bin/crush-supervisor"))
}

// TestSupervisorExecArgs_OmitsExplicitDefaults guards the edge where
// the user sets a flag to its default/zero value: --host to the empty
// default is still a change and must forward, while an empty
// --data-dir and a false --debug forward nothing.
func TestSupervisorExecArgs_OmitsExplicitDefaults(t *testing.T) {
	t.Parallel()

	cmd := serverFlagCmd(t)
	setServerFlag(t, cmd, "host", "")
	setServerFlag(t, cmd, "data-dir", "")
	setServerFlag(t, cmd, "debug", "false")

	require.Equal(t, []string{
		"/bin/crush-supervisor",
		"--host", "",
	}, supervisorExecArgs(cmd, "/bin/crush-supervisor"))
}

// stubSupervisorEmbed swaps the embedded-supervisor seam for a test
// and restores the real functions afterwards. It returns a counter
// of Extract calls.
func stubSupervisorEmbed(t *testing.T, available bool, extracted string, extractErr error) *int {
	t.Helper()
	origAvailable, origExtract := supervisorEmbedAvailable, supervisorEmbedExtract
	t.Cleanup(func() {
		supervisorEmbedAvailable, supervisorEmbedExtract = origAvailable, origExtract
	})
	calls := new(int)
	supervisorEmbedAvailable = func() bool { return available }
	supervisorEmbedExtract = func() (string, error) {
		*calls++
		return extracted, extractErr
	}
	return calls
}

// TestResolveSupervisorBinary_EnvBeatsEmbed guards the resolution
// order: CRUSH_SUPERVISOR_BIN wins over the embedded supervisor,
// which is not even consulted.
func TestResolveSupervisorBinary_EnvBeatsEmbed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it sets env vars and swaps the embed seam.
	bin := filepath.Join(t.TempDir(), "fake-supervisor")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\n"), 0o755))
	embedded := filepath.Join(t.TempDir(), "embedded", supervisorBinaryName)
	calls := stubSupervisorEmbed(t, true, embedded, nil)
	t.Setenv(supervisorBinEnv, bin)

	got, err := resolveSupervisorBinary(filepath.Join(t.TempDir(), "crush"))
	require.NoError(t, err)
	require.Equal(t, bin, got)
	require.Zero(t, *calls, "env override must short-circuit embed extraction")
}

// TestResolveSupervisorBinary_EmbedBeatsSibling guards the order:
// with no env override, the embedded supervisor wins over a sibling
// crush-supervisor next to the crush executable.
func TestResolveSupervisorBinary_EmbedBeatsSibling(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it sets env vars and swaps the embed seam.
	dir := t.TempDir()
	writeFakeSupervisor(t, dir)
	embedded := filepath.Join(t.TempDir(), "embedded", supervisorBinaryName)
	calls := stubSupervisorEmbed(t, true, embedded, nil)
	t.Setenv(supervisorBinEnv, "")

	got, err := resolveSupervisorBinary(filepath.Join(dir, "crush"))
	require.NoError(t, err)
	require.Equal(t, embedded, got)
	require.Equal(t, 1, *calls)
}

// TestResolveSupervisorBinary_EmbedFailureFallsBackToSibling guards
// the fallthrough: a failed embed extraction must not hard-fail
// spawn when a sibling supervisor exists.
func TestResolveSupervisorBinary_EmbedFailureFallsBackToSibling(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it sets env vars and swaps the embed seam.
	dir := t.TempDir()
	sibling := writeFakeSupervisor(t, dir)
	stubSupervisorEmbed(t, true, "", errors.New("cache unwritable"))
	t.Setenv(supervisorBinEnv, "")

	got, err := resolveSupervisorBinary(filepath.Join(dir, "crush"))
	require.NoError(t, err)
	require.Equal(t, sibling, got)
}

// TestResolveSupervisorBinary_AggregatesTriedPaths guards the
// not-found error: it names the sibling tried, the embed failure,
// the env override, and keeps the CRUSH_SUPERVISOR=go hint verbatim.
func TestResolveSupervisorBinary_AggregatesTriedPaths(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it sets env vars and swaps the embed seam.
	dir := t.TempDir()
	stubSupervisorEmbed(t, true, "", errors.New("cache unwritable"))
	t.Setenv(supervisorBinEnv, "")

	_, err := resolveSupervisorBinary(filepath.Join(dir, "crush"))
	require.Error(t, err)
	require.ErrorContains(t, err, filepath.Join(dir, supervisorBinaryName))
	require.ErrorContains(t, err, "cache unwritable")
	require.ErrorContains(t, err, supervisorBinEnv)
	require.ErrorContains(t, err, "CRUSH_SUPERVISOR=go")
}

// TestResolveSupervisorBinary_UnavailableEmbedUsesSibling guards the
// stub-build contract: when no embed is available, extraction is
// never attempted and the sibling wins exactly as before.
func TestResolveSupervisorBinary_UnavailableEmbedUsesSibling(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("rust is ignored on Windows")
	}
	// Not parallel: it sets env vars and swaps the embed seam.
	dir := t.TempDir()
	sibling := writeFakeSupervisor(t, dir)
	calls := stubSupervisorEmbed(t, false, "", errors.New("must not be called"))
	t.Setenv(supervisorBinEnv, "")

	got, err := resolveSupervisorBinary(filepath.Join(dir, "crush"))
	require.NoError(t, err)
	require.Equal(t, sibling, got)
	require.Zero(t, *calls)
}
