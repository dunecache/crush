//go:build !embedsupervisor || !linux || !(amd64 || arm64)

package supervisorbin

// Stub build: no supervisor binary is embedded for this build or
// platform, so Available reports false and callers fall back to
// sibling discovery.
func embeddedBytes() []byte {
	return nil
}

func embeddedAvailable() bool {
	return false
}
