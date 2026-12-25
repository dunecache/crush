//go:build embedsupervisor && linux && arm64

package supervisorbin

import _ "embed"

//go:embed crush-supervisor_linux_arm64
var embeddedSupervisorBytes []byte

func embeddedBytes() []byte {
	return embeddedSupervisorBytes
}

func embeddedAvailable() bool {
	return len(embeddedSupervisorBytes) > 0
}
