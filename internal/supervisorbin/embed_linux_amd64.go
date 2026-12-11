//go:build embedsupervisor && linux && amd64

package supervisorbin

import _ "embed"

//go:embed crush-supervisor_linux_amd64
var embeddedSupervisorBytes []byte

func embeddedBytes() []byte {
	return embeddedSupervisorBytes
}

func embeddedAvailable() bool {
	return len(embeddedSupervisorBytes) > 0
}
