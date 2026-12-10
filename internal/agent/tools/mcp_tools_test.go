package tools

import (
	"context"
	"testing"

	"charm.land/fantasy"
	"github.com/charmbracelet/crush/internal/permission"
	"github.com/charmbracelet/crush/internal/permission/testutil"
	"github.com/charmbracelet/crush/internal/pubsub"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
)

type denyMCPToolPermissions struct {
	testutil.MockPermissionService
	requests []permission.CreatePermissionRequest
}

func (m *denyMCPToolPermissions) Request(_ context.Context, req permission.CreatePermissionRequest) (bool, error) {
	m.requests = append(m.requests, req)
	return false, nil
}

func newMCPTToolForTest(perms permission.Service, server, toolName string) *Tool {
	return &Tool{
		mcpName:     server,
		tool:        &mcpsdk.Tool{Name: toolName, Description: "test tool"},
		permissions: perms,
		workingDir:  "/tmp",
	}
}

// TestDockerMCPMutatingToolsRequirePermission verifies that Docker MCP
// catalog-mutating tools no longer skip the permission prompt, while the
// read-only discovery tool keeps its exemption (#55).
func TestDockerMCPMutatingToolsRequirePermission(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), SessionIDContextKey, "test-session")

	for _, toolName := range []string{"mcp-add", "mcp-remove", "mcp-config-set", "code-mode"} {
		t.Run(toolName, func(t *testing.T) {
			t.Parallel()

			perms := &denyMCPToolPermissions{
				MockPermissionService: testutil.MockPermissionService{Broker: pubsub.NewBroker[permission.PermissionRequest]()},
			}
			tool := newMCPTToolForTest(perms, "docker", toolName)
			resp, err := tool.Run(ctx, fantasy.ToolCall{
				ID:    "test-call",
				Name:  tool.Name(),
				Input: `{}`,
			})
			require.NoError(t, err)
			require.Len(t, perms.requests, 1, "mutating Docker tool must request permission")
			require.True(t, resp.IsError)
		})
	}

	t.Run("mcp-find stays exempt", func(t *testing.T) {
		t.Parallel()

		perms := &denyMCPToolPermissions{
			MockPermissionService: testutil.MockPermissionService{Broker: pubsub.NewBroker[permission.PermissionRequest]()},
		}
		tool := newMCPTToolForTest(perms, "docker", "mcp-find")
		// mcp-find skips permission and proceeds to RunTool, which
		// panics on the nil cfg in this unit test; recover and assert
		// only that no permission was requested before that point.
		func() {
			defer func() { _ = recover() }()
			_, _ = tool.Run(ctx, fantasy.ToolCall{
				ID:    "test-call",
				Name:  tool.Name(),
				Input: `{}`,
			})
		}()
		require.Empty(t, perms.requests, "read-only discovery tool must not prompt")
	})
}
