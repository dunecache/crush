package tools

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/charmbracelet/crush/internal/filepathext"
	"github.com/charmbracelet/crush/internal/permission"
)

// isOutsideWorkingDir reports whether absPath lies outside workingDir.
// Both paths are absolute. When absPath exists, symlink-resolved paths
// are compared so a link inside the working directory pointing outside
// it does not bypass the outside-workdir permission prompt; nonexistent
// paths fall back to the lexical comparison (callers read nothing for
// them). The ".." test matches a whole path segment, not a leading
// ".." in a filename.
func isOutsideWorkingDir(workingDir, absPath string) bool {
	checkDir, checkPath := workingDir, absPath
	if resolved, err := filepath.EvalSymlinks(absPath); err == nil {
		checkPath = resolved
		if resolvedDir, err := filepath.EvalSymlinks(workingDir); err == nil {
			checkDir = resolvedDir
		}
	}
	relPath, err := filepath.Rel(checkDir, checkPath)
	if err != nil {
		return true
	}
	return relPath == ".." || strings.HasPrefix(relPath, ".."+string(filepath.Separator))
}

// requestOutsidePermission resolves rawPath against workingDir and, when
// the result is outside workingDir, asks permissions for access. It
// returns the absolute path, whether the caller may proceed, and any
// error (including missing session). Fail-closed when permissions is nil.
func requestOutsidePermission(
	ctx context.Context,
	permissions permission.Service,
	workingDir, rawPath, toolName, callID string,
	params any,
) (string, bool, error) {
	absPath, err := filepath.Abs(filepathext.SmartJoin(workingDir, rawPath))
	if err != nil {
		return "", false, fmt.Errorf("error resolving %s path: %w", toolName, err)
	}
	absWorkingDir, err := filepath.Abs(workingDir)
	if err != nil {
		return "", false, fmt.Errorf("error resolving working directory: %w", err)
	}
	if !isOutsideWorkingDir(absWorkingDir, absPath) {
		return absPath, true, nil
	}

	sessionID := GetSessionFromContext(ctx)
	if sessionID == "" {
		return "", false, fmt.Errorf("session ID is required for accessing paths outside working directory")
	}
	if permissions == nil {
		return absPath, false, nil
	}

	granted, err := permissions.Request(ctx, permission.CreatePermissionRequest{
		SessionID:   sessionID,
		Path:        absPath,
		ToolCallID:  callID,
		ToolName:    toolName,
		Action:      toolName,
		Description: fmt.Sprintf("%s outside working directory: %s", toolName, absPath),
		Params:      params,
	})
	if err != nil {
		return "", false, err
	}
	return absPath, granted, nil
}
