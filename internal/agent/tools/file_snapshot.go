package tools

import (
	"crypto/sha256"
	"fmt"
	"os"
)

// fileSnapshot captures a file's content hash at read time so a later
// write can detect concurrent modification during the permission prompt
// (#57). Content comparison, not mtime, so same-second edits count.
type fileSnapshot struct {
	hash    [sha256.Size]byte
	exists  bool
	content string
}

// snapshotFile reads path and records its content hash.
func snapshotFile(path string) (fileSnapshot, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return fileSnapshot{}, nil
		}
		return fileSnapshot{}, err
	}
	return fileSnapshot{hash: sha256.Sum256(data), exists: true, content: string(data)}, nil
}

// changedSince reports whether path's current content differs from the
// snapshot. A missing file that existed, or a new file when none
// existed, counts as changed.
func (s fileSnapshot) changedSince(path string) (bool, error) {
	current, err := snapshotFile(path)
	if err != nil {
		return false, err
	}
	if current.exists != s.exists {
		return true, nil
	}
	if !s.exists {
		return false, nil
	}
	return current.hash != s.hash, nil
}

// staleWriteError builds the abort message when a file changed between
// the pre-prompt check and the write.
func staleWriteError(path string) error {
	return fmt.Errorf("file %s has been modified since it was last read; read it again before modifying it", path)
}
