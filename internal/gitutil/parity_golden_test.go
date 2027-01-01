package gitutil

// Differential parity fixture for the Rust supervisor's `git` port.
//
// `ValidBranchName` and `DefaultWorktreeDir` are pure functions that the
// supervisor re-implemented (`supervisor/src/git.rs`). This test pins
// their Go behaviour into `supervisor/tests/fixtures/parity/
// gitutil_rules.golden.json`; `supervisor/tests/parity_git.rs` asserts
// the Rust port produces the same values. Both tests always run, so a
// change on either side fails until the golden is updated on purpose.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type parityName struct {
	Name  string `json:"name"`
	Valid bool   `json:"valid"`
}

type parityDir struct {
	Root string `json:"root"`
	Dir  string `json:"dir"`
}

type parityGitCanon struct {
	ValidBranchNames   []parityName `json:"valid_branch_names"`
	DefaultWorktreeDir []parityDir  `json:"default_worktree_dir"`
}

// parityBranchNames spans every rule in the validator: empty, length,
// leading dash, trailing slash/dot, "..", each rejected character, empty
// path segments, dot-segments, ".lock" segments, control characters and
// names that must stay valid (Unicode, slashes, digits, dots inside).
func parityBranchNames() []string {
	return []string{
		"main",
		"feature/x",
		"topic-1",
		"release-1.2.3",
		"feat/ümlaut/x",
		"a.b",
		"",
		"-dash",
		"trailing/",
		"trailing.",
		"a..b",
		"a b",
		"a~b",
		"a^b",
		"a:b",
		"a?b",
		"a*b",
		"a[b",
		"a\\b",
		".hidden",
		"dir/.hidden",
		"x.lock",
		"dir/x.lock",
		"double//slash",
		"tab\there",
		strings.Repeat("a", 128),
		strings.Repeat("a", 129),
	}
}

func TestParityGitutilCanonical(t *testing.T) {
	t.Parallel()

	canon := parityGitCanon{}
	for _, name := range parityBranchNames() {
		canon.ValidBranchNames = append(canon.ValidBranchNames, parityName{
			Name:  name,
			Valid: ValidBranchName(name),
		})
	}
	// Roots are the cleaned repository roots callers actually supply
	// (`git rev-parse --show-toplevel`). Runnable input only: Go's
	// `filepath.Join` also cleans an unclean root such as `//repo/x`,
	// while the Rust port's `Path::join` does not — a difference that
	// cannot be observed through the API (recorded in the migration
	// ledger rather than pinned here, so this fixture stays meaningful).
	// The derived directory is rendered POSIX-style on every platform
	// (`filepath.ToSlash`): the fixture pins the *rule* — the root's
	// parent plus a `-worktrees` sibling — not the separator the host
	// happens to use, so one golden serves all three CI platforms. The
	// Rust test applies the identical rendering.
	for _, root := range []string{
		"/repo/project",
		"/project",
		"/repo/nested/name",
	} {
		canon.DefaultWorktreeDir = append(canon.DefaultWorktreeDir, parityDir{
			Root: root,
			Dir:  filepath.ToSlash(DefaultWorktreeDir(root)),
		})
	}

	got, err := json.MarshalIndent(canon, "", "  ")
	if err != nil {
		t.Fatalf("marshal canon: %v", err)
	}
	got = append(got, '\n')

	goldenPath := filepath.Join("..", "..", "supervisor", "tests", "fixtures", "parity", "gitutil_rules.golden.json")
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden %s: %v", goldenPath, err)
	}
	if string(got) != string(want) {
		t.Fatalf("Go gitutil rules drifted from the parity golden.\n"+
			"--- Go now produces (replace %s with this) ---\n%s", goldenPath, got)
	}
}
