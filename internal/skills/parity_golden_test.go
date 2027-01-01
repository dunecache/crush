package skills

// Differential parity fixture for the Rust supervisor's `skills` port.
//
// This test is the Go half of a two-sided contract: it computes a
// canonical description of skill discovery over the committed fixture
// tree `supervisor/tests/fixtures/parity/skills` and asserts it equals
// the committed golden file. `supervisor/tests/parity_skills.rs`
// computes the same description from the Rust port over the same tree
// and asserts it equals the same file. Both tests always run, so
// neither side can drift without a failure: Go's output and Rust's
// output are pinned to one artifact.
//
// Absolute fixture paths are the only normalized value (the checkout
// location differs per machine); the fixture root becomes `<root>`.
// Everything else — ordering, dedup, labels, sources, error states and
// error text — is compared verbatim.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

type parityState struct {
	Name  string `json:"name"`
	Path  string `json:"path"`
	State int    `json:"state"`
	Error string `json:"error"`
}

type paritySkill struct {
	Name          string `json:"name"`
	Description   string `json:"description"`
	Path          string `json:"path"`
	SkillFilePath string `json:"skill_file_path"`
	Builtin       bool   `json:"builtin"`
}

type parityEntry struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Description   string `json:"description"`
	Label         string `json:"label"`
	Source        string `json:"source"`
	UserInvocable bool   `json:"user_invocable"`
}

// parityCanon is the comparable projection of one discovery run.
//
// States are emitted sorted by their normalized path and accompanied by
// `states_sorted_ascending`, rather than compared in their native order:
// the implementation orders states by the lowercased *raw* path, and
// builtins (`crush://...`) sort against discovered skills (`<absolute
// path>`) by that prefix. A POSIX root begins with `/`, which sorts
// before `c`; a Windows drive letter begins with a letter, which sorts
// after it. The permutation is therefore host-dependent while the rule
// is not, so the fixture pins the rule.
type parityCanon struct {
	ResolvedPaths         []string      `json:"resolved_paths"`
	States                []parityState `json:"states"`
	StatesSortedAscending bool          `json:"states_sorted_ascending"`
	All                   []paritySkill `json:"all"`
	Active                []string      `json:"active"`
	Catalog               []parityEntry `json:"catalog"`
}

// normalize replaces the absolute fixture root with `<root>` so the
// golden file is checkout-independent. Virtual builtin paths keep their
// `crush://` spelling untouched.
func parityNormalize(root, path string) string {
	if path == "" {
		return ""
	}
	if strings.HasPrefix(path, BuiltinPrefix) {
		return filepath.ToSlash(path)
	}
	slashed := filepath.ToSlash(path)
	rootSlash := filepath.ToSlash(root)
	if slashed == rootSlash {
		return "<root>"
	}
	if rest, ok := strings.CutPrefix(slashed, rootSlash+"/"); ok {
		return "<root>/" + rest
	}
	return slashed
}

func TestParitySkillsCanonical(t *testing.T) {
	t.Parallel()

	root, err := filepath.Abs(filepath.Join("..", "..", "supervisor", "tests", "fixtures", "parity", "skills"))
	if err != nil {
		t.Fatalf("resolve fixture root: %v", err)
	}

	cfg := DiscoveryConfig{
		SkillsPaths: []string{
			filepath.Join(root, "user"),
			filepath.Join(root, "project", "skills"),
		},
		DisabledSkills: []string{"beta"},
		WorkingDir:     filepath.Join(root, "project"),
	}
	allSkills, activeSkills, states := DiscoverFromConfig(cfg)
	statesAscending := sort.SliceIsSorted(states, func(i, j int) bool {
		return strings.ToLower(states[i].Path) < strings.ToLower(states[j].Path)
	})
	paths := cfg.ResolvePaths()
	entries := Catalog(activeSkills, paths, cfg.WorkingDir)

	canon := parityCanon{
		StatesSortedAscending: statesAscending,
		ResolvedPaths:         make([]string, 0, len(paths)),
		States:                make([]parityState, 0, len(states)),
		All:                   make([]paritySkill, 0, len(allSkills)),
		Active:                make([]string, 0, len(activeSkills)),
		Catalog:               make([]parityEntry, 0, len(entries)),
	}
	for _, p := range paths {
		canon.ResolvedPaths = append(canon.ResolvedPaths, parityNormalize(root, p))
	}
	for _, state := range states {
		errText := ""
		if state.Err != nil {
			errText = state.Err.Error()
		}
		canon.States = append(canon.States, parityState{
			Name:  state.Name,
			Path:  parityNormalize(root, state.Path),
			State: int(state.State),
			Error: errText,
		})
	}
	for _, skill := range allSkills {
		canon.All = append(canon.All, paritySkill{
			Name:          skill.Name,
			Description:   skill.Description,
			Path:          parityNormalize(root, skill.Path),
			SkillFilePath: parityNormalize(root, skill.SkillFilePath),
			Builtin:       skill.Builtin,
		})
	}
	for _, skill := range activeSkills {
		canon.Active = append(canon.Active, skill.Name)
	}
	for _, entry := range entries {
		canon.Catalog = append(canon.Catalog, parityEntry{
			ID:            parityNormalize(root, entry.ID),
			Name:          entry.Name,
			Description:   entry.Description,
			Label:         entry.Label,
			Source:        string(entry.Source),
			UserInvocable: entry.UserInvocable,
		})
	}

	// Emitted in normalized-path order so one golden serves every host.
	sort.Slice(canon.States, func(i, j int) bool { return canon.States[i].Path < canon.States[j].Path })

	got, err := json.MarshalIndent(canon, "", "  ")
	if err != nil {
		t.Fatalf("marshal canon: %v", err)
	}
	got = append(got, '\n')

	goldenPath := filepath.Join("..", "..", "supervisor", "tests", "fixtures", "parity", "skills_catalog.golden.json")
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden %s (the Rust test reads the same file): %v", goldenPath, err)
	}
	if string(got) != string(want) {
		t.Fatalf("Go skill discovery drifted from the parity golden.\n"+
			"--- Go now produces (replace %s with this) ---\n%s", goldenPath, got)
	}
}
