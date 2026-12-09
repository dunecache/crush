package sessionnav

import (
	"testing"

	"github.com/charmbracelet/crush/internal/session"
	"github.com/stretchr/testify/require"
)

// testEpoch is a fixed CreatedAt base so the tests never read the clock.
const testEpoch int64 = 1_700_000_000

func TestBuildLinksParentsAndHidesInternalSessions(t *testing.T) {
	t.Parallel()
	parent := session.Session{
		ID:        "p",
		Title:     "Parent",
		CreatedAt: testEpoch,
	}
	hidden := session.Session{
		ID:              "title-p",
		ParentSessionID: "p",
		Title:           "Generate a title",
		CreatedAt:       testEpoch + 1,
	}
	child := session.Session{
		ID:              "a",
		ParentSessionID: "p",
		Title:           "A",
		CreatedAt:       testEpoch + 2,
	}
	f := Build([]session.Session{parent, hidden, child})
	require.Len(t, f.Roots, 1)
	require.Equal(t, "p", f.Roots[0].ID)
	require.Equal(t, []string{"a"}, f.Roots[0].Children)
	require.True(t, f.ByID["title-p"].Hidden)
	require.Equal(t, "p", f.ByID["a"].Parent)
	require.Equal(t, 1, f.ByID["a"].Depth)
	require.Equal(t, []string{"p", "a"}, f.Path("a"))
}

func TestSiblingShiftSkipsHidden(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "a", ParentSessionID: "p", CreatedAt: testEpoch + 1},
		{ID: "title-p", ParentSessionID: "p", CreatedAt: testEpoch + 2},
		{ID: "b", ParentSessionID: "p", CreatedAt: testEpoch + 3},
	})
	got, ok := f.SiblingShift("a", 1)
	require.True(t, ok)
	require.Equal(t, "b", got)
}

func TestDerivedNeverLoopsOnCycles(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "x", ParentSessionID: "y"},
		{ID: "y", ParentSessionID: "x"},
		{ID: "z", ParentSessionID: "z"},
	})
	_, ok := f.Ancestor("x")
	require.False(t, ok)
	_, ok = f.SiblingShift("z", 1)
	require.False(t, ok)
}

func TestBuildOrdersSiblingsByCreatedAtThenID(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "b", ParentSessionID: "p", CreatedAt: testEpoch + 2},
		{ID: "a", ParentSessionID: "p", CreatedAt: testEpoch + 2},
		{ID: "c", ParentSessionID: "p", CreatedAt: testEpoch + 1},
	})
	require.Equal(t, []string{"c", "a", "b"}, f.Roots[0].Children)
}

func TestBuildPromotesMissingParentsAndDetachesSelfParentsToRoots(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "orphan", ParentSessionID: "ghost"},
		{ID: "self", ParentSessionID: "self"},
	})
	require.Len(t, f.Roots, 2)
	require.Empty(t, f.ByID["orphan"].Parent)
	require.Empty(t, f.ByID["orphan"].Children)
	require.Empty(t, f.ByID["self"].Parent)
	require.Equal(t, 0, f.ByID["self"].Depth)
}

func TestSiblingsRootsHaveNone(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "q", CreatedAt: testEpoch + 1},
	})
	require.Nil(t, f.Siblings("p"))
	got, ok := f.SiblingShift("p", 1)
	require.False(t, ok)
	require.Empty(t, got)
	got, ok = f.SiblingShift("q", -1)
	require.False(t, ok)
	require.Empty(t, got)
}

func TestSiblingsReturnsVisibleChildrenOfParent(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "b", ParentSessionID: "p", CreatedAt: testEpoch + 3},
		{ID: "title-p", ParentSessionID: "p", CreatedAt: testEpoch + 2},
		{ID: "a", ParentSessionID: "p", CreatedAt: testEpoch + 1},
	})
	require.Equal(t, []string{"a", "b"}, f.Siblings("a"))
	require.Equal(t, []string{"a", "b"}, f.Siblings("b"))
	// A hidden node still reports its visible siblings.
	require.Equal(t, []string{"a", "b"}, f.Siblings("title-p"))
	// A hidden node shifts between its visible siblings like any other.
	got, ok := f.SiblingShift("title-p", 1)
	require.True(t, ok)
	require.Equal(t, "b", got)
	got, ok = f.SiblingShift("title-p", -1)
	require.True(t, ok)
	require.Equal(t, "a", got)
}

func TestSiblingShiftWrapsAndReturnsFalseForUnknown(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "a", ParentSessionID: "p", CreatedAt: testEpoch + 1},
		{ID: "b", ParentSessionID: "p", CreatedAt: testEpoch + 2},
	})
	tests := []struct {
		name string
		id   string
		dir  int
		want string
	}{
		{name: "next wraps at end", id: "b", dir: 1, want: "a"},
		{name: "previous wraps at start", id: "a", dir: -1, want: "b"},
		{name: "zero uses next", id: "a", dir: 0, want: "b"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := f.SiblingShift(tc.id, tc.dir)
			require.True(t, ok)
			require.Equal(t, tc.want, got)
		})
	}
	got, ok := f.SiblingShift("missing", 1)
	require.False(t, ok)
	require.Empty(t, got)
}

func TestSiblingShiftSingleChildIsFalse(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "a", ParentSessionID: "p", CreatedAt: testEpoch + 1},
	})
	require.Empty(t, f.Siblings("a"))
	got, ok := f.SiblingShift("a", 1)
	require.False(t, ok)
	require.Empty(t, got)
}

func TestPathKeepsVisibleNodesBelowHiddenAncestor(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "title-p", ParentSessionID: "p", CreatedAt: testEpoch + 1},
		{ID: "h", ParentSessionID: "title-p", CreatedAt: testEpoch + 2},
		{ID: "a", ParentSessionID: "h", CreatedAt: testEpoch + 3},
	})
	// A hidden node is omitted from the chain, but the visible nodes
	// below it stay in it.
	require.Equal(t, []string{"p", "h", "a"}, f.Path("a"))
	require.Equal(t, []string{"p", "h"}, f.Path("h"))
	require.Equal(t, []string{"p"}, f.Path("p"))
	require.Equal(t, []string{"p"}, f.Path("title-p"))
	require.Nil(t, f.Path("missing"))
}

func TestDepthMatchesVisiblePathLength(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "title-p", ParentSessionID: "p", CreatedAt: testEpoch + 1},
		{ID: "h", ParentSessionID: "title-p", CreatedAt: testEpoch + 2},
		{ID: "a", ParentSessionID: "h", CreatedAt: testEpoch + 3},
		{ID: "b", ParentSessionID: "p", CreatedAt: testEpoch + 4},
	})
	// Depth counts visible strict ancestors, so it agrees with Path for
	// every visible node. Hidden nodes share their visible parent's depth
	// and are asserted by TestDepthCountsVisibleAncestorsOnly.
	for _, id := range []string{"p", "h", "a", "b"} {
		require.Equal(t, len(f.Path(id))-1, f.ByID[id].Depth, "depth of %s must match its visible path", id)
	}
}

func TestDepthCountsVisibleAncestorsOnly(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "title-p", ParentSessionID: "p", CreatedAt: testEpoch + 1},
		{ID: "h", ParentSessionID: "title-p", CreatedAt: testEpoch + 2},
		{ID: "a", ParentSessionID: "h", CreatedAt: testEpoch + 3},
	})
	// A hidden node shares its visible parent's depth rather than adding one.
	require.Equal(t, 0, f.ByID["p"].Depth)
	require.Equal(t, 1, f.ByID["title-p"].Depth)
	require.Equal(t, 1, f.ByID["h"].Depth)
	require.Equal(t, 2, f.ByID["a"].Depth)

	// A hidden session can itself be a root: an orphan whose parent was
	// deleted, or the lowest ID in a cycle. Its visible children then have
	// no visible ancestors at all, so they start at depth 0.
	f = Build([]session.Session{
		{ID: "title-root", CreatedAt: testEpoch},
		{ID: "h", ParentSessionID: "title-root", CreatedAt: testEpoch + 1},
		{ID: "a", ParentSessionID: "h", CreatedAt: testEpoch + 2},
	})
	require.Len(t, f.Roots, 1)
	require.Equal(t, "title-root", f.Roots[0].ID)
	require.Equal(t, 0, f.ByID["title-root"].Depth)
	require.Equal(t, 0, f.ByID["h"].Depth)
	require.Equal(t, 1, f.ByID["a"].Depth)
	require.Equal(t, []string{"h"}, f.Path("h"))
	require.Equal(t, []string{"h", "a"}, f.Path("a"))
}

func TestAncestorSkipsHiddenAndRoots(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "title-p", ParentSessionID: "p", CreatedAt: testEpoch + 1},
		{ID: "a", ParentSessionID: "title-p", CreatedAt: testEpoch + 2},
	})
	got, ok := f.Ancestor("a")
	require.True(t, ok)
	require.Equal(t, "p", got)
	_, ok = f.Ancestor("p")
	require.False(t, ok)
	_, ok = f.Ancestor("missing")
	require.False(t, ok)
}

func TestAncestorOfHiddenNodeFindsVisibleParent(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "h", ParentSessionID: "title-h", CreatedAt: testEpoch},
		{ID: "title-h", ParentSessionID: "h", CreatedAt: testEpoch + 1},
	})
	// The cycle h <-> title-h is broken at the lowest ID ("h" < "title-h"):
	// "h" becomes the root and "title-h" stays its child. A hidden node
	// reports its nearest visible ancestor, so Ancestor("title-h") finds
	// "h" instead of reporting that no visible ancestor exists.
	_, ok := f.Ancestor("h")
	require.False(t, ok)
	got, ok := f.Ancestor("title-h")
	require.True(t, ok)
	require.Equal(t, "h", got)
	require.Equal(t, []string{"h"}, f.Path("title-h"))
}

func TestVisibleDescendantsWalk(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: testEpoch},
		{ID: "b", ParentSessionID: "p", CreatedAt: testEpoch + 3},
		{ID: "title-p", ParentSessionID: "p", CreatedAt: testEpoch + 2},
		{ID: "a", ParentSessionID: "p", CreatedAt: testEpoch + 1},
		{ID: "a1", ParentSessionID: "a", CreatedAt: testEpoch + 4},
		{ID: "a2", ParentSessionID: "a", CreatedAt: testEpoch + 5},
		{ID: "title-a", ParentSessionID: "a", CreatedAt: testEpoch + 6},
		{ID: "a3", ParentSessionID: "title-a", CreatedAt: testEpoch + 7},
		{ID: "a1a", ParentSessionID: "a1", CreatedAt: testEpoch + 8},
		{ID: "q", CreatedAt: testEpoch + 9},
		{ID: "q1", ParentSessionID: "q", CreatedAt: testEpoch + 10},
	})
	require.Equal(t,
		[]string{"a", "a1", "a1a", "a2", "a3", "b"},
		f.VisibleDescendants("p"))
	require.Equal(t,
		[]string{"a1", "a1a", "a2", "a3"},
		f.VisibleDescendants("a"))
	require.Equal(t, []string{"q1"}, f.VisibleDescendants("q"))
	require.Nil(t, f.VisibleDescendants("b"))
	require.Nil(t, f.VisibleDescendants("missing"))
	// A hidden root has no visible descendants.
	require.Nil(t, f.VisibleDescendants("title-p"))
}

func TestVisibleDescendantsExcludesHiddenRootsSubtree(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "h", ParentSessionID: "title-p", CreatedAt: testEpoch},
		{ID: "title-p", ParentSessionID: "h", CreatedAt: testEpoch + 1},
		{ID: "a", ParentSessionID: "h", CreatedAt: testEpoch + 2},
	})
	// The cycle h <-> title-p is broken at "h", which becomes the root.
	require.Equal(t, []string{"a"}, f.VisibleDescendants("h"))
	require.Nil(t, f.VisibleDescendants("title-p"))
}

func TestCyclePromotedRootKeepsChildren(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "x", ParentSessionID: "y", CreatedAt: testEpoch},
		{ID: "y", ParentSessionID: "x", CreatedAt: testEpoch + 1},
		{ID: "c", ParentSessionID: "x", CreatedAt: testEpoch + 2},
	})
	require.Len(t, f.Roots, 1)
	require.Equal(t, "x", f.Roots[0].ID)
	require.Equal(t, []string{"y", "c"}, f.ByID["x"].Children)
	require.Equal(t, "x", f.ByID["y"].Parent)
	require.Equal(t, 1, f.ByID["y"].Depth)
	got, ok := f.Ancestor("y")
	require.True(t, ok)
	require.Equal(t, "x", got)
	// A cycle-broken root has no siblings.
	require.Nil(t, f.Siblings("x"))
	_, ok = f.SiblingShift("x", 1)
	require.False(t, ok)
	require.Equal(t, []string{"x", "y"}, f.Path("y"))
	require.Equal(t, []string{"y", "c"}, f.VisibleDescendants("x"))
}

func TestBuildEmptyInput(t *testing.T) {
	t.Parallel()
	f := Build(nil)
	require.Empty(t, f.Roots)
	require.Empty(t, f.ByID)
	require.Nil(t, f.Path("x"))
	require.Nil(t, f.Siblings("x"))
	require.Nil(t, f.VisibleDescendants("x"))
	_, ok := f.Ancestor("x")
	require.False(t, ok)
	_, ok = f.SiblingShift("x", 1)
	require.False(t, ok)
}

func TestBuildSkipsEmptyAndDuplicateIDs(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "", CreatedAt: testEpoch},
		{ID: "p", Title: "First", CreatedAt: testEpoch},
		{ID: "p", Title: "Second", CreatedAt: testEpoch + 1},
	})
	require.Len(t, f.Roots, 1)
	require.Equal(t, "First", f.ByID["p"].Title)
}
