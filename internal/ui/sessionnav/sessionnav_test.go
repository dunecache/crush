package sessionnav

import (
	"testing"

	"github.com/charmbracelet/crush/internal/session"
	"github.com/stretchr/testify/require"
)

func testSessions() []session.Session {
	return []session.Session{
		{ID: "p", Title: "Parent", CreatedAt: 100},
		{ID: "title-p", ParentSessionID: "p", Title: "Generate a title", CreatedAt: 101},
		{ID: "a", ParentSessionID: "p", Title: "A", CreatedAt: 102},
		{ID: "b", ParentSessionID: "p", Title: "B", CreatedAt: 103},
	}
}

func TestBuildLinksParentsAndHidesInternalSessions(t *testing.T) {
	t.Parallel()
	f := Build(testSessions())
	require.Len(t, f.Roots, 1)
	require.Equal(t, "p", f.Roots[0].ID)
	require.Equal(t, []string{"title-p", "a", "b"}, f.Roots[0].Children)
	require.True(t, f.ByID["title-p"].Hidden)
	require.Equal(t, "p", f.ByID["a"].Parent)
	require.Equal(t, 1, f.ByID["a"].Depth)
	require.Equal(t, []string{"p", "a"}, f.Path("a"))
}

func TestSiblingShiftSkipsHidden(t *testing.T) {
	t.Parallel()
	f := Build(testSessions())
	got, ok := f.SiblingShift("a", 1)
	require.True(t, ok)
	require.Equal(t, "b", got)
	got, ok = f.SiblingShift("b", 1)
	require.False(t, ok)
	require.Empty(t, got)
}

func TestDerivedNeverLoopsOnCycles(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "x", ParentSessionID: "y", CreatedAt: 1},
		{ID: "y", ParentSessionID: "x", CreatedAt: 2},
		{ID: "z", ParentSessionID: "z", CreatedAt: 3},
	})
	_, ok := f.Ancestor("x")
	require.False(t, ok)
	_, ok = f.SiblingShift("z", 1)
	require.False(t, ok)
	require.NotPanics(t, func() { _ = f.Path("x"); _ = f.VisibleDescendants("x") })
}

func TestSiblingsReturnsVisibleSiblingsIncludingSelf(t *testing.T) {
	t.Parallel()
	f := Build(testSessions())
	require.Equal(t, []string{"a", "b"}, f.Siblings("a"))
	require.Equal(t, []string{"a", "b"}, f.Siblings("b"))
	require.Nil(t, f.Siblings("p"))
	require.Nil(t, f.Siblings("title-p"))
	require.Nil(t, f.Siblings("missing"))
}

func TestRootReturnsTopmostVisibleAncestor(t *testing.T) {
	t.Parallel()
	f := Build(testSessions())
	root, ok := f.Root("a")
	require.True(t, ok)
	require.Equal(t, "p", root)
	root, ok = f.Root("p")
	require.True(t, ok)
	require.Equal(t, "p", root)
	_, ok = f.Root("missing")
	require.False(t, ok)
}

func TestVisibleDescendantsPreOrderSkipsHidden(t *testing.T) {
	t.Parallel()
	f := Build(testSessions())
	require.Equal(t, []string{"p", "a", "b"}, f.VisibleDescendants("p"))
	require.Nil(t, f.VisibleDescendants("title-p"))
	require.Nil(t, f.VisibleDescendants("missing"))
}

func TestBuildDuplicateIDsFirstInSortedOrderWins(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "dup", Title: "Second", CreatedAt: 2},
		{ID: "dup", Title: "First", CreatedAt: 1},
	})
	require.Len(t, f.ByID, 1)
	require.Equal(t, "First", f.ByID["dup"].Title)
}

func TestBuildAbsentParentBecomesRoot(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "orphan", ParentSessionID: "missing", CreatedAt: 1},
	})
	require.Len(t, f.Roots, 1)
	require.Equal(t, "orphan", f.Roots[0].ID)
	require.Empty(t, f.ByID["orphan"].Parent)
	require.Equal(t, 0, f.ByID["orphan"].Depth)
	require.Equal(t, []string{"orphan"}, f.Path("orphan"))
}

func TestBuildNilReturnsNonNilByID(t *testing.T) {
	t.Parallel()
	f := Build(nil)
	require.NotNil(t, f.ByID)
	require.Empty(t, f.ByID)
	require.Empty(t, f.Roots)
}

func TestAncestorSkipsHiddenParent(t *testing.T) {
	t.Parallel()
	f := Build([]session.Session{
		{ID: "p", CreatedAt: 1},
		{ID: "title-p", ParentSessionID: "p", CreatedAt: 2},
		{ID: "a", ParentSessionID: "title-p", CreatedAt: 3},
	})
	got, ok := f.Ancestor("a")
	require.True(t, ok)
	require.Equal(t, "p", got)
	require.Equal(t, []string{"p", "a"}, f.Path("a"))
}
