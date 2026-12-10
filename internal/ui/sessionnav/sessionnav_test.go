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
