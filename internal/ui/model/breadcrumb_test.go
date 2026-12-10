package model

import (
	"testing"

	"github.com/charmbracelet/crush/internal/session"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/require"
)

func TestBreadcrumbEmptyAtRoot(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.session = &session.Session{ID: "p", Title: "Parent"}
	require.Empty(t, m.breadcrumbLabel())
	require.Empty(t, m.renderBreadcrumb(80))
}

func TestBreadcrumbShowsParentInChild(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	got := m.breadcrumbLabel()
	require.Contains(t, got, "←")
	require.Contains(t, got, "Parent")
	require.NotContains(t, got, "A")
}

func TestBreadcrumbDeepChain(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.allSessions = append(m.allSessions,
		session.Session{ID: "g", ParentSessionID: "a", Title: "Grandchild", CreatedAt: 104})
	m.sessionsLoaded = true
	m.session = &session.Session{ID: "g", ParentSessionID: "a", Title: "Grandchild"}
	require.Equal(t, "← Parent › A", m.breadcrumbLabel())
}

func TestRenderBreadcrumbHiddenBelow44(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	require.Empty(t, m.renderBreadcrumb(43))
	require.NotEmpty(t, m.renderBreadcrumb(44))
}

func TestRenderBreadcrumbTruncatesToWidth(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.allSessions[0].Title = "A very long parent session title that will not fit"
	m.session = &session.Session{ID: "a", ParentSessionID: "p"}
	got := m.renderBreadcrumb(50)
	require.LessOrEqual(t, ansi.StringWidth(ansi.Strip(got)), 50)
}
