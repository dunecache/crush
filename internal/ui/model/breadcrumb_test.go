package model

import (
	"strings"
	"testing"

	"github.com/charmbracelet/crush/internal/session"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/require"
)

func TestBreadcrumbShowsParentWhenInChild(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	require.Equal(t, "← parent · Parent", m.breadcrumbLabel())

	got := m.renderBreadcrumb(80)
	plain := ansi.Strip(got)
	require.Contains(t, plain, "Parent")
	require.Contains(t, plain, "←")
	require.NotContains(t, plain, "\n")
}

func TestBreadcrumbEmptyAtRoot(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.session = &session.Session{ID: "p", Title: "Parent"}
	require.Empty(t, m.breadcrumbLabel())
	require.Empty(t, m.renderBreadcrumb(80))
}

func TestBreadcrumbShowsFullChainWhenDeep(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.allSessions = append(m.allSessions, session.Session{
		ID: "deep", Title: "Deep", ParentSessionID: "a", CreatedAt: navBase + 9,
	})
	m.session = &session.Session{ID: "deep", Title: "Deep", ParentSessionID: "a"}
	require.Equal(t, "← Parent › A › Deep", m.breadcrumbLabel())
}

func TestBreadcrumbHidesBelow44Columns(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	require.Empty(t, m.renderBreadcrumb(43))
	require.NotEmpty(t, m.renderBreadcrumb(44))
}

func TestBreadcrumbTruncatesLongTitlesWithoutWrapping(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.allSessions[0].Title = strings.Repeat("VeryLongParentTitle", 4)
	m.session.Title = "A"
	got := ansi.Strip(m.renderBreadcrumb(50))
	require.NotContains(t, got, "\n")
	require.LessOrEqual(t, ansi.StringWidth(got), 50)
}

// A deep chain too wide for the pane keeps its tail: the current
// session stays visible instead of being cut off on the right.
func TestBreadcrumbDeepChainKeepsTailWhenNarrow(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.allSessions = append(m.allSessions,
		session.Session{ID: "deep1", Title: "ANeedlesslyLongMiddleTitle", ParentSessionID: "a", CreatedAt: navBase + 9},
		session.Session{ID: "deep2", Title: "Deep", ParentSessionID: "deep1", CreatedAt: navBase + 10},
	)
	m.session = &session.Session{ID: "deep2", Title: "Deep", ParentSessionID: "deep1"}

	got := ansi.Strip(m.renderBreadcrumb(44))
	require.NotContains(t, got, "\n")
	require.LessOrEqual(t, ansi.StringWidth(got), 44)
	require.Contains(t, got, "Deep")
	require.Contains(t, got, "…")
}
