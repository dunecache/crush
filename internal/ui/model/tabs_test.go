package model

import (
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/crush/internal/session"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/require"
)

func TestOpenSessionTabAppendsAndClosesForwardHistory(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	require.Empty(t, m.sessionTabs)
	m.sessionTabs = []string{"a", "b", "c"}
	m.activeSessionTab = 0
	require.NotNil(t, m.openSessionTab("d"))
	require.Equal(t, []string{"a", "d"}, m.sessionTabs)
	require.Equal(t, 1, m.activeSessionTab)
}

func TestOpenSessionTabActivatesExistingWithoutTruncation(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.sessionTabs = []string{"a", "b", "c"}
	m.activeSessionTab = 0
	require.NotNil(t, m.openSessionTab("c"))
	require.Equal(t, []string{"a", "b", "c"}, m.sessionTabs)
	require.Equal(t, 2, m.activeSessionTab)
}

func TestCycleSessionTabWrapsBothWays(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.sessionTabs = []string{"a", "b", "c"}
	m.session = &session.Session{ID: "c", Title: "C"}
	m.navStack = []string{"c"}
	m.activeSessionTab = 2

	require.NotNil(t, m.cycleSessionTab(1))
	require.Equal(t, 0, m.activeSessionTab)
	// Simulate the load completing: the viewed session is now "a".
	m.session = &session.Session{ID: "a", Title: "A"}

	require.NotNil(t, m.cycleSessionTab(-1))
	require.Equal(t, 2, m.activeSessionTab)
}

func TestTabLabelDegradesToCountWhenNarrow(t *testing.T) {
	t.Parallel()
	got := tabLabels(
		[]string{"a", "b", "c", "d", "e", "f"},
		map[string]string{"a": "one", "b": "two", "c": "three", "d": "four", "e": "five", "f": "six"},
		0, 40,
	)
	require.LessOrEqual(t, len(got), 4)
	require.True(t, strings.HasPrefix(got[len(got)-1], "+"))
}

func TestTabLabelsAllFitWhenWide(t *testing.T) {
	t.Parallel()
	got := tabLabels(
		[]string{"a", "b", "c"},
		map[string]string{"a": "one", "b": "two", "c": "three"},
		1, 120,
	)
	require.Equal(t, []string{"one", "two", "three"}, got)
}

func TestSyncActiveTabAppendsVisitedSessionOnce(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.sessionTabs = []string{"p"}
	m.activeSessionTab = 0
	m.syncActiveTab()
	require.Equal(t, []string{"p", "a"}, m.sessionTabs)
	require.Equal(t, 1, m.activeSessionTab)

	m.syncActiveTab()
	require.Equal(t, []string{"p", "a"}, m.sessionTabs)
	require.Equal(t, 1, m.activeSessionTab)
}

func TestCloseAndReopenSessionTab(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.sessionTabs = []string{"p", "a", "b"}
	m.session = &session.Session{ID: "b", Title: "B"}
	m.navStack = []string{"b"}
	m.activeSessionTab = 2

	require.NotNil(t, m.closeSessionTab("b"))
	require.Equal(t, []string{"p", "a"}, m.sessionTabs)
	require.Equal(t, 1, m.activeSessionTab)
	// Simulate the predecessor load completing.
	m.session = &session.Session{ID: "a", Title: "A"}

	require.NotNil(t, m.reopenClosedTab())
	require.Equal(t, []string{"p", "a", "b"}, m.sessionTabs)
	require.Equal(t, 2, m.activeSessionTab)
}

func TestSessionDeletedRemovesItsTab(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.sessionTabs = []string{"a", "b"}
	m.activeSessionTab = 1
	// The viewed session is "a"; deleting the other tab must not navigate.
	require.Nil(t, m.handleSessionDeletedEvent("b"))
	require.Equal(t, []string{"a"}, m.sessionTabs)
	require.Equal(t, 0, m.activeSessionTab)
}

func TestSessionDeletedCurrentTabNavigatesToNeighbor(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.sessionTabs = []string{"p", "a"}
	m.activeSessionTab = 1
	require.NotNil(t, m.handleSessionDeletedEvent("a"))
	require.Equal(t, []string{"p"}, m.sessionTabs)
	require.Equal(t, 0, m.activeSessionTab)
}

func TestRenderSessionTabs(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	require.Empty(t, m.renderSessionTabs(80))

	m.sessionTabs = []string{"p", "a", "b"}
	m.activeSessionTab = 1
	plain := ansi.Strip(m.renderSessionTabs(80))
	require.Contains(t, plain, "Parent")
	require.Contains(t, plain, "│")
	require.NotContains(t, plain, "\n")
	require.LessOrEqual(t, ansi.StringWidth(plain), 80)

	require.Empty(t, m.renderSessionTabs(43))
}

func TestHandleTabKeyCycles(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.keyMap = DefaultKeyMap()
	m.sessionTabs = []string{"a", "b", "c"}
	m.activeSessionTab = 0

	handled, cmd := m.handleTabKey(tea.KeyPressMsg{Code: tea.KeyTab, Mod: tea.ModCtrl})
	require.True(t, handled)
	require.NotNil(t, cmd)
	require.Equal(t, 1, m.activeSessionTab)
	// Simulate the cycled-to session finishing its load.
	m.session = &session.Session{ID: "b", Title: "B"}

	handled, cmd = m.handleTabKey(tea.KeyPressMsg{Code: 'w', Mod: tea.ModCtrl})
	require.True(t, handled)
	require.NotNil(t, cmd)
	require.Equal(t, []string{"a", "c"}, m.sessionTabs)
}
