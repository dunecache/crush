package model

import (
	"testing"

	"github.com/charmbracelet/crush/internal/session"
	"github.com/stretchr/testify/require"
)

// navBase is a fixed CreatedAt base so navigation ordering never reads the
// clock.
const navBase int64 = 1_700_000_500

// newNavTestUI returns a focused uiChat model positioned in child session
// "a" of parent "p", whose only parent link runs through a hidden title
// session so the hidden-node rules are exercised everywhere.
func newNavTestUI() *UI {
	u := newTestUI()
	u.sessionsLoaded = true
	u.allSessions = []session.Session{
		{ID: "p", Title: "Parent", CreatedAt: navBase},
		{ID: "title-p", Title: "Generate a title", ParentSessionID: "p", CreatedAt: navBase + 1},
		{ID: "a", Title: "A", ParentSessionID: "p", CreatedAt: navBase + 2},
		{ID: "b", Title: "B", ParentSessionID: "p", CreatedAt: navBase + 3},
	}
	u.session = &session.Session{ID: "a", Title: "A", ParentSessionID: "p"}
	u.navStack = []string{"a"}
	u.navPos = 0
	return u
}

func TestNavigateToSiblingLandsOnNextVisibleChild(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	require.NotNil(t, u.navigateToSibling(1))
	require.Equal(t, []string{"a", "b"}, u.navStack)
	require.Equal(t, 1, u.navPos)
}

func TestNavigateToSiblingWrapsAtTheEnd(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	u.session = &session.Session{ID: "b", Title: "B", ParentSessionID: "p"}
	u.navStack = []string{"b"}
	u.navPos = 0
	require.NotNil(t, u.navigateToSibling(1))
	require.Equal(t, []string{"b", "a"}, u.navStack)
	require.Equal(t, 1, u.navPos)
}

func TestNavigateToSiblingHasNoTargetWhenAlone(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	// "lonely" is the only child of its own parent, so it has no siblings
	// to move between.
	u.allSessions = append(u.allSessions,
		session.Session{ID: "q", Title: "Q", CreatedAt: navBase + 4},
		session.Session{ID: "lonely", ParentSessionID: "q", CreatedAt: navBase + 5},
	)
	u.session = &session.Session{ID: "lonely", ParentSessionID: "q"}
	require.Nil(t, u.navigateToSibling(1))
	require.Nil(t, u.navigateToSibling(-1))
	require.Equal(t, []string{"a"}, u.navStack)
	require.Equal(t, 0, u.navPos)
}

func TestNavigateToParentGoesUpOneLevel(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	require.NotNil(t, u.navigateToParent())
	require.Equal(t, []string{"a", "p"}, u.navStack)
	require.Equal(t, 1, u.navPos)
	require.Equal(t, "p", u.navStack[u.navPos])
}

func TestNavigateToParentReturnsNilAtRoot(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	u.session = &session.Session{ID: "p", Title: "Parent"}
	require.Nil(t, u.navigateToParent())
	require.Equal(t, []string{"a"}, u.navStack)
	require.Equal(t, 0, u.navPos)
}

func TestNavigateToParentSkipsHiddenAncestors(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	// "deep" hangs off a hidden title session, so the back path must reach
	// the visible grandparent rather than stopping at the hidden one.
	u.allSessions = append(u.allSessions, session.Session{
		ID: "deep", ParentSessionID: "title-p", CreatedAt: navBase + 5,
	})
	u.session = &session.Session{ID: "deep", ParentSessionID: "title-p"}
	require.NotNil(t, u.navigateToParent())
	require.Equal(t, "p", u.navStack[u.navPos])
}

func TestNavigateToSessionTruncatesForwardHistory(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	u.navStack = []string{"a", "b"}
	u.navPos = 0
	require.NotNil(t, u.navigateToSession("p"))
	require.Equal(t, []string{"a", "p"}, u.navStack)
	require.Equal(t, 1, u.navPos)
}

func TestNavigateBackAndForwardWalkTheStack(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	u.navStack = []string{"a", "b", "p"}
	u.navPos = 2

	id, ok := u.navBackTarget()
	require.True(t, ok)
	require.Equal(t, "b", id)
	require.NotNil(t, u.navigateBack())
	require.Equal(t, 1, u.navPos)

	require.NotNil(t, u.navigateBack())
	require.Equal(t, 0, u.navPos)

	require.Nil(t, u.navigateBack())
	require.Equal(t, 0, u.navPos)

	require.NotNil(t, u.navigateForward())
	require.Equal(t, 1, u.navPos)
	require.NotNil(t, u.navigateForward())
	require.Equal(t, 2, u.navPos)

	id, ok = u.navForwardTarget()
	require.False(t, ok)
	require.Empty(t, id)
	require.Nil(t, u.navigateForward())
	require.Equal(t, 2, u.navPos)
}

func TestOpenSubagentPickerSelectsTheCurrentSession(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	require.False(t, u.pickerOpen)
	u.openSubagentPicker()
	require.True(t, u.pickerOpen)
	require.Equal(t, "a", u.pickerSelected)
}

func TestCloseSubagentPickerTogglesOff(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	u.openSubagentPicker()
	u.closeSubagentPicker()
	require.False(t, u.pickerOpen)
}

func TestSessionForestDerivesTheVisibleFamily(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	f := u.sessionForest()
	require.True(t, f.ByID["title-p"].Hidden)

	got, ok := f.SiblingShift("a", 1)
	require.True(t, ok)
	require.Equal(t, "b", got)

	got, ok = f.Ancestor("a")
	require.True(t, ok)
	require.Equal(t, "p", got)

	require.Equal(t, []string{"p", "a"}, f.Path("a"))
}

func TestSessionForestIsEmptyWhenSessionsAreNotLoaded(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	u.sessionsLoaded = false
	f := u.sessionForest()
	require.Empty(t, f.ByID)
	_, ok := f.Ancestor("a")
	require.False(t, ok)
}

func TestApplySessionListMarksTheFamilyLoaded(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	u.sessionsLoaded = false
	u.applySessionList(nil)
	require.False(t, u.sessionsLoaded)
	u.applySessionList([]session.Session{{ID: "p", CreatedAt: navBase}})
	require.True(t, u.sessionsLoaded)
	require.Len(t, u.allSessions, 1)
}

func TestNavigateCommandsNeedASession(t *testing.T) {
	t.Parallel()
	u := newNavTestUI()
	u.session = nil
	require.Nil(t, u.navigateToParent())
	require.Nil(t, u.navigateToSibling(1))
	require.Nil(t, u.navigateToSession(""))
	require.Nil(t, u.navigateToSession("a"))
}

// selectedChildSessionID2 returns the selected item's child session ID, or
// the empty string, for tests that need it as a single value.
func selectedChildSessionID2(t *testing.T, chat *Chat) string {
	t.Helper()
	id, _ := chat.SelectedChildSessionID()
	return id
}

func TestRunLeaderActionOpenRecordsNavigationHistory(t *testing.T) {
	pinTTLs(t)
	m := newBusyUI(&countingWorkspace{ready: true})
	m.sessionsLoaded = false

	item := replayDispatchItem(t, m.com.Styles, "m1", "c1", "betty-store", false)
	id, ok := item.ChildSessionID()
	require.True(t, ok)
	require.NotEmpty(t, id)

	m.chat.SetMessages(item)
	m.chat.SetSelected(0)
	require.Equal(t, id, selectedChildSessionID2(t, m.chat))

	m.navStack = []string{m.session.ID}
	m.navPos = 0
	cmd := m.runLeaderAction("open")
	require.NotNil(t, cmd, "the leader open action must return a command")
	require.Equal(t, []string{m.session.ID, id}, m.navStack)
	require.Equal(t, 1, m.navPos)
}

// The forest is built once per session list load and reused across
// frames; a new list invalidates it.
func TestSessionForestCachesBetweenListLoads(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	first := m.sessionForest()
	second := m.sessionForest()
	require.Same(t, first.ByID["p"], second.ByID["p"])

	m.applySessionList([]session.Session{
		{ID: "p", Title: "Parent", CreatedAt: navBase},
		{ID: "z", Title: "Z", ParentSessionID: "p", CreatedAt: navBase + 9},
	})
	third := m.sessionForest()
	require.NotSame(t, first.ByID["p"], third.ByID["p"])
	require.Contains(t, third.ByID["p"].Children, "z")

	m.applySessionList(nil)
	require.Empty(t, m.sessionForest().ByID)
}
