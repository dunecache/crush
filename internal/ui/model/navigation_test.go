package model

import (
	"context"
	"errors"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/crush/internal/session"
	"github.com/charmbracelet/crush/internal/ui/attachments"
	"github.com/charmbracelet/crush/internal/ui/dialog"
	"github.com/charmbracelet/crush/internal/ui/util"
	"github.com/charmbracelet/crush/internal/workspace"
	"github.com/stretchr/testify/require"
)

// navSessions returns the shared session family for navigation
// tests: root "p" with hidden "title-p" and visible children
// "a" and "b".
func navSessions() []session.Session {
	return []session.Session{
		{ID: "p", Title: "Parent", CreatedAt: 100},
		{ID: "title-p", ParentSessionID: "p", Title: "Generate a title", CreatedAt: 101},
		{ID: "a", ParentSessionID: "p", Title: "A", CreatedAt: 102},
		{ID: "b", ParentSessionID: "p", Title: "B", CreatedAt: 103},
	}
}

// newNavTestUI builds a uiChat model parked in child session "a" with the
// session list already loaded.
func newNavTestUI(t *testing.T) *UI {
	t.Helper()
	u := newTestUI()
	u.com.Workspace = &testWorkspace{sessions: navSessions()}
	u.attachments = attachments.New(nil, attachments.Keymap{})
	u.dialog = dialog.NewOverlay()
	u.keyMap = DefaultKeyMap()
	u.promptHistory.index = -1
	u.allSessions = navSessions()
	u.sessionsLoaded = true
	u.session = &session.Session{ID: "a", Title: "A", ParentSessionID: "p", CreatedAt: 102}
	u.navStack = []string{"a"}
	u.navPos = 0
	return u
}

func TestNavigateToSiblingLandsOnNextVisibleChild(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	cmd := m.navigateToSibling(1)
	require.NotNil(t, cmd)
	require.Equal(t, []string{"a", "b"}, m.navStack)
	require.Equal(t, 1, m.navPos)
}

func TestNavigateToSiblingAtEdgeReturnsNil(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.session = &session.Session{ID: "b", ParentSessionID: "p"}
	require.Nil(t, m.navigateToSibling(1))
	require.Equal(t, []string{"a"}, m.navStack)
}

func TestNavigateToParentGoesUpOneLevel(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	require.NotNil(t, m.navigateToParent())
	require.Equal(t, []string{"a", "p"}, m.navStack)
}

func TestNavigateBackAndForward(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	require.NotNil(t, m.navigateToSession("b"))
	require.NotNil(t, m.navigateBack())
	require.Equal(t, 0, m.navPos)
	require.Equal(t, []string{"a", "b"}, m.navStack)
	require.NotNil(t, m.navigateForward())
	require.Equal(t, 1, m.navPos)
	require.Nil(t, m.navigateForward())
}

func TestLoadSessionListPopulatesForest(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.sessionsLoaded = false
	m.allSessions = nil
	msg := m.loadSessionList()()
	loaded, ok := msg.(sessionListLoadedMsg)
	require.True(t, ok)
	m.Update(loaded)
	require.True(t, m.sessionsLoaded)
	require.Equal(t, []string{"p", "a"}, m.sessionForest().Path("a"))
}

func TestPickerToggleSelectsCurrentSession(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.openSubagentPicker()
	require.True(t, m.pickerOpen)
	require.Equal(t, "a", m.pickerSelected)
	require.NotNil(t, m.navigateToSession("b"))
	require.False(t, m.pickerOpen)
}

func TestPickerOpenTriggersSessionListLoad(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.sessionsLoaded = false
	m.allSessions = nil
	cmd := m.sessionNavCmd("session_children_picker")
	require.NotNil(t, cmd)
	require.True(t, m.pickerOpen)
	msg := cmd()
	loaded, ok := msg.(sessionListLoadedMsg)
	require.True(t, ok)
	m.Update(loaded)
	require.True(t, m.sessionsLoaded)
	require.Equal(t, []string{"p", "a"}, m.sessionForest().Path("a"))
}

func TestNavigateSiblingAltRightWithDraftStaysInEditor(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.textarea.SetValue("hello world")
	m.textarea.CursorStart()
	m.handleKeyPressMsg(tea.KeyPressMsg{
		Code: tea.KeyRight,
		Mod:  tea.ModAlt,
	})
	require.Equal(t, "a", m.session.ID)
	require.Equal(t, []string{"a"}, m.navStack)
	require.Equal(t, "hello world", m.textarea.Value())
}

func TestNavigateFirstHopBackSeedsStartingSession(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.navStack = nil
	m.navPos = 0
	require.NotNil(t, m.navigateToSession("b"))
	require.Equal(t, []string{"a", "b"}, m.navStack)
	require.Equal(t, 1, m.navPos)
	require.NotNil(t, m.navigateBack())
	require.Equal(t, 0, m.navPos)
}

func TestEscInDraftDoesNotReturnToParent(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.textarea.SetValue("draft")
	m.handleKeyPressMsg(tea.KeyPressMsg{Code: tea.KeyEscape})
	require.Equal(t, "a", m.session.ID)
	require.Equal(t, "draft", m.textarea.Value())
	require.Equal(t, []string{"a"}, m.navStack)
}

// failingSessionListWorkspace fails every session-list load.
type failingSessionListWorkspace struct {
	workspace.Workspace
}

func (failingSessionListWorkspace) ListSessions(
	context.Context,
) ([]session.Session, error) {
	return nil, errors.New("session list unavailable")
}

func TestLoadSessionListErrorSurfacesAsInfoMsg(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.com.Workspace = failingSessionListWorkspace{}
	m.sessionsLoaded = false
	msg := m.loadSessionList()()
	info, ok := msg.(util.InfoMsg)
	require.True(t, ok)
	require.Equal(t, util.InfoTypeError, info.Type)
	require.Contains(t, info.Msg, "session list unavailable")
	require.False(t, m.sessionsLoaded)
	m.Update(msg)
	require.False(t, m.sessionsLoaded)
}

func TestEscEmptyComposerReturnsToParent(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.handleKeyPressMsg(tea.KeyPressMsg{Code: tea.KeyEscape})
	require.Equal(t, []string{"a", "p"}, m.navStack)
}
