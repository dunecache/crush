package model

import (
	"context"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/crush/internal/session"
	"github.com/charmbracelet/crush/internal/ui/sessionnav"
	"github.com/charmbracelet/crush/internal/ui/util"
)

// sessionListLoadedMsg carries the workspace session list into Update.
type sessionListLoadedMsg struct {
	sessions []session.Session
}

// loadSessionList fetches every session off-thread and reports the
// result back as a sessionListLoadedMsg for Update to store.
func (m *UI) loadSessionList() tea.Cmd {
	return func() tea.Msg {
		sessions, err := m.com.Workspace.ListSessions(
			context.Background(),
		)
		if err != nil {
			return util.ReportError(err)()
		}
		return sessionListLoadedMsg{sessions: sessions}
	}
}

// loadedListContains reports whether id is present in the loaded
// session list.
func (m *UI) loadedListContains(id string) bool {
	for _, s := range m.allSessions {
		if s.ID == id {
			return true
		}
	}
	return false
}

// sessionListNeedsRefresh reports whether the loaded session list
// should be re-fetched: it has never loaded, or the current session
// is absent from it (for example a subagent dispatched after the
// list was loaded).
func (m *UI) sessionListNeedsRefresh() bool {
	if !m.sessionsLoaded {
		return true
	}
	if m.session == nil {
		return false
	}
	return !m.loadedListContains(m.session.ID)
}

// editorSiblingAvailable reports whether an editor-focus sibling
// key should navigate instead of falling through to the textarea
// (where alt+left/right are word-jump). It requires an empty
// composer and, once the list is loaded and contains the current
// session, an existing sibling in that direction.
func (m *UI) editorSiblingAvailable(dir int) bool {
	if m.session == nil || m.textarea.Value() != "" {
		return false
	}
	if m.sessionListNeedsRefresh() {
		return true
	}
	_, ok := m.sessionForest().SiblingShift(m.session.ID, dir)
	return ok
}

// sessionForest builds the session family from the loaded list. It
// returns an empty forest until the list has loaded.
func (m *UI) sessionForest() sessionnav.Forest {
	if !m.sessionsLoaded {
		return sessionnav.Build(nil)
	}
	return sessionnav.Build(m.allSessions)
}

// visibleParentID resolves the nearest visible parent of the current
// session. It falls back to the direct ParentSessionID when the
// forest lookup fails, for example when the session is absent from
// the loaded list.
func (m *UI) visibleParentID() (string, bool) {
	if m.session == nil {
		return "", false
	}
	if parent, ok := m.sessionForest().Ancestor(m.session.ID); ok {
		return parent, true
	}
	parent := m.session.ParentSessionID
	if parent == "" || parent == m.session.ID {
		return "", false
	}
	if strings.HasPrefix(parent, sessionnav.HiddenPrefix) {
		return "", false
	}
	return parent, true
}

// navigateToSession records id in the navigation history and loads
// it. A consecutive duplicate of the stack tip reloads in place
// without pushing a second entry. The picker closes on navigation.
// An empty stack is seeded with the current session first, so the
// first drill-in can be undone with navigateBack.
func (m *UI) navigateToSession(id string) tea.Cmd {
	if id == "" {
		return nil
	}
	m.closeSubagentPicker()
	if len(m.navStack) == 0 && m.session != nil &&
		m.session.ID != "" && m.session.ID != id {
		m.navStack = []string{m.session.ID}
		m.navPos = 0
	}
	if len(m.navStack) > 0 &&
		m.navStack[len(m.navStack)-1] == id {
		m.navPos = len(m.navStack) - 1
		return m.loadSession(id)
	}
	if m.navPos >= 0 && m.navPos < len(m.navStack) &&
		m.navStack[m.navPos] == id {
		return m.loadSession(id)
	}
	keep := m.navPos + 1
	if keep < 0 {
		keep = 0
	}
	if keep > len(m.navStack) {
		keep = len(m.navStack)
	}
	m.navStack = m.navStack[:keep]
	m.navStack = append(m.navStack, id)
	m.navPos = len(m.navStack) - 1
	return m.loadSession(id)
}

// navigateToParent loads the nearest visible parent of the current
// session. It loads the session list first when that has not
// happened yet or the list is stale, and returns nil when there is
// no visible parent.
func (m *UI) navigateToParent() tea.Cmd {
	if m.session == nil {
		return nil
	}
	if m.sessionListNeedsRefresh() {
		return m.loadSessionList()
	}
	parent, ok := m.visibleParentID()
	if !ok {
		return nil
	}
	return m.navigateToSession(parent)
}

// navigateToSibling loads the next or previous visible sibling of
// the current session. It loads the session list first when that
// has not happened yet or the list is stale, and returns nil at
// either edge.
func (m *UI) navigateToSibling(dir int) tea.Cmd {
	if m.session == nil {
		return nil
	}
	if m.sessionListNeedsRefresh() {
		return m.loadSessionList()
	}
	sibling, ok := m.sessionForest().SiblingShift(m.session.ID, dir)
	if !ok {
		return nil
	}
	return m.navigateToSession(sibling)
}

// navigateBack moves one step back in the navigation history and
// loads that session without pushing a new entry.
func (m *UI) navigateBack() tea.Cmd {
	if len(m.navStack) == 0 || m.navPos <= 0 {
		return nil
	}
	m.closeSubagentPicker()
	m.navPos--
	return m.loadSession(m.navStack[m.navPos])
}

// navigateForward moves one step forward in the navigation history
// and loads that session without pushing a new entry.
func (m *UI) navigateForward() tea.Cmd {
	if m.navPos < 0 || m.navPos >= len(m.navStack)-1 {
		return nil
	}
	m.closeSubagentPicker()
	m.navPos++
	return m.loadSession(m.navStack[m.navPos])
}

// openSubagentPicker opens the subagent picker with the current
// session selected when a session exists.
func (m *UI) openSubagentPicker() {
	m.pickerOpen = true
	m.pickerSelected = ""
	if m.session != nil {
		m.pickerSelected = m.session.ID
	}
}

// closeSubagentPicker closes the subagent picker and clears its
// selection.
func (m *UI) closeSubagentPicker() {
	m.pickerOpen = false
	m.pickerSelected = ""
}

// sessionNavCmd runs one session navigation action. It is shared by
// the direct key bindings and the leader-key action handler.
func (m *UI) sessionNavCmd(action string) tea.Cmd {
	switch action {
	case "session_parent":
		return m.navigateToParent()
	case "session_sibling_prev":
		return m.navigateToSibling(-1)
	case "session_sibling_next":
		return m.navigateToSibling(1)
	case "session_children_picker":
		if m.pickerOpen {
			m.closeSubagentPicker()
			return nil
		}
		if m.session == nil {
			return nil
		}
		m.openSubagentPicker()
		return m.loadSessionList()
	case "session_back":
		return m.navigateBack()
	case "session_forward":
		return m.navigateForward()
	}
	return nil
}

// escapeToParentCmd reports the command that returns to the parent
// session on esc. It only applies with an empty composer outside
// bang mode, history browsing, open completions, and a running
// agent, and a visible parent must exist.
func (m *UI) escapeToParentCmd() (tea.Cmd, bool) {
	if m.state != uiChat || m.session == nil {
		return nil, false
	}
	if m.textarea.Value() != "" || m.bangMode {
		return nil, false
	}
	if m.promptHistory.index >= 0 || m.completionsOpen {
		return nil, false
	}
	if m.isAgentBusy() {
		return nil, false
	}
	parent, ok := m.visibleParentID()
	if !ok {
		return nil, false
	}
	return m.navigateToSession(parent), true
}
